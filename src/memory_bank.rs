//! The memory one stage's sources or egress queues share, and what each of them holds of it. Table maintenance has a
//! bank to itself.
//!
//! A [`MemoryBank`] is one stage's memory: `fit` sizes it to what the worker may use. Each source or queue opens a
//! [`MemoryAccount`] on it with a reserve, counted inside the bank's capacity and never borrowed by another. What one
//! payload, request, delivery unit or sender holds is a [`MemoryGrant`], which goes wherever that thing goes and gives
//! its bytes back when it is dropped. A [`MemoryGrant`] takes its bytes whole. What arrives piece by piece takes them
//! with a [`GrowingGrant`], which becomes a [`MemoryGrant`] when it is done growing.
//!
//! ```text
//! MemoryBank (capacity)
//! ├─ reserves of its accounts        never borrowed
//! └─ the rest                        borrowed by whichever grant asks while there is room
//!
//! MemoryAccount (reserve)
//! └─ MemoryGrant per payload         its account's reserve first, then the bank
//! ```
//!
//! The rules:
//!
//! 1. A reserve is its account's alone, and the rest may be borrowed.
//! 2. A grant takes its account's reserve first, then borrows.
//! 3. One [`GrowingGrant`] at a time grows into its account's reserve: the reserve's turn. So a payload of up to the
//!    reserve always finishes, whatever its account's other grants hold, and a grant waits for room only within its
//!    reserve.
//! 4. An account borrows at most its share: an equal part of what may be borrowed, split among the accounts that want
//!    to borrow now, those that hold borrowed bytes or have a claim waiting. A grant past its share gets no room. A
//!    destination's queue and its extra senders have one reserve and one share between them
//!    ([`MemoryAccount::for_senders`]).
//! 5. A grant refused room past its reserve never waits holding borrowed bytes. Its taker gives back what it holds and
//!    takes a [`Claim`] for what it needs. A claim holds nothing of the bank until it is the oldest and the room for all
//!    it still lacks is free, then holds that room. Claims are served oldest first, each whole. While a claim waits,
//!    only the oldest claim borrows.
//! 6. A grant of more than its account's reserve and all it may borrow could never fit, and is [`TooLarge`].
//! 7. An account whose source or destination is down gives back what it borrowed once an account that is not down is
//!    refused room or has a claim waiting ([`MemoryAccount::wanted`]). It gives back nothing until it has been down
//!    for [`WANTED_FOR`]. Others stopped by the same outage within that time are already down, and it gives back
//!    nothing for them.
//! 8. What cannot be refused is taken even when there is no room ([`MemoryAccount::take_anyway`]), past the account's
//!    share and the bank's capacity. The bank then lends nothing until enough is given back.
//! 9. Room nobody borrows is spare. A [`SpareGrant`] takes some of it for what may be let go at any time. It never keeps
//!    a grant from borrowing: its taker lets go of it once the room is borrowed ([`MemoryAccount::spare_wanted`]).
//!
//! A [`MemoryGrant`] never holds the turn. It keeps what it took until it is dropped.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::Notify;

use crate::sync::Mutex;

/// How long after an account was refused room it still wants it, and how long an account is down before it gives back
/// what it borrowed. Longer than a destination that is down waits between attempts.
const WANTED_FOR: Duration = Duration::from_secs(10);

/// One stage's memory, shared by the accounts opened on it.
pub struct MemoryBank {
    capacity: usize,
    state: Mutex<BankState>,
    /// Woken whenever bytes are given back, a turn is let go or a claim leaves the line, so a grant or claim waiting
    /// for room looks again.
    freed: Notify,
}

#[derive(Default)]
struct BankState {
    /// The reserves of the accounts open on it.
    reserved: usize,
    /// Bytes borrowed above the accounts' reserves.
    borrowed: usize,
    /// Bytes [`SpareGrant`]s hold (rule 9).
    spare: usize,
    next: u64,
    accounts: HashMap<u64, AccountState>,
    /// The claims waiting, by id, so the oldest is first: the account each is of, and the bytes it needs.
    claims: BTreeMap<u64, (u64, usize)>,
    /// How many accounts want to borrow now: those that hold borrowed bytes or have a claim waiting (rule 4).
    wanting: usize,
}

#[derive(Default)]
struct AccountState {
    reserve: usize,
    /// Bytes of its reserve its grants hold.
    of_reserve: usize,
    /// Bytes its grants borrowed from the bank.
    borrowed: usize,
    /// The grant that holds its turn on the reserve.
    turn: Option<u64>,
    /// How many of the account's claims wait.
    claims: usize,
    /// When it was last refused room to borrow.
    refused: Option<Instant>,
    /// Since when its source or destination has been down. No other account gives back memory for one that is down.
    down: Option<Instant>,
}

impl AccountState {
    fn wants(&self) -> bool {
        self.borrowed > 0 || self.claims > 0
    }
}

impl BankState {
    fn id(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    /// What its accounts may borrow: its capacity less its accounts' reserves.
    fn borrowable(&self, capacity: usize) -> usize {
        capacity.saturating_sub(self.reserved)
    }

    /// What may be borrowed, split equally among `account` and the others that want to borrow now (rule 4).
    fn equal_part(&self, account: u64, capacity: usize) -> usize {
        let asking = self.accounts.get(&account).is_some_and(AccountState::wants);
        self.borrowable(capacity) / (self.wanting + usize::from(!asking))
    }

    /// Changes `account` with `change`, keeping the count of accounts that want to borrow.
    fn change(&mut self, account: u64, change: impl FnOnce(&mut AccountState)) {
        let Some(state) = self.accounts.get_mut(&account) else {
            return;
        };
        let wanted = state.wants();
        change(state);
        match (wanted, state.wants()) {
            (false, true) => self.wanting += 1,
            (true, false) => self.wanting -= 1,
            _ => {}
        }
    }

    /// Puts claim `id` of `account` in line for `need` bytes, or changes the bytes it needs.
    fn wait_in_line(&mut self, id: u64, account: u64, need: usize) {
        if self.claims.insert(id, (account, need)).is_none() {
            self.change(account, |a| a.claims += 1);
        }
    }

    /// Takes claim `id` out of the line, and returns whether it was in it.
    fn leave_line(&mut self, id: u64) -> bool {
        let Some((account, _)) = self.claims.remove(&id) else {
            return false;
        };
        self.change(account, |a| a.claims -= 1);
        true
    }

    /// How much of `bytes` a grant of `account` takes of the reserve now: all the reserve has left while the reserve's
    /// turn is free or `growing` has it, otherwise none.
    fn of_reserve(&self, account: u64, growing: Option<u64>, bytes: usize) -> usize {
        let account = self
            .accounts
            .get(&account)
            .expect("an account is open while it has grants");
        match account.turn.is_none() || account.turn == growing {
            true => bytes.min(account.reserve.saturating_sub(account.of_reserve)),
            false => 0,
        }
    }

    /// Returns whether `borrowed` more bytes are free to borrow, ignoring shares and claims.
    fn free(&self, borrowed: usize, capacity: usize) -> bool {
        borrowed <= self.borrowable(capacity).saturating_sub(self.borrowed)
    }

    /// Takes `of_reserve` of `account`'s reserve and `borrowed` of the bank. `growing` is the [`GrowingGrant`] that
    /// takes them, which gets the reserve's turn if any of the reserve is taken. It is None for bytes taken whole.
    fn hold(&mut self, account: &MemoryAccount, growing: Option<u64>, of_reserve: usize, borrowed: usize) {
        self.borrowed += borrowed;
        account.held.fetch_add(of_reserve + borrowed, Ordering::Relaxed);
        assert!(
            self.accounts.contains_key(&account.id),
            "an account is open while it has grants"
        );
        self.change(account.id, |account| {
            account.of_reserve += of_reserve;
            account.borrowed += borrowed;
            if of_reserve > 0 && growing.is_some() {
                account.turn = growing;
            }
        });
    }
}

impl MemoryBank {
    pub fn new(capacity: usize) -> Arc<MemoryBank> {
        Arc::new(MemoryBank {
            capacity,
            state: Mutex::new(BankState::default()),
            freed: Notify::new(),
        })
    }

    /// An account that keeps `reserve` bytes of the capacity for itself. It never fails: where the reserves exceed
    /// the capacity, nothing may be borrowed, and `fit` has warned that the deployment does not fit its worker.
    pub fn open(self: &Arc<Self>, reserve: usize) -> Arc<MemoryAccount> {
        let mut state = self.state.lock();
        let id = state.id();
        state.reserved += reserve;
        state.accounts.insert(
            id,
            AccountState {
                reserve,
                ..AccountState::default()
            },
        );
        Arc::new(MemoryAccount {
            bank: self.clone(),
            id,
            reserve,
            held: AtomicUsize::new(0),
            queue: None,
        })
    }

    /// Bytes borrowed above the accounts' reserves now.
    pub(crate) fn borrowed(&self) -> usize {
        self.state.lock().borrowed
    }
}

/// An account on a bank of its own with room for anything a test holds.
#[cfg(test)]
pub(crate) fn ample() -> Arc<MemoryAccount> {
    MemoryBank::new(1 << 40).open(0)
}

/// What one source or egress queue holds of its stage's bank. Shared by its takers, such as a receiver's connections.
pub struct MemoryAccount {
    bank: Arc<MemoryBank>,
    id: u64,
    reserve: usize,
    /// The bytes of its own grants.
    held: AtomicUsize,
    /// For the account of a destination's extra senders, the account of its queue.
    queue: Option<Arc<MemoryAccount>>,
}

impl std::fmt::Debug for MemoryAccount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryAccount").field("reserve", &self.reserve).finish()
    }
}

impl Drop for MemoryAccount {
    fn drop(&mut self) {
        if self.queue.is_some() {
            return;
        }
        // Every grant holds the account, so none is left to give anything back.
        let mut state = self.bank.state.lock();
        state.accounts.remove(&self.id);
        state.reserved -= self.reserve;
        drop(state);
        self.bank.freed.notify_waiters();
    }
}

/// The bytes can never be held: more than the account's reserve and everything it may borrow from its bank.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TooLarge {
    pub(crate) bytes: usize,
    pub(crate) most: usize,
}

impl std::fmt::Display for TooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} bytes is more than the {} bytes this worker can hold for it",
            self.bytes, self.most
        )
    }
}

impl std::error::Error for TooLarge {}

/// Why a grant could not grow past its account's reserve.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// The grant could never fit.
    TooLarge(TooLarge),
    /// The grant does not fit now: its account is at its share, the bank has no room, or a claim waits. Its taker
    /// takes a [`Claim`] for `need`, what the grant would have held in all.
    NoRoom { need: usize },
}

impl From<TooLarge> for Refused {
    fn from(e: TooLarge) -> Refused {
        Refused::TooLarge(e)
    }
}

impl MemoryAccount {
    /// A grant of `bytes`, taken whole, or `None` while there is no room.
    pub fn try_take(self: &Arc<Self>, bytes: usize) -> Result<Option<MemoryGrant>, TooLarge> {
        let mut grant = self.grant();
        Ok(grant.take(bytes, None)?.then_some(grant))
    }

    /// A grant of `bytes` whether or not there is room, for what cannot be refused (rule 8).
    pub(crate) fn take_anyway(self: &Arc<Self>, bytes: usize) -> MemoryGrant {
        let mut grant = self.grant();
        let mut state = self.bank.state.lock();
        grant.of_reserve = state.of_reserve(self.id, None, bytes);
        grant.borrowed = bytes - grant.of_reserve;
        state.hold(self, None, grant.of_reserve, grant.borrowed);
        drop(state);
        grant
    }

    /// A grant of `bytes` of the bank's spare room, or `None` when the bank has less (rule 9).
    pub(crate) fn take_spare(&self, bytes: usize) -> Option<SpareGrant> {
        let mut state = self.bank.state.lock();
        state.free(state.spare + bytes, self.bank.capacity).then(|| {
            state.spare += bytes;
            SpareGrant {
                bank: self.bank.clone(),
                bytes,
            }
        })
    }

    /// Whether [`SpareGrant`]s now have more than the bank's spare room, so some must be let go.
    pub(crate) fn spare_wanted(&self) -> bool {
        let state = self.bank.state.lock();
        !state.free(state.spare, self.bank.capacity)
    }

    /// A grant of nothing yet, which takes its bytes whole.
    pub(crate) fn grant(self: &Arc<Self>) -> MemoryGrant {
        MemoryGrant {
            account: self.clone(),
            of_reserve: 0,
            borrowed: 0,
        }
    }

    /// A grant of nothing yet, for something that grows as it arrives, such as a request whose body arrives read by
    /// read.
    pub(crate) fn growing_grant(self: &Arc<Self>) -> GrowingGrant {
        GrowingGrant {
            id: self.bank.state.lock().id(),
            grant: self.grant(),
        }
    }

    /// Blocks this thread until `claim`, made now when it is `None`, holds `need` bytes of room. Err when `need` could
    /// never fit; `claim` is then `None`.
    pub(crate) fn wait_blocking(self: &Arc<Self>, claim: &mut Option<Claim>, need: usize) -> Result<(), TooLarge> {
        let waited = claim.get_or_insert_with(|| self.claim()).wait_blocking(need);
        if waited.is_err() {
            *claim = None;
        }
        waited
    }

    /// Returns a claim of nothing yet, in line behind every claim made before it (rule 5).
    pub(crate) fn claim(self: &Arc<Self>) -> Claim {
        let id = self.bank.state.lock().id();
        Claim {
            account: self.clone(),
            id,
            room: self.grant(),
        }
    }

    /// An account for the extra senders of the destination whose queue has this one. The two have one reserve and one
    /// share between them (rule 4), and each counts what its own grants hold.
    pub fn for_senders(self: &Arc<Self>) -> Arc<MemoryAccount> {
        Arc::new(MemoryAccount {
            bank: self.bank.clone(),
            id: self.id,
            reserve: self.reserve,
            held: AtomicUsize::new(0),
            queue: Some(self.clone()),
        })
    }

    /// Whether a claim waits in its bank.
    pub(crate) fn claimed(&self) -> bool {
        !self.bank.state.lock().claims.is_empty()
    }

    /// Whether it has borrowed more than an equal part of what the oldest claim leaves to borrow. Once no account has,
    /// the claim finds room.
    pub(crate) fn blocks_claim(&self) -> bool {
        let state = self.bank.state.lock();
        state.claims.values().next().is_some_and(|(_, need)| {
            state.accounts[&self.id].borrowed > state.equal_part(self.id, self.bank.capacity.saturating_sub(*need))
        })
    }

    /// Its reserve and its share (rule 4). Pacing holds a queue to it, so queues on one bank leave each other room.
    pub(crate) fn most(&self) -> usize {
        let state = self.bank.state.lock();
        self.reserve + state.equal_part(self.id, self.bank.capacity)
    }

    /// [`MemoryAccount::most`], less what its destination's extra senders use of it.
    pub(crate) fn most_beside_senders(&self) -> usize {
        let state = self.bank.state.lock();
        let together = state.accounts.get(&self.id).map_or(0, |a| a.of_reserve + a.borrowed);
        drop(state);
        self.most().saturating_sub(together.saturating_sub(self.held()))
    }

    /// The most one grant of it could ever hold: its reserve and all it may borrow. Growing past it is
    /// [`TooLarge`].
    pub(crate) fn largest(&self) -> usize {
        self.reserve + self.bank.state.lock().borrowable(self.bank.capacity)
    }

    /// Returns the account's reserve.
    pub(crate) fn reserve(&self) -> usize {
        self.reserve
    }

    /// Completes when room is given back to its bank, for a taker that cannot hold its grant across the wait. Enable
    /// it before trying, so room given back between the try and the wait still wakes it.
    pub(crate) fn freed(&self) -> tokio::sync::futures::Notified<'_> {
        self.bank.freed.notified()
    }

    /// Whether it holds borrowed bytes that another account wants: one that is not down, and has a claim waiting or was
    /// just refused room. `down` is whether this account's source or destination is down now. What a down
    /// account borrowed is wanted only once it has been down for [`WANTED_FOR`].
    pub(crate) fn wanted(&self, down: bool) -> bool {
        let mut state = self.bank.state.lock();
        state.change(self.id, |a| a.down = down.then(|| a.down.unwrap_or_else(Instant::now)));
        let settled = |a: &AccountState| a.down.is_none_or(|since| since.elapsed() >= WANTED_FOR);
        state
            .accounts
            .get(&self.id)
            .is_some_and(|a| a.borrowed > 0 && settled(a))
            && (state.accounts.iter()).any(|(&id, a)| {
                let refused = a.refused.is_some_and(|at| at.elapsed() < WANTED_FOR);
                id != self.id && a.down.is_none() && (a.claims > 0 || refused)
            })
    }

    /// Notes that its source or destination went down long enough ago to give back what it borrowed.
    #[cfg(test)]
    pub(crate) fn went_down_long_ago(&self) {
        let since = Instant::now().checked_sub(WANTED_FOR).expect("the clock reaches back");
        self.bank.state.lock().change(self.id, |a| a.down = Some(since));
    }

    /// What its grants hold now.
    pub(crate) fn held(&self) -> usize {
        self.held.load(Ordering::Relaxed)
    }
}

/// Bytes granted to one payload, request, delivery unit or sender. They go wherever it goes and are given back when it
/// is dropped.
#[derive(Debug)]
pub struct MemoryGrant {
    account: Arc<MemoryAccount>,
    of_reserve: usize,
    borrowed: usize,
}

impl MemoryGrant {
    /// A grant of nothing, on a bank of its own that nothing else takes from: for a taker that holds no memory of its
    /// own, such as a destination sent to without a queue.
    pub(crate) fn nothing() -> MemoryGrant {
        static NOWHERE: std::sync::LazyLock<Arc<MemoryAccount>> =
            std::sync::LazyLock::new(|| MemoryBank::new(0).open(0));
        NOWHERE.grant()
    }

    pub(crate) fn bytes(&self) -> usize {
        self.of_reserve + self.borrowed
    }

    /// Whether any of its bytes are borrowed rather than of its account's reserve.
    pub(crate) fn borrows(&self) -> bool {
        self.borrowed > 0
    }

    /// Takes `bytes` more as [`MemoryGrant::try_take_more`] does, using what `claim` was granted first. When there is
    /// no room now, the refusal's `need` is what the grant has and `bytes`, in all.
    ///
    /// # Panics
    /// When `claim` is of another account.
    pub(crate) fn try_take_more_from(&mut self, claim: Option<&mut Claim>, bytes: usize) -> Result<(), Refused> {
        self.take_from(claim, bytes, None)
    }

    /// Takes `bytes` more as [`MemoryGrant::take`] does, taking what `claim` was granted first.
    fn take_from(&mut self, claim: Option<&mut Claim>, bytes: usize, growing: Option<u64>) -> Result<(), Refused> {
        let from_room = claim.as_ref().map_or(0, |claim| bytes.min(claim.room.bytes()));
        if !self.take(bytes - from_room, growing)? {
            return Err(Refused::NoRoom {
                need: self.bytes() + bytes,
            });
        }
        if let Some(claim) = claim {
            self.join(claim.room.split(from_room));
        }
        Ok(())
    }

    /// Takes `bytes` more if there is room now: from its account's reserve while the reserve's turn is free or
    /// `growing` has it, then borrowed, within its account's share and while no claim waits. All or nothing: on `false`
    /// it takes nothing. `growing` is as in [`BankState::hold`].
    fn take(&mut self, bytes: usize, growing: Option<u64>) -> Result<bool, TooLarge> {
        let bank = &self.account.bank;
        let account = self.account.id;
        let mut state = bank.state.lock();
        let total = self.bytes() + bytes;
        let most = self.account.reserve + state.borrowable(bank.capacity);
        if total > most {
            return Err(TooLarge { bytes: total, most });
        }
        let of_reserve = state.of_reserve(account, growing, bytes);
        let borrowed = bytes - of_reserve;
        if borrowed > 0 {
            let held = state.accounts.get(&account).map_or(0, |a| a.borrowed);
            let within_share = held + borrowed <= state.equal_part(account, bank.capacity);
            if !state.claims.is_empty() || !within_share || !state.free(borrowed, bank.capacity) {
                state.change(account, |a| a.refused = Some(Instant::now()));
                return Ok(false);
            }
        }
        state.hold(&self.account, growing, of_reserve, borrowed);
        self.of_reserve += of_reserve;
        self.borrowed += borrowed;
        Ok(true)
    }

    /// Takes `bytes` more if the bank has room now, whole, as [`MemoryAccount::try_take`] does, and answers whether it
    /// did; `false` takes nothing.
    pub(crate) fn try_take_more(&mut self, bytes: usize) -> Result<bool, TooLarge> {
        self.take(bytes, None)
    }

    /// Takes `bytes` more, as [`MemoryGrant::try_take_more`] does. Err says why it cannot: the bank has no room now, or
    /// never could.
    pub(crate) fn take_more(&mut self, bytes: usize) -> Result<(), String> {
        match self.try_take_more(bytes) {
            Ok(true) => Ok(()),
            Ok(false) => Err(format!("this worker has no memory free for {bytes} more bytes now")),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Sets what it holds to `bytes`: takes more as [`MemoryGrant::take_more`] does, or gives back the excess.
    pub(crate) fn resize(&mut self, bytes: usize) -> Result<(), String> {
        match bytes.checked_sub(self.bytes()) {
            Some(more) => self.take_more(more),
            None => {
                drop(self.split(self.bytes() - bytes));
                Ok(())
            }
        }
    }

    /// Adds what `other` has.
    ///
    /// # Panics
    /// When `other` is of another account: memory is never moved between accounts.
    pub(crate) fn join(&mut self, mut other: MemoryGrant) {
        assert!(
            Arc::ptr_eq(&self.account, &other.account),
            "a grant joins only one of its own account"
        );
        self.of_reserve += std::mem::take(&mut other.of_reserve);
        self.borrowed += std::mem::take(&mut other.borrowed);
    }

    /// Splits off `bytes` as a new grant, taken of the reserve first so that the reserve frees soonest.
    ///
    /// # Panics
    /// When `bytes` is more than it holds.
    pub(crate) fn split(&mut self, bytes: usize) -> MemoryGrant {
        assert!(bytes <= self.bytes(), "a grant splits off no more than it holds");
        let of_reserve = bytes.min(self.of_reserve);
        self.of_reserve -= of_reserve;
        self.borrowed -= bytes - of_reserve;
        MemoryGrant {
            account: self.account.clone(),
            of_reserve,
            borrowed: bytes - of_reserve,
        }
    }
}

/// Bytes of a bank's spare room (rule 9), given back when it is dropped.
pub(crate) struct SpareGrant {
    bank: Arc<MemoryBank>,
    bytes: usize,
}

impl Drop for SpareGrant {
    fn drop(&mut self) {
        // Nothing waits for spare room, so nothing is woken.
        self.bank.state.lock().spare -= self.bytes;
    }
}

/// A grant that takes its bytes piece by piece, as the data it is for arrives. It takes the reserve's turn with the
/// first bytes it takes of its account's reserve (rule 3), so the rest of the reserve is kept for its next pieces.
#[derive(Debug)]
pub(crate) struct GrowingGrant {
    grant: MemoryGrant,
    id: u64,
}

impl GrowingGrant {
    pub(crate) fn bytes(&self) -> usize {
        self.grant.bytes()
    }

    /// Takes `bytes` more, waiting until there is room while what it then holds fits its account's reserve. Past the
    /// reserve it waits for nothing (rule 5).
    pub(crate) async fn grow(&mut self, bytes: usize) -> Result<(), Refused> {
        self.grow_from(None, bytes).await
    }

    /// [`GrowingGrant::grow`], taking what `claim` was granted first.
    pub(crate) async fn grow_from(&mut self, mut claim: Option<&mut Claim>, bytes: usize) -> Result<(), Refused> {
        let account = self.grant.account.clone();
        loop {
            let mut freed = std::pin::pin!(account.freed());
            freed.as_mut().enable();
            match self.try_grow_from(claim.as_deref_mut(), bytes) {
                Err(Refused::NoRoom { need }) if need <= account.reserve => freed.await,
                grown => return grown,
            }
        }
    }

    /// Takes `bytes` more as [`GrowingGrant::try_grow`] does, using what `claim` was granted first. It refuses and
    /// panics as [`MemoryGrant::try_take_more_from`] does.
    pub(crate) fn try_grow_from(&mut self, claim: Option<&mut Claim>, bytes: usize) -> Result<(), Refused> {
        self.grant.take_from(claim, bytes, Some(self.id))
    }

    /// Takes `bytes` more if there is room now, and answers whether it did; on `false` it takes nothing.
    pub(crate) fn try_grow(&mut self, bytes: usize) -> Result<bool, TooLarge> {
        self.grant.take(bytes, Some(self.id))
    }

    /// Splits off `bytes` as [`MemoryGrant::split`] does. This grant keeps the reserve's turn while it still has
    /// reserve bytes.
    pub(crate) fn split(&mut self, bytes: usize) -> MemoryGrant {
        let part = self.grant.split(bytes);
        if self.grant.of_reserve == 0 {
            self.release_turn();
        }
        part
    }

    /// Returns the bytes as a [`MemoryGrant`] once done growing, and lets go of the reserve's turn.
    pub(crate) fn finished(mut self) -> MemoryGrant {
        self.split(self.bytes())
    }

    /// Lets go of the reserve's turn, if it has it, for a grant that keeps its bytes and grows again later.
    pub(crate) fn release_turn(&mut self) {
        let MemoryAccount { bank, id, .. } = &*self.grant.account;
        let mut state = bank.state.lock();
        let Some(account) = state.accounts.get_mut(id) else {
            return;
        };
        if account.turn != Some(self.id) {
            return;
        }
        account.turn = None;
        drop(state);
        bank.freed.notify_waiters();
    }
}

/// A taker's place in its bank's line for room past its account's reserve (rule 5), and the room it was granted. It
/// keeps its place while it waits again for more, and leaves the line when dropped.
pub struct Claim {
    account: Arc<MemoryAccount>,
    id: u64,
    /// Granted, and not yet moved to the taker's grant.
    room: MemoryGrant,
}

impl Claim {
    /// Waits, holding nothing else of the bank, until the claim holds `need` bytes of room in all: once it is the
    /// oldest claim waiting and the bank has room for all the bytes it still lacks, whole. Err when `need` could never
    /// fit.
    pub(crate) async fn wait(&mut self, need: usize) -> Result<(), TooLarge> {
        let bank = self.account.bank.clone();
        loop {
            let mut freed = std::pin::pin!(bank.freed.notified());
            freed.as_mut().enable();
            if self.try_fill(need)? {
                return Ok(());
            }
            freed.await;
        }
    }

    /// [`Claim::wait`], blocking this thread: for a taker that reads on a thread of its own, outside any runtime.
    pub(crate) fn wait_blocking(&mut self, need: usize) -> Result<(), TooLarge> {
        /// Wakes the thread that waits.
        struct Unpark(std::thread::Thread);
        impl std::task::Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }
        let waker = std::task::Waker::from(Arc::new(Unpark(std::thread::current())));
        let mut context = std::task::Context::from_waker(&waker);
        let mut wait = std::pin::pin!(self.wait(need));
        loop {
            if let std::task::Poll::Ready(waited) = wait.as_mut().poll(&mut context) {
                return waited;
            }
            std::thread::park();
        }
    }

    /// Fills its room to `need` if it is the oldest claim waiting and there is room for it whole; otherwise it waits in
    /// line.
    pub(crate) fn try_fill(&mut self, need: usize) -> Result<bool, TooLarge> {
        let bank = &self.account.bank;
        let account = self.account.id;
        let mut state = bank.state.lock();
        let most = self.account.reserve + state.borrowable(bank.capacity);
        if need > most {
            let left = state.leave_line(self.id);
            drop(state);
            if left {
                bank.freed.notify_waiters();
            }
            return Err(TooLarge { bytes: need, most });
        }
        let more = need.saturating_sub(self.room.bytes());
        let first = state.claims.keys().next().is_none_or(|&c| c >= self.id);
        let of_reserve = state.of_reserve(account, None, more);
        let borrowed = more - of_reserve;
        if !first || !state.free(borrowed, bank.capacity) {
            state.wait_in_line(self.id, account, need);
            drop(state);
            // The claim waits holding nothing (rule 5). Its room is given back after the bank's lock is released,
            // because giving back takes that lock.
            drop(std::mem::replace(&mut self.room, self.account.grant()));
            return Ok(false);
        }
        state.leave_line(self.id);
        state.hold(&self.account, None, of_reserve, borrowed);
        drop(state);
        self.room.of_reserve += of_reserve;
        self.room.borrowed += borrowed;
        // Others waited behind it.
        bank.freed.notify_waiters();
        Ok(true)
    }

    /// The room it was granted, for a taker that takes it all at once.
    pub(crate) fn into_room(mut self) -> MemoryGrant {
        self.room.split(self.room.bytes())
    }

    /// Puts `part` back in its room, for the taker's next read.
    ///
    /// # Panics
    /// When `part` is of another account.
    pub(crate) fn keep(&mut self, part: MemoryGrant) {
        self.room.join(part);
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        let bank = &self.account.bank;
        if bank.state.lock().leave_line(self.id) {
            bank.freed.notify_waiters();
        }
    }
}

impl Drop for GrowingGrant {
    fn drop(&mut self) {
        self.release_turn();
    }
}

impl Drop for MemoryGrant {
    fn drop(&mut self) {
        if self.bytes() == 0 {
            return;
        }
        let bank = &self.account.bank;
        let mut state = bank.state.lock();
        state.borrowed -= self.borrowed;
        self.account.held.fetch_sub(self.bytes(), Ordering::Relaxed);
        let (of_reserve, borrowed) = (self.of_reserve, self.borrowed);
        state.change(self.account.id, |account| {
            account.of_reserve -= of_reserve;
            account.borrowed -= borrowed;
        });
        drop(state);
        bank.freed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// Rule 9: spare room is what nobody borrows, and never keeps a grant from borrowing.
    #[test]
    fn spare_room_is_lent_until_it_is_borrowed() {
        let bank = MemoryBank::new(10);
        let (copies, other) = (bank.open(2), bank.open(0));
        let spare = copies.take_spare(8).expect("all but the reserve is spare");
        assert!(copies.take_spare(1).is_none());
        assert!(!copies.spare_wanted());
        let borrowed = other.try_take(8).unwrap().expect("nothing is borrowed");
        assert!(copies.spare_wanted());
        assert!(!other.wanted(true), "nobody was refused");
        drop(spare);
        assert!(!copies.spare_wanted());
        assert!(copies.take_spare(1).is_none());
        drop(borrowed);
        assert!(copies.take_spare(8).is_some());
    }

    #[test]
    fn a_grant_resizes_to_what_it_is_told_while_there_is_room() {
        let bank = MemoryBank::new(10);
        let account = bank.open(0);
        let mut grant = account.grant();
        grant.resize(8).unwrap();
        assert_eq!((grant.bytes(), account.held()), (8, 8));
        grant.resize(3).unwrap();
        assert_eq!((grant.bytes(), account.held()), (3, 3));
        let other = account.try_take(6).unwrap().expect("room for it");
        assert!(grant.resize(5).is_err(), "no room now");
        assert_eq!(grant.bytes(), 3, "a refused hold takes nothing");
        assert!(grant.resize(11).is_err(), "never room");
        drop(other);
        grant.resize(5).unwrap();
    }

    /// Rule 1: a reserve is its account's alone, and the rest may be borrowed.
    #[test]
    fn a_reserve_is_its_accounts_alone_and_the_rest_may_be_borrowed() {
        let bank = MemoryBank::new(100);
        let (a, b) = (bank.open(30), bank.open(30));
        let grant = a.try_take(70).unwrap().expect("its own 30 and the 40 it may borrow");
        assert_eq!(bank.borrowed(), 40);
        assert!(a.try_take(1).unwrap().is_none(), "b's reserve is not borrowed");
        assert!(b.try_take(30).unwrap().is_some(), "b's reserve is b's");
        drop(grant);
        drop(b);
        assert!(
            a.try_take(70).unwrap().is_some(),
            "a closed account's reserve goes back to the bank"
        );
    }

    /// A `MemoryGrant` never holds the turn, so two of one account take more side by side.
    #[test]
    fn grants_that_take_more_whole_do_so_side_by_side() {
        let bank = MemoryBank::new(100);
        let account = bank.open(0);
        let (mut a, mut b) = (account.grant(), account.grant());
        for _ in 0..3 {
            assert!(a.try_take_more(10).unwrap(), "a has room");
            assert!(b.try_take_more(10).unwrap(), "b has room beside a");
        }
        assert_eq!((a.bytes(), b.bytes(), bank.borrowed()), (30, 30, 60));
        assert!(!a.try_take_more(41).unwrap(), "nor more than the bank has left");
        assert_eq!(
            a.try_take_more(71),
            Err(TooLarge { bytes: 101, most: 100 }),
            "never room for all it would hold"
        );
        drop(a);
        assert_eq!(bank.borrowed(), 30, "a gives back all it added");
    }

    /// A reserve with room for every taker refuses none of them, even when they take at the same moment.
    #[test]
    fn grants_taken_whole_at_the_same_moment_all_take_the_reserve() {
        let account = MemoryBank::new(0).open(80);
        std::thread::scope(|threads| {
            for _ in 0..8 {
                threads.spawn(|| {
                    for _ in 0..10_000 {
                        assert!(
                            account.try_take(10).unwrap().is_some(),
                            "the reserve has room for all eight"
                        );
                    }
                });
            }
        });
    }

    /// Rule 2: a grant takes its account's reserve first, then borrows.
    #[test]
    fn a_grant_takes_its_reserve_first_then_borrows() {
        let bank = MemoryBank::new(100);
        let account = bank.open(10);
        let whole = account.try_take(8).unwrap().expect("room");
        assert_eq!((bank.borrowed(), account.held()), (0, 8), "all of it of the reserve");
        let more = account.try_take(12).unwrap().expect("room");
        assert_eq!(
            (bank.borrowed(), account.held()),
            (10, 20),
            "the reserve's last 2, then 10 borrowed"
        );
        drop((whole, more));
        assert_eq!(
            (bank.borrowed(), account.held()),
            (0, 0),
            "dropped, they give everything back"
        );
    }

    /// Rule 3: one grant at a time grows into its account's reserve, so a payload up to the reserve always finishes.
    #[test]
    fn one_grant_at_a_time_grows_into_its_accounts_reserve() {
        let bank = MemoryBank::new(20);
        let account = bank.open(10);
        let borrowing = bank
            .open(0)
            .try_take(10)
            .unwrap()
            .expect("another account empties the bank");
        let mut first = account.growing_grant();
        assert!(first.try_grow(4).unwrap(), "it takes the reserve's turn");
        let mut second = account.growing_grant();
        assert!(!second.try_grow(4).unwrap(), "the turn is taken, and the bank is dry");
        assert!(
            first.try_grow(6).unwrap(),
            "the turn's grant grows to the whole reserve"
        );
        drop(first);
        assert!(second.try_grow(4).unwrap(), "the turn was let go");
        drop(borrowing);
    }

    /// Rule 4: an account borrows at most an equal part of what may be borrowed, split among the accounts that want to
    /// borrow now, and two grants of one account grow past its reserve side by side.
    #[test]
    fn an_account_borrows_at_most_its_share() {
        let bank = MemoryBank::new(120);
        let (a, b) = (bank.open(10), bank.open(10));
        let mut first = a.growing_grant();
        assert!(first.try_grow(60).unwrap(), "alone, a may borrow all 100");
        let mut second = b.growing_grant();
        assert!(second.try_grow(10).unwrap(), "up to its reserve");
        assert!(second.try_grow(50).unwrap(), "b borrows its half");
        assert!(!second.try_grow(1).unwrap(), "and no more");
        assert!(!first.try_grow(1).unwrap(), "a holds its half too");
        let mut beside = a.growing_grant();
        assert!(!beside.try_grow(1).unwrap(), "a's share is a's, whichever grant asks");
        drop(second);
        assert!(beside.try_grow(50).unwrap(), "alone again, a borrows all there is");
        assert_eq!(first.bytes() + beside.bytes(), a.largest());
    }

    /// Rule 3: a grant waits for room only within its account's reserve, and past it is refused at once.
    #[tokio::test]
    async fn a_grant_waits_only_within_its_reserve() {
        let bank = MemoryBank::new(20);
        let account = bank.open(10);
        let other = bank
            .open(0)
            .try_take(10)
            .unwrap()
            .expect("another account empties the bank");
        let mut grant = account.growing_grant();
        assert_eq!(grant.grow(11).await, Err(Refused::NoRoom { need: 11 }));
        assert_eq!(grant.bytes(), 0, "a refused grant takes nothing");
        drop(other);
    }

    /// Rule 6: a grant of more than its account's reserve and all it may borrow could never fit, and is too large.
    #[test]
    fn a_grant_that_could_never_fit_is_too_large() {
        let bank = MemoryBank::new(100);
        let account = bank.open(20);
        let refused = account.try_take(101).expect_err("too large");
        assert_eq!(refused, TooLarge { bytes: 101, most: 100 });
        assert!(
            account.try_take(100).unwrap().is_some(),
            "its reserve and all it may borrow fit"
        );
        let crowded = MemoryBank::new(10);
        let (c, _d) = (crowded.open(8), crowded.open(8));
        let _own = c
            .try_take(8)
            .unwrap()
            .expect("reserves past the capacity: each is still its own");
        assert!(c.try_take(9).is_err(), "and nothing may be borrowed");
        assert!(c.try_take(1).unwrap().is_none(), "so what fits waits for the reserve");
    }

    /// A grant taken whole holds no turn and waits on none: it takes all it needs at once, or nothing.
    #[test]
    fn a_grant_taken_whole_holds_no_turn() {
        let bank = MemoryBank::new(100);
        let (a, b) = (bank.open(10), bank.open(10));
        let whole = a.try_take(80).unwrap().expect("room");
        let mut growing = b.growing_grant();
        assert!(growing.try_grow(20).unwrap(), "no turn holds it back");
        let mut reserve = a.growing_grant();
        assert!(
            !reserve.try_grow(1).unwrap(),
            "the bank is dry, and the whole grant took the reserve"
        );
        drop(whole);
        assert!(reserve.try_grow(10).unwrap(), "no turn held it back");
    }

    /// Rule 4: an account with a claim waiting wants to borrow, so it counts in the split.
    #[test]
    fn an_account_with_a_claim_waiting_counts_in_the_split() {
        let bank = MemoryBank::new(100);
        let (a, b) = (bank.open(10), bank.open(10));
        let held = a.try_take(90).unwrap().expect("its reserve and all it may borrow");
        assert_eq!(a.most(), 10 + 80, "b wants nothing");
        let mut claim = b.claim();
        assert!(!claim.try_fill(30).unwrap(), "the bank is dry");
        assert_eq!(a.most(), 10 + 40, "b's claim waits, so b counts");
        drop(claim);
        assert_eq!(a.most(), 10 + 80, "b wants nothing again");
        drop(held);
    }

    /// Rule 5: claims are served oldest first, each whole, and while one waits nothing else is borrowed.
    #[test]
    fn claims_are_served_oldest_first_and_whole() {
        let bank = MemoryBank::new(100);
        let (a, b, c) = (bank.open(10), bank.open(10), bank.open(10));
        let held = c.try_take(60).unwrap().expect("c borrows 50");
        let (mut first, mut second) = (a.claim(), b.claim());
        assert!(!first.try_fill(60).unwrap(), "a needs 50 borrowed, and 20 are free");
        assert!(
            !second.try_fill(10).unwrap(),
            "b fits its reserve, and still waits behind a"
        );
        assert!(
            c.try_take(1).unwrap().is_none(),
            "c borrows nothing while a claim waits"
        );
        assert!(b.try_take(10).unwrap().is_some(), "a reserve is still its account's");
        drop(held);
        assert!(first.try_fill(60).unwrap(), "70 are free: a's claim is granted whole");
        let mut payload = a.growing_grant();
        assert!(
            payload.try_grow_from(Some(&mut first), 60).is_ok(),
            "out of the claim's room"
        );
        assert_eq!(bank.borrowed(), 50, "the room moved, nothing more was borrowed");
        assert!(second.try_fill(10).unwrap(), "then b's");
    }

    /// Rule 5: a claim that waits again holds nothing, so two claims that are refused again never wait on each other.
    #[test]
    fn claims_that_wait_again_hold_nothing() {
        let bank = MemoryBank::new(100);
        let (a, b) = (bank.open(0), bank.open(0));
        let (mut first, mut second) = (a.claim(), b.claim());
        assert!(first.try_fill(40).unwrap());
        assert!(second.try_fill(40).unwrap());
        assert!(!first.try_fill(70).unwrap(), "a needs 30 more, and 20 are free");
        assert!(!second.try_fill(70).unwrap(), "a is older");
        assert!(
            first.try_fill(70).unwrap(),
            "neither holds room while it waits, so the oldest is granted"
        );
    }

    /// Rule 5: a claim that needs more keeps its place, and a claim dropped lets the next one go.
    #[test]
    fn a_claim_keeps_its_place_and_leaves_the_line_when_dropped() {
        let bank = MemoryBank::new(100);
        let (a, b, c) = (bank.open(0), bank.open(0), bank.open(0));
        let held = c.try_take(50).unwrap().expect("room");
        let (mut first, mut second) = (a.claim(), b.claim());
        assert!(first.try_fill(40).unwrap(), "granted at once");
        assert!(!second.try_fill(20).unwrap(), "10 are free");
        assert!(!first.try_fill(60).unwrap(), "a needs 20 more, and waits again");
        drop(held);
        assert!(!second.try_fill(20).unwrap(), "a is older, and waits first");
        assert!(first.try_fill(60).unwrap());
        drop(first);
        assert!(second.try_fill(20).unwrap(), "a left the line");
        let mut never = a.claim();
        assert_eq!(never.try_fill(101), Err(TooLarge { bytes: 101, most: 100 }));
    }

    /// A claim waiting wakes once room is given back, holding its room.
    #[tokio::test]
    async fn a_waiting_claim_is_granted_once_room_is_given_back() {
        let bank = MemoryBank::new(10);
        let account = bank.open(0);
        let held = account.try_take(10).unwrap().expect("room");
        let waiting = tokio::spawn({
            let account = account.clone();
            async move {
                let mut claim = account.claim();
                claim.wait(8).await.map(|()| claim.room.bytes())
            }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished(), "no room yet");
        drop(held);
        let granted = tokio::time::timeout(Duration::from_secs(5), waiting).await;
        assert_eq!(granted.expect("woken").expect("joined"), Ok(8));
    }

    /// Its taker keeps the finished grant while the next one grows, as a receiver's inbox does.
    #[test]
    fn a_finished_grant_keeps_its_bytes_and_lets_the_turn_go() {
        let account = MemoryBank::new(0).open(10);
        let mut request = account.growing_grant();
        assert!(request.try_grow(6).unwrap());
        let mut next = account.growing_grant();
        assert!(!next.try_grow(4).unwrap(), "the request holds the turn");
        let mut inbox = account.grant();
        inbox.join(request.finished());
        assert_eq!((inbox.bytes(), account.held()), (6, 6));
        assert!(next.try_grow(4).unwrap(), "the turn is free");
    }

    #[test]
    fn a_split_part_goes_back_on_its_own() {
        let bank = MemoryBank::new(30);
        let account = bank.open(10);
        let mut object = account.growing_grant();
        assert!(object.try_grow(30).unwrap(), "10 of the reserve, 20 borrowed");
        let payload = object.split(12);
        assert_eq!((payload.bytes(), object.bytes()), (12, 18));
        drop(payload);
        assert_eq!(
            bank.borrowed(),
            18,
            "the split-off grant took the reserve's 10 first, and 2 borrowed"
        );
        assert_eq!(account.held(), 18);
    }

    #[test]
    fn splitting_off_its_reserve_lets_the_turn_go() {
        let bank = MemoryBank::new(10);
        let account = bank.open(10);
        let mut connection = account.growing_grant();
        assert!(connection.try_grow(6).unwrap());
        let request = connection.split(6);
        let mut other = account.growing_grant();
        assert!(
            other.try_grow(4).unwrap(),
            "the connection holds none of the reserve, so its turn is free"
        );
        drop(request);
    }

    /// Within its reserve a grant waits for the reserve's turn, and takes once the grant holding it is done.
    #[tokio::test]
    async fn a_waiting_grant_takes_once_room_is_given_back() {
        let bank = MemoryBank::new(10);
        let account = bank.open(10);
        let held = account.try_take(10).unwrap().expect("its reserve");
        let waiting = tokio::spawn({
            let account = account.clone();
            async move {
                let mut grant = account.growing_grant();
                grant.grow(5).await.map(|()| grant.bytes())
            }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished(), "no room yet");
        drop(held);
        let taken = tokio::time::timeout(Duration::from_secs(5), waiting).await;
        assert_eq!(taken.expect("woken").expect("joined"), Ok(5));
    }

    /// Only an account that borrowed keeps another out, and only one that is not down is given anything back.
    #[test]
    fn an_account_is_wanted_while_it_borrows_and_another_is_refused_or_waits() {
        let bank = MemoryBank::new(2 + 10);
        let (borrower, reserved, other) = (bank.open(0), bank.open(2), bank.open(0));
        let held = borrower.try_take(10).unwrap().unwrap();
        let _of_reserve = reserved.try_take(2).unwrap().unwrap();
        for down in [&borrower, &reserved] {
            down.went_down_long_ago();
        }
        assert!(!borrower.wanted(true), "nobody was refused");
        assert!(other.try_take(4).unwrap().is_none());
        assert!(borrower.wanted(true));
        assert!(!reserved.wanted(true), "it borrowed nothing");
        let long_ago = Instant::now().checked_sub(WANTED_FOR).expect("the clock reaches back");
        bank.state.lock().change(other.id, |a| a.refused = Some(long_ago));
        assert!(!borrower.wanted(true), "it has not asked again since");
        let mut claim = other.claim();
        assert!(!claim.try_fill(4).unwrap());
        assert!(borrower.wanted(true), "a claim wants its room until it is filled");
        drop(held);
        assert!(!borrower.wanted(true), "it gave everything back");
    }

    /// Of two accounts that one outage stops, the first to go down keeps what it borrowed until the other has had time
    /// to go down too. The other then wants nothing.
    #[test]
    fn accounts_that_go_down_together_give_nothing_back_for_each_other() {
        let bank = MemoryBank::new(10);
        let (first, second) = (bank.open(0), bank.open(0));
        let _held = first.try_take(10).unwrap().unwrap();
        assert!(second.try_take(4).unwrap().is_none());
        assert!(!second.wanted(false));
        assert!(
            first.wanted(false),
            "what it was refused counts at once for one that is up"
        );
        assert!(!first.wanted(true), "the other may be about to go down");
        assert!(!second.wanted(true));
        first.went_down_long_ago();
        assert!(!first.wanted(true), "the other is down");
        assert!(!second.wanted(false));
        assert!(first.wanted(true), "the other is up again and was just refused");
    }
}
