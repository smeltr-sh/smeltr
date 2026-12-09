//! The memory one stage's sources or egress queues share, and what each of them holds of it.
//!
//! A [`MemoryBank`] is one stage's memory: `fit` sizes it to what the worker may use. Each source or queue opens a
//! [`MemoryAccount`] on it with a reserve, counted inside the bank's capacity and never borrowed by another. What one
//! payload, request, delivery unit or sender holds is a [`MemoryGrant`], which goes wherever that thing goes and gives
//! its bytes back when it is dropped.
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
//! 3. One grant at a time grows into its account's reserve: the reserve's turn. So a payload of up to the reserve
//!    always finishes, whatever its account's other grants hold.
//! 4. One grant at a time grows past its account's reserve: the bank's turn. Every other grant that grows waits
//!    holding at most its account's reserve, so the grant with the turn can grow as far as its account may hold.
//! 5. A grant of more than its account's reserve and all it may borrow could never fit, and is [`TooLarge`].
//! 6. An account's share is its reserve and an equal part of what may be borrowed, split among the accounts that borrow
//!    and those the bank refused room since their grants last grew. So an account refused room still counts.
//!
//! A grant taken whole holds no turn. It holds what it took until it is dropped.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::Notify;

use crate::sync::Mutex;

/// One stage's memory, shared by the accounts opened on it.
pub struct MemoryBank {
    capacity: usize,
    state: Mutex<BankState>,
    /// Woken whenever bytes are given back or a turn is let go, so a grant waiting for room looks again.
    freed: Notify,
}

#[derive(Default)]
struct BankState {
    /// The reserves of the accounts open on it.
    reserved: usize,
    /// Bytes borrowed above the accounts' reserves.
    borrowed: usize,
    next: u64,
    accounts: HashMap<u64, AccountState>,
    /// The grant that holds the bank's turn: the one growing past its account's reserve.
    growing_past: Option<u64>,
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
    /// Whether the bank refused room for one of the account's grants and none of its grants has grown since.
    refused: bool,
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

    /// What may be borrowed, split equally among `account` and the others that borrow or were refused room (rule 6).
    fn equal_part(&self, account: u64, capacity: usize) -> usize {
        let borrowers = (self.accounts.iter())
            .filter(|&(&a, s)| a == account || s.borrowed > 0 || s.refused)
            .count();
        self.borrowable(capacity) / borrowers.max(1)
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
}

impl std::fmt::Debug for MemoryAccount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryAccount").field("reserve", &self.reserve).finish()
    }
}

impl Drop for MemoryAccount {
    fn drop(&mut self) {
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

impl MemoryAccount {
    /// A grant of `bytes`, taken whole, waiting until there is room.
    pub(crate) async fn take(self: &Arc<Self>, bytes: usize) -> Result<MemoryGrant, TooLarge> {
        let mut grant = self.grant();
        grant.grow(bytes).await?;
        grant.done_growing();
        Ok(grant)
    }

    /// A grant of `bytes`, taken whole, or `None` while there is no room.
    pub fn try_take(self: &Arc<Self>, bytes: usize) -> Result<Option<MemoryGrant>, TooLarge> {
        let mut grant = self.grant();
        Ok(match grant.try_grow(bytes)? {
            true => {
                grant.done_growing();
                Some(grant)
            }
            false => None,
        })
    }

    /// A grant of nothing yet, for something that grows as it arrives, such as a request whose body arrives read by read.
    pub(crate) fn grant(self: &Arc<Self>) -> MemoryGrant {
        let id = self.bank.state.lock().id();
        MemoryGrant {
            account: self.clone(),
            id,
            of_reserve: 0,
            borrowed: 0,
        }
    }

    /// Its share (rule 6). Pacing holds a queue to it, so queues on one bank leave each other room. A hint: no take is
    /// held to it.
    pub(crate) fn most(&self) -> usize {
        let state = self.bank.state.lock();
        self.reserve + state.equal_part(self.id, self.bank.capacity)
    }

    /// The most one grant of it could ever hold: its reserve and all it may borrow. Growing past it is
    /// [`TooLarge`].
    pub(crate) fn largest(&self) -> usize {
        self.reserve + self.bank.state.lock().borrowable(self.bank.capacity)
    }

    /// Completes when room is given back to its bank, for a taker that cannot hold its grant across the wait. Enable
    /// it before trying, so room given back between the try and the wait still wakes it.
    pub(crate) fn freed(&self) -> tokio::sync::futures::Notified<'_> {
        self.bank.freed.notified()
    }

    /// What its grants hold now.
    pub(crate) fn held(&self) -> usize {
        let state = self.bank.state.lock();
        state.accounts.get(&self.id).map_or(0, |a| a.of_reserve + a.borrowed)
    }
}

/// Bytes granted to one payload, request, delivery unit or sender. They go wherever it goes and are given back when it
/// is dropped.
pub struct MemoryGrant {
    account: Arc<MemoryAccount>,
    id: u64,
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

    /// Takes `bytes` more, waiting until there is room.
    pub(crate) async fn grow(&mut self, bytes: usize) -> Result<(), TooLarge> {
        let bank = self.account.bank.clone();
        loop {
            let mut freed = std::pin::pin!(bank.freed.notified());
            freed.as_mut().enable();
            if self.try_grow(bytes)? {
                return Ok(());
            }
            freed.await;
        }
    }

    /// Takes `bytes` more, blocking this thread until there is room: for a source that reads on a thread of its own,
    /// outside any runtime.
    pub(crate) fn grow_blocking(&mut self, bytes: usize) -> Result<(), TooLarge> {
        /// Wakes the thread that waits.
        struct Unpark(std::thread::Thread);
        impl std::task::Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }
        let waker = std::task::Waker::from(Arc::new(Unpark(std::thread::current())));
        let mut context = std::task::Context::from_waker(&waker);
        let mut grow = std::pin::pin!(self.grow(bytes));
        loop {
            if let std::task::Poll::Ready(grown) = grow.as_mut().poll(&mut context) {
                return grown;
            }
            std::thread::park();
        }
    }

    /// Takes `bytes` more if there is room now: from its account's reserve while the reserve's turn is free or its own,
    /// then from the bank, past the reserve only with the bank's turn. All or nothing: `false` takes nothing.
    pub(crate) fn try_grow(&mut self, bytes: usize) -> Result<bool, TooLarge> {
        let bank = &self.account.bank;
        let reserve = self.account.reserve;
        let mut state = bank.state.lock();
        let total = self.bytes() + bytes;
        let most = reserve + state.borrowable(bank.capacity);
        if total > most {
            return Err(TooLarge { bytes: total, most });
        }
        let past_reserve = total > reserve;
        if past_reserve && state.growing_past.is_some_and(|g| g != self.id) {
            return Ok(false);
        }
        let account = state
            .accounts
            .get(&self.account.id)
            .expect("an account is open while it has grants");
        let reserve_free = match account.turn.is_none_or(|t| t == self.id) {
            true => account.reserve.saturating_sub(account.of_reserve),
            false => 0,
        };
        let of_reserve = bytes.min(reserve_free);
        let borrowed = bytes - of_reserve;
        let borrowable_free = state.borrowable(bank.capacity).saturating_sub(state.borrowed);
        let account_id = self.account.id;
        let account = state.accounts.get_mut(&account_id).expect("checked above");
        account.refused = borrowed > 0 && borrowed > borrowable_free;
        if account.refused {
            return Ok(false);
        }
        state.borrowed += borrowed;
        let account = state.accounts.get_mut(&account_id).expect("checked above");
        account.of_reserve += of_reserve;
        account.borrowed += borrowed;
        if of_reserve > 0 {
            account.turn = Some(self.id);
        }
        if past_reserve {
            state.growing_past = Some(self.id);
        }
        self.of_reserve += of_reserve;
        self.borrowed += borrowed;
        Ok(true)
    }

    /// Takes `bytes` more if the bank has room now, whole, as [`MemoryAccount::try_take`] does, and answers whether it
    /// did; `false` takes nothing. It holds no turn, so grants that grow piece by piece for as long as they are held
    /// grow side by side.
    pub(crate) fn try_add(&mut self, bytes: usize) -> Result<bool, TooLarge> {
        Ok(match self.account.try_take(bytes)? {
            Some(more) => {
                self.join(more);
                true
            }
            None => false,
        })
    }

    /// Takes `bytes` more, as [`MemoryGrant::try_add`] does. Err says why it cannot: the bank has no room now, or never
    /// could.
    pub(crate) fn add(&mut self, bytes: usize) -> Result<(), String> {
        match self.try_add(bytes) {
            Ok(true) => Ok(()),
            Ok(false) => Err(format!("this worker has no memory free for {bytes} more bytes now")),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Sets what it holds to `bytes`: takes more as [`MemoryGrant::add`] does, or gives back the excess.
    pub(crate) fn resize(&mut self, bytes: usize) -> Result<(), String> {
        match bytes.checked_sub(self.bytes()) {
            Some(more) => self.add(more),
            None => {
                drop(self.split(self.bytes() - bytes));
                Ok(())
            }
        }
    }

    /// Adds `other`, which is done growing: its turns are let go.
    ///
    /// # Panics
    /// When `other` is of another account: memory is never moved between accounts.
    pub(crate) fn join(&mut self, mut other: MemoryGrant) {
        assert!(
            Arc::ptr_eq(&self.account, &other.account),
            "a grant joins only one of its own account"
        );
        other.done_growing();
        self.of_reserve += std::mem::take(&mut other.of_reserve);
        self.borrowed += std::mem::take(&mut other.borrowed);
    }

    /// Splits off `bytes` as a new grant, taken of the reserve first so that the reserve frees soonest. The new grant
    /// holds no turn. This grant keeps the reserve's turn while it still holds reserve bytes, and the bank's turn while
    /// it still holds more than its account's reserve.
    ///
    /// # Panics
    /// When `bytes` is more than it holds.
    pub(crate) fn split(&mut self, bytes: usize) -> MemoryGrant {
        assert!(bytes <= self.bytes(), "a grant splits off no more than it holds");
        let of_reserve = bytes.min(self.of_reserve);
        self.of_reserve -= of_reserve;
        self.borrowed -= bytes - of_reserve;
        let id = self.account.bank.state.lock().id();
        let part = MemoryGrant {
            account: self.account.clone(),
            id,
            of_reserve,
            borrowed: bytes - of_reserve,
        };
        self.let_go(self.of_reserve == 0, self.bytes() <= self.account.reserve);
        part
    }

    /// Lets go of whichever turns it holds.
    pub(crate) fn done_growing(&mut self) {
        self.let_go(true, true);
    }

    /// Lets go of the reserve's turn when `turn`, and of the bank's when `past`, where it holds them.
    fn let_go(&mut self, turn: bool, past: bool) {
        let bank = &self.account.bank;
        let mut state = bank.state.lock();
        let mut let_go = false;
        if past && state.growing_past == Some(self.id) {
            state.growing_past = None;
            let_go = true;
        }
        if turn
            && let Some(account) = state.accounts.get_mut(&self.account.id)
            && account.turn == Some(self.id)
        {
            account.turn = None;
            let_go = true;
        }
        drop(state);
        if let_go {
            bank.freed.notify_waiters();
        }
    }
}

impl std::fmt::Debug for MemoryGrant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryGrant")
            .field("of_reserve", &self.of_reserve)
            .field("borrowed", &self.borrowed)
            .finish()
    }
}

impl Drop for MemoryGrant {
    fn drop(&mut self) {
        self.done_growing();
        if self.bytes() == 0 {
            return;
        }
        let bank = &self.account.bank;
        let mut state = bank.state.lock();
        state.borrowed -= self.borrowed;
        if let Some(account) = state.accounts.get_mut(&self.account.id) {
            account.of_reserve -= self.of_reserve;
            account.borrowed -= self.borrowed;
        }
        drop(state);
        bank.freed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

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

    /// Grants that grow with `try_add` hold no turn, so two that grow piece by piece past their reserves grow side by
    /// side; with `try_grow` the second would wait on the first.
    #[test]
    fn grants_that_add_whole_takes_grow_side_by_side() {
        let bank = MemoryBank::new(100);
        let account = bank.open(0);
        let (mut a, mut b) = (account.grant(), account.grant());
        for _ in 0..3 {
            assert!(a.try_add(10).unwrap(), "a has room");
            assert!(b.try_add(10).unwrap(), "b has room beside a");
        }
        assert_eq!((a.bytes(), b.bytes(), bank.borrowed()), (30, 30, 60));
        assert!(!a.try_add(41).unwrap(), "nor more than the bank has left");
        drop(a);
        assert_eq!(bank.borrowed(), 30, "a gives back all it added");

        let mut growing = account.grant();
        assert!(growing.try_grow(10).unwrap());
        assert!(
            !b.try_add(10).unwrap(),
            "a whole take waits on a grant that holds the bank's turn (rule 4)"
        );
        drop(growing);
        assert!(b.try_add(10).unwrap());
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
        let mut first = account.grant();
        assert!(first.try_grow(4).unwrap(), "it takes the reserve's turn");
        let mut second = account.grant();
        assert!(!second.try_grow(4).unwrap(), "the turn is taken, and the bank is dry");
        assert!(
            first.try_grow(6).unwrap(),
            "the turn's grant grows to the whole reserve"
        );
        drop(first);
        assert!(second.try_grow(4).unwrap(), "the turn was let go");
        drop(borrowing);
    }

    /// Rule 4: one grant at a time grows past its account's reserve. Every other one waits holding at most its
    /// account's reserve, so the grant with the turn grows as far as its account may hold.
    #[test]
    fn one_grant_at_a_time_grows_past_its_accounts_reserve() {
        let bank = MemoryBank::new(120);
        let (a, b) = (bank.open(10), bank.open(10));
        let mut first = a.grant();
        assert!(first.try_grow(60).unwrap(), "it takes the bank's turn");
        let mut second = b.grant();
        assert!(second.try_grow(10).unwrap(), "up to its reserve needs no turn");
        assert!(!second.try_grow(1).unwrap(), "past it waits for the bank's turn");
        assert_eq!(bank.borrowed(), 50, "the waiting grant holds none of the bank");
        assert!(first.try_grow(50).unwrap());
        assert_eq!(
            first.bytes(),
            a.largest(),
            "the grant with the turn grew as far as it may"
        );
        drop(first);
        assert!(second.try_grow(1).unwrap(), "the turn was let go");
    }

    /// Rule 5: a grant of more than its account's reserve and all it may borrow could never fit, and is too large.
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
        let mut growing = b.grant();
        assert!(growing.try_grow(20).unwrap(), "the bank's turn is free");
        let mut reserve = a.grant();
        assert!(
            !reserve.try_grow(1).unwrap(),
            "the bank is dry, and the whole grant took the reserve"
        );
        drop(whole);
        assert!(reserve.try_grow(10).unwrap(), "no turn held it back");
    }

    /// Two whole takes larger than an equal share each go once there is room: no share holds them back.
    /// Rule 6: an account's share is an equal part of what may be borrowed among those that borrow and those refused
    /// room, so an account refused room still counts.
    #[test]
    fn an_account_refused_room_counts_in_the_split() {
        let bank = MemoryBank::new(100);
        let (a, b) = (bank.open(10), bank.open(10));
        let held = a.try_take(90).unwrap().expect("its reserve and all it may borrow");
        assert_eq!(a.most(), 10 + 80, "b borrows nothing and was refused nothing");
        assert!(b.try_take(20).unwrap().is_none(), "the bank is dry");
        assert_eq!(a.most(), 10 + 40, "b was refused room, so it counts");
        drop(held);
        let taken = b.try_take(20).unwrap().expect("room came back");
        assert_eq!(a.most(), 10 + 40, "b borrows");
        drop(taken);
        assert_eq!(a.most(), 10 + 80, "b neither borrows nor was refused since");
    }

    #[test]
    fn a_whole_take_larger_than_an_equal_share_goes_once_there_is_room() {
        let bank = MemoryBank::new(100);
        let (a, b) = (bank.open(10), bank.open(10));
        let held = a.try_take(90).unwrap().expect("room");
        assert!(b.try_take(90).unwrap().is_none(), "no room");
        assert!(a.try_take(90).unwrap().is_none(), "no room");
        assert_eq!(b.most(), 10 + 40, "pacing's hint is an equal share");
        drop(held);
        assert!(b.try_take(90).unwrap().is_some(), "all 80 it may borrow are free");
    }

    #[test]
    fn joining_lets_the_turn_go_and_keeps_the_bytes() {
        let bank = MemoryBank::new(10);
        let account = bank.open(10);
        let mut inbox = account.grant();
        let mut request = account.grant();
        assert!(request.try_grow(6).unwrap());
        inbox.join(request);
        assert_eq!((inbox.bytes(), account.held()), (6, 6));
        let mut next = account.grant();
        assert!(
            next.try_grow(4).unwrap(),
            "the next request takes what is left of the reserve"
        );
    }

    #[test]
    fn a_split_part_goes_back_on_its_own() {
        let bank = MemoryBank::new(30);
        let account = bank.open(10);
        let mut object = account.grant();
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
        let mut connection = account.grant();
        assert!(connection.try_grow(6).unwrap());
        let request = connection.split(6);
        let mut other = account.grant();
        assert!(
            other.try_grow(4).unwrap(),
            "the connection holds none of the reserve, so its turn is free"
        );
        drop(request);
    }

    #[tokio::test]
    async fn a_waiting_grant_takes_once_room_is_given_back() {
        let bank = MemoryBank::new(10);
        let account = bank.open(0);
        let held = account.try_take(10).unwrap().expect("room");
        let waiting = tokio::spawn({
            let account = account.clone();
            async move { account.take(5).await.map(|g| g.bytes()) }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished(), "no room yet");
        drop(held);
        let taken = tokio::time::timeout(Duration::from_secs(5), waiting).await;
        assert_eq!(taken.expect("woken").expect("joined"), Ok(5));
    }
}
