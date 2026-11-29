//! The memory one stage's sources or egress queues share, and what each of them holds of it.
//!
//! A [`MemoryBank`] is one stage's memory: `fit` sizes it to what the worker may use. Each source or queue opens a
//! [`MemoryAccount`] on it with a reserve, counted inside the bank's capacity and never lent to another. What one
//! payload, request, delivery unit or sender holds is a [`MemoryGrant`], which goes wherever that thing goes and gives
//! its bytes back when it is dropped.
//!
//! ```text
//! MemoryBank (capacity)
//! ├─ reserves of its accounts        never lent
//! └─ the rest                        lent above each account's reserve, in equal shares while anyone waits
//!
//! MemoryAccount (reserve)
//! └─ MemoryGrant per payload         taken whole: the bank, then the reserve; growing: the reserve, then the bank
//! ```
//!
//! Two rules keep every stage moving whatever the others hold:
//!
//! 1. A grant taken whole borrows what the bank lends, and only the rest of its account's reserve, so the reserve is
//!    there for whichever grant needs it once the bank runs dry. A grant that grows takes its reserve first, so one
//!    waiting for the bank's turn holds nothing of the bank. One grant at a time grows into the reserve: the
//!    reserve's turn.
//!    It takes the turn with its first reserve bytes, and lets it go once it holds none, is joined into another, or is dropped.
//!    A grant taken whole never holds it. So the reserve always lets one payload of up to its size finish.
//! 2. One grant at a time in a bank grows past its account's reserve: the bank's turn. A grant any larger waits for
//!    it. So two large payloads never each hold half of what both need.
//!
//! A grant that could never fit, more than its reserve and all the bank lends, is refused with [`TooLarge`].

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Notify;

use crate::sync::Mutex;

/// How long a refused grant keeps its bank contended, holding every account to an equal share.
const WANTING_FOR: Duration = Duration::from_secs(1);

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
    /// Bytes lent above the accounts' reserves.
    lent: usize,
    next: u64,
    accounts: HashMap<u64, AccountState>,
    /// The grant that holds the bank's turn: the one growing past its account's reserve.
    growing_past: Option<u64>,
    /// The accounts refused lately, and when.
    wanting: HashMap<u64, Instant>,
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
}

impl BankState {
    fn id(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    /// What the bank lends: its capacity less its accounts' reserves.
    fn lendable(&self, capacity: usize) -> usize {
        capacity.saturating_sub(self.reserved)
    }

    fn prune(&mut self, now: Instant) {
        self.wanting
            .retain(|_, at| now.saturating_duration_since(*at) < WANTING_FOR);
    }

    /// The most `account` may borrow now: everything while no other account waits, else an equal share among those
    /// borrowing or waiting.
    fn share(&self, account: u64, capacity: usize) -> usize {
        let lendable = self.lendable(capacity);
        if !self.wanting.keys().any(|&a| a != account) {
            return lendable;
        }
        let contenders = self
            .accounts
            .iter()
            .filter(|&(&a, s)| a == account || s.borrowed > 0 || self.wanting.contains_key(&a))
            .count();
        lendable / contenders.max(1)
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
    /// the capacity, the bank lends nothing, and `fit` has warned that the deployment does not fit its worker.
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

    /// Bytes lent above the accounts' reserves now.
    pub(crate) fn lent(&self) -> usize {
        self.state.lock().lent
    }
}

/// What one source or egress queue holds of its stage's bank. Shared by its takers, such as a receiver's connections.
pub struct MemoryAccount {
    bank: Arc<MemoryBank>,
    id: u64,
    reserve: usize,
}

impl Drop for MemoryAccount {
    fn drop(&mut self) {
        // Every grant holds the account, so none is left to give anything back.
        let mut state = self.bank.state.lock();
        state.accounts.remove(&self.id);
        state.reserved -= self.reserve;
        state.wanting.remove(&self.id);
        drop(state);
        self.bank.freed.notify_waiters();
    }
}

/// The bytes can never be held: more than the account's reserve and everything its bank lends.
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
        grant.grow_by(bytes, Order::BankFirst).await?;
        grant.done_growing();
        Ok(grant)
    }

    /// A grant of `bytes`, taken whole, or `None` while there is no room.
    pub fn try_take(self: &Arc<Self>, bytes: usize) -> Result<Option<MemoryGrant>, TooLarge> {
        let mut grant = self.grant();
        Ok(match grant.try_grow_by(bytes, Order::BankFirst)? {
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

    /// The most it may hold now: its reserve and its share of the bank. A hint, for pacing: it may change the moment
    /// it is read, and only a take decides.
    pub(crate) fn most(&self) -> usize {
        let mut state = self.bank.state.lock();
        state.prune(Instant::now());
        self.reserve + state.share(self.id, self.bank.capacity)
    }

    /// The most one grant of it could ever hold: its reserve and all the bank lends. Growing past it is
    /// [`TooLarge`].
    pub(crate) fn largest(&self) -> usize {
        self.reserve + self.bank.state.lock().lendable(self.bank.capacity)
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

/// Which a take draws on first, the bank or the reserve.
#[derive(Clone, Copy)]
enum Order {
    /// The bank, so the reserve is there for whichever grant needs it once the bank runs dry: for a grant taken whole,
    /// which holds nothing while it waits.
    BankFirst,
    /// The reserve, so a grant that grows waits for the bank's turn holding nothing of the bank.
    ReserveFirst,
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
        self.grow_by(bytes, Order::ReserveFirst).await
    }

    async fn grow_by(&mut self, bytes: usize, order: Order) -> Result<(), TooLarge> {
        let bank = self.account.bank.clone();
        loop {
            let mut freed = std::pin::pin!(bank.freed.notified());
            freed.as_mut().enable();
            if self.try_grow_by(bytes, order)? {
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

    /// Takes `bytes` more if there is room now: of its account's reserve while the reserve's turn is free or its own,
    /// and what the bank lends past that. A grant waiting for the bank's turn then holds only its reserve, so the grant
    /// with the turn can always grow as far as its account may hold ([`MemoryAccount::largest`]). All or nothing:
    /// `false` takes nothing, and marks the account as waiting.
    pub(crate) fn try_grow(&mut self, bytes: usize) -> Result<bool, TooLarge> {
        self.try_grow_by(bytes, Order::ReserveFirst)
    }

    fn try_grow_by(&mut self, bytes: usize, order: Order) -> Result<bool, TooLarge> {
        let bank = &self.account.bank;
        let reserve = self.account.reserve;
        let mut state = bank.state.lock();
        let now = Instant::now();
        state.prune(now);
        let total = self.bytes() + bytes;
        let most = reserve + state.lendable(bank.capacity);
        if total > most {
            return Err(TooLarge { bytes: total, most });
        }
        let past_reserve = total > reserve;
        if past_reserve && state.growing_past.is_some_and(|g| g != self.id) {
            state.wanting.insert(self.account.id, now);
            return Ok(false);
        }
        let account = state
            .accounts
            .get(&self.account.id)
            .expect("an account is open while it has grants");
        // The grant with the bank's turn borrows past its share: the accounts waiting for that turn hold only their
        // reserves, so waiting on them frees nothing.
        let share = match state.growing_past == Some(self.id) {
            true => state.lendable(bank.capacity),
            false => state.share(self.account.id, bank.capacity),
        };
        let lends =
            (state.lendable(bank.capacity).saturating_sub(state.lent)).min(share.saturating_sub(account.borrowed));
        let reserve_free = match account.turn.is_none_or(|t| t == self.id) {
            true => account.reserve.saturating_sub(account.of_reserve),
            false => 0,
        };
        let borrowed = match order {
            Order::BankFirst => bytes.min(lends),
            Order::ReserveFirst => bytes.saturating_sub(reserve_free).min(lends),
        };
        let of_reserve = bytes - borrowed;
        let reserves = of_reserve == 0
            || (account.turn.is_none_or(|t| t == self.id) && account.of_reserve + of_reserve <= account.reserve);
        if !reserves {
            state.wanting.insert(self.account.id, now);
            return Ok(false);
        }
        state.lent += borrowed;
        let account = state.accounts.get_mut(&self.account.id).expect("checked above");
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
    fn done_growing(&mut self) {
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
        state.lent -= self.borrowed;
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

    #[test]
    fn a_grant_borrows_first_and_takes_the_reserve_once_the_bank_runs_dry() {
        let bank = MemoryBank::new(100);
        let account = bank.open(10);
        let borrowed = account.try_take(80).unwrap().expect("the bank lends 90");
        assert_eq!((bank.lent(), account.held()), (80, 80));
        let mixed = account.try_take(15).unwrap().expect("10 lent, 5 of the reserve");
        assert_eq!((bank.lent(), account.held()), (90, 95));
        drop((borrowed, mixed));
        assert_eq!(
            (bank.lent(), account.held()),
            (0, 0),
            "dropping them gives everything back"
        );
    }

    #[test]
    fn reserves_count_inside_the_capacity_and_are_never_lent() {
        let bank = MemoryBank::new(100);
        let a = bank.open(30);
        let _b = bank.open(30);
        let grant = a.try_take(70).unwrap().expect("the 40 the bank lends and its own 30");
        assert_eq!(bank.lent(), 40);
        assert!(a.try_take(1).unwrap().is_none(), "b's reserve is not lent");
        drop(grant);
    }

    #[test]
    fn more_than_the_reserve_and_the_bank_is_too_large() {
        let bank = MemoryBank::new(100);
        let account = bank.open(20);
        let refused = account.try_take(101).expect_err("too large");
        assert_eq!(refused, TooLarge { bytes: 101, most: 100 });
        assert!(
            account.try_take(100).unwrap().is_some(),
            "the reserve and all the bank lends fit"
        );
    }

    #[test]
    fn opening_more_reserves_than_capacity_lends_nothing() {
        let bank = MemoryBank::new(10);
        let a = bank.open(8);
        let _b = bank.open(8);
        let own = a.try_take(8).unwrap().expect("a reserve is always its own");
        assert!(a.try_take(1).unwrap().is_none(), "the bank has nothing to lend");
        drop(own);
    }

    #[test]
    fn one_growing_grant_at_a_time_takes_the_reserve() {
        let bank = MemoryBank::new(20);
        let account = bank.open(10);
        let lent = account.try_take(10).unwrap().expect("the bank's 10");
        let mut first = account.grant();
        assert!(first.try_grow(4).unwrap(), "the bank is dry, so it takes the turn");
        let mut second = account.grant();
        assert!(!second.try_grow(4).unwrap(), "the turn is taken");
        assert!(
            first.try_grow(6).unwrap(),
            "the turn's grant grows into the rest of the reserve"
        );
        drop(first);
        assert!(second.try_grow(4).unwrap(), "the turn was let go");
        drop(lent);
    }

    /// The grant growing past its reserve borrows past its share, though another account waits for the bank: that
    /// account waits for this grant's turn, so neither would move.
    #[test]
    fn the_grant_with_the_banks_turn_grows_past_its_share() {
        let bank = MemoryBank::new(100);
        let (a, b) = (bank.open(10), bank.open(10));
        let mut first = a.grant();
        assert!(first.try_grow(50).unwrap());
        let mut second = b.grant();
        assert!(second.try_grow(10).unwrap(), "of its own reserve");
        assert!(!second.try_grow(1).unwrap(), "the bank's turn is the first grant's");
        assert!(
            first.try_grow(20).unwrap(),
            "to 60 of the 80 the bank lends, past its share of 40"
        );
        drop(first);
        assert!(second.try_grow(1).unwrap(), "the turn was let go");
    }

    /// A grant that grows takes its reserve first: one waiting for the bank's turn then holds nothing of the bank, and
    /// the grant with the turn can grow as far as its account may hold.
    #[test]
    fn a_growing_grant_takes_its_reserve_before_it_borrows() {
        let bank = MemoryBank::new(120);
        let (a, b) = (bank.open(10), bank.open(10));
        let mut first = a.grant();
        assert!(first.try_grow(60).unwrap());
        let mut second = b.grant();
        assert!(second.try_grow(10).unwrap());
        assert_eq!(bank.lent(), 50, "each took its reserve first");
        assert!(!second.try_grow(1).unwrap(), "the bank's turn is the first grant's");
        assert!(
            first.try_grow(50).unwrap(),
            "it grows to its reserve and all the bank lends"
        );
        assert_eq!(first.bytes(), a.largest());
    }

    #[test]
    fn a_grant_taken_whole_holds_no_turn() {
        let bank = MemoryBank::new(10);
        let account = bank.open(10);
        let whole = account.try_take(4).unwrap().expect("of the reserve");
        let mut growing = account.grant();
        assert!(
            growing.try_grow(6).unwrap(),
            "the rest of the reserve is free for the next grant"
        );
        drop(whole);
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
        assert!(object.try_grow(30).unwrap(), "20 lent, 10 of the reserve");
        let payload = object.split(12);
        assert_eq!((payload.bytes(), object.bytes()), (12, 18));
        drop(payload);
        assert_eq!(
            bank.lent(),
            18,
            "the split-off grant took the reserve's 10 first, and 2 lent"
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

    #[test]
    fn one_grant_at_a_time_grows_past_its_reserve() {
        let bank = MemoryBank::new(100);
        let a = bank.open(10);
        let b = bank.open(10);
        let mut large = a.grant();
        assert!(large.try_grow(30).unwrap());
        let mut other = b.grant();
        assert!(other.try_grow(10).unwrap(), "up to its reserve needs no turn");
        assert!(!other.try_grow(1).unwrap(), "past it waits for the bank's turn");
        large.done_growing();
        assert!(other.try_grow(1).unwrap());
    }

    #[test]
    fn a_contended_bank_holds_each_account_to_an_equal_share() {
        let bank = MemoryBank::new(80);
        let a = bank.open(0);
        let b = bank.open(0);
        let held = a.try_take(70).unwrap().expect("nobody else wants room");
        assert!(b.try_take(20).unwrap().is_none(), "only 10 are left");
        assert_eq!(a.most(), 40, "b is waiting, so a's share is half");
        assert!(a.try_take(1).unwrap().is_none(), "a is above its share");
        drop(held);
        assert!(b.try_take(20).unwrap().is_some());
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

    #[test]
    fn closing_an_account_returns_its_reserve_to_the_bank() {
        let bank = MemoryBank::new(100);
        let a = bank.open(60);
        let b = bank.open(0);
        assert!(b.try_take(41).is_err(), "60 are a's");
        drop(a);
        assert!(b.try_take(100).unwrap().is_some());
    }
}
