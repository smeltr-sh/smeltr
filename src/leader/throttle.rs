//! Bounds the rate at which passwords and secret values may be guessed.
//!
//! Sign-in has two buckets, because the two attacks have different shapes: many passwords against one account, and one
//! password against many accounts. A per-username bucket stops the first; a per-address bucket stops the second,
//! which a per-username one never sees.
//!
//! A bucket is a fixed table of counters, and a key counts in two of them, chosen by a hash with a secret key. A
//! key is whatever the request carried, including usernames that do not exist, so the table must not grow with
//! what is sent, and must never be full: a full table either refuses keys it has no room for, locking their
//! owners out, or forgets keys to make room, handing their guesses back. A key is limited by the less spent of its
//! two counters. Other keys throttle it only by spending both, which an attacker cannot aim at without the hash's
//! key.
//!
//! A refused attempt still counts, so a key that keeps trying while refused does not get an attempt back sooner.

use crate::sync::Mutex;
use std::hash::{BuildHasher, RandomState};
use std::net::{IpAddr, Ipv6Addr};
use std::time::{Duration, Instant};

/// The window over which every bucket counts.
pub(crate) const WINDOW: Duration = Duration::from_secs(60);

/// Attempts per minute against one username. Enough for a person mistyping a password manager's paste; far too
/// few to work through anything.
const PER_USERNAME: u32 = 5;

/// Attempts per minute from one client: an IPv4 address, or an IPv6 /64. Higher, because an office behind one NAT
/// address is several people.
const PER_ADDRESS: u32 = 30;

/// Current-password checks per minute by one already-signed-in account: a password change names the password it
/// replaces.
///
/// Its own bucket rather than the sign-in one, because sharing it would let anyone holding a session spend that
/// account's sign-in allowance, locking the person out of signing in at all. Still bounded, because a browser
/// somebody walked away from could otherwise guess the password at the full rate the hash permits.
const PER_PASSWORD_CHECK: u32 = 10;

/// How many times one secret may be asked "is this the value" at once. Past that, one more attempt is allowed every
/// `WINDOW / PER_SECRET_VERIFY`.
pub(crate) const PER_SECRET_VERIFY: u32 = 5;

/// Counters in each bucket, a power of two so a hash's bits pick one. Each costs eight bytes. A flood lands on any
/// one key's two counters by chance only, so this sets how many attempts a minute a flood needs before it
/// throttles a key it did not name.
const SLOTS: usize = 1 << 18;

/// A limit per window for each key, kept in a fixed number of counters that keys share.
///
/// A counter holds the moment its attempts are paid off, each attempt costing the window over the limit. A key
/// may try while the earlier of its two counters is no further than a window, less one attempt's cost, from
/// now: its limit at once, then one more each time an attempt's cost has passed.
struct Bucket {
    /// What one attempt costs: the window over the limit.
    cost: Duration,
    /// Keyed at random when the bucket is made, so which keys share counters cannot be worked out from outside.
    hasher: RandomState,
    epoch: Instant,
    /// Each counter: the moment its attempts are paid off, in milliseconds since `epoch`.
    paid_off_ms: Mutex<Box<[u64]>>,
}

impl Bucket {
    fn new(limit: u32, epoch: Instant) -> Bucket {
        Bucket {
            cost: WINDOW / limit,
            hasher: RandomState::new(),
            epoch,
            paid_off_ms: Mutex::new(vec![0; SLOTS].into_boxed_slice()),
        }
    }

    /// The two counters `key` counts in, and `now` in milliseconds since `epoch`.
    fn at(&self, key: &str, now: Instant) -> ([usize; 2], u64) {
        let hash = self.hasher.hash_one(key);
        // Each mask keeps 18 bits, which fit any usize.
        let mask = (SLOTS - 1) as u64;
        let slots = [(hash & mask) as usize, ((hash >> 32) & mask) as usize];
        (slots, ms(now.saturating_duration_since(self.epoch)))
    }

    /// The latest a key's counter may be paid off at `now` and still let it try.
    fn latest(&self, now: u64) -> u64 {
        now + ms(WINDOW - self.cost)
    }

    /// Whether `key` may try again, counting the attempt either way.
    fn allow(&self, key: &str, now: Instant) -> bool {
        let (slots, now) = self.at(key, now);
        let mut paid_off = self.paid_off_ms.lock();
        let key_paid_off = paid_off[slots[0]].min(paid_off[slots[1]]);
        let allowed = key_paid_off <= self.latest(now);
        // Capped at a window out: a key whose two counters are both further out than a window less one cost is
        // refused already, and counting on would only keep it refusing after the attempts stop.
        let after = (key_paid_off.max(now) + ms(self.cost)).min(now + ms(WINDOW));
        // Each counter is raised only as far as this key's own count, so one that other keys spent further is not
        // pushed further still.
        for s in slots {
            paid_off[s] = paid_off[s].max(after);
        }
        allowed
    }

    /// How long until `key` may try again. Zero when it may try now.
    fn retry_after(&self, key: &str, now: Instant) -> Duration {
        let (slots, now) = self.at(key, now);
        let paid_off = self.paid_off_ms.lock();
        let soonest = slots.iter().map(|&s| paid_off[s]).min().unwrap_or(0);
        Duration::from_millis(soonest.saturating_sub(self.latest(now)))
    }
}

/// `d` in whole milliseconds. A u64 of them outlasts any process.
fn ms(d: Duration) -> u64 {
    d.as_millis() as u64
}

/// The key `ip` is counted under: an IPv6 address by its /64, because a subscriber is usually given at least a
/// /64 and would otherwise have a fresh allowance at each of its addresses.
///
/// An IPv4 client on a dual-stack socket arrives as an IPv4-mapped IPv6 address. It is counted by its IPv4
/// address, because every mapped address has the same /64.
pub(crate) fn client(ip: IpAddr) -> String {
    match ip.to_canonical() {
        IpAddr::V6(v6) => Ipv6Addr::from_bits(v6.to_bits() & (u128::MAX << 64)).to_string(),
        v4 => v4.to_string(),
    }
}

/// Every bucket password verification is bounded by.
pub struct LoginThrottle {
    username: Bucket,
    address: Bucket,
    /// Keyed by account id: a password change checking the current password, which is verification but not a
    /// sign-in.
    password_check: Bucket,
}

impl Default for LoginThrottle {
    fn default() -> LoginThrottle {
        let epoch = Instant::now();
        LoginThrottle {
            username: Bucket::new(PER_USERNAME, epoch),
            address: Bucket::new(PER_ADDRESS, epoch),
            password_check: Bucket::new(PER_PASSWORD_CHECK, epoch),
        }
    }
}

impl LoginThrottle {
    /// Whether this attempt may proceed to a password verification.
    ///
    /// The address is counted first, and an attempt it refuses is not counted against the username: one address
    /// then adds at most its own limit a minute to the username counters. An attempt the username refuses still
    /// counts against the address, so spreading guesses across usernames does not buy an unlimited number of
    /// them from one address.
    ///
    /// `address` is `None` when the socket's peer is not the client: behind a proxy terminating TLS, every
    /// browser shares the proxy's address, so an address bucket there is one bucket for everyone, which a
    /// stranger fills with thirty bad guesses a minute to lock every operator out of signing in. Without it,
    /// each account is still bounded by its own name.
    pub fn allow(&self, username: &str, address: Option<IpAddr>, now: Instant) -> Result<(), Duration> {
        let address = address.map(client);
        let address = address.as_deref();
        let by_address = address.is_none_or(|address| self.address.allow(address, now));
        if by_address && self.username.allow(username, now) {
            return Ok(());
        }
        let wait = self
            .username
            .retry_after(username, now)
            .max(address.map_or(Duration::ZERO, |address| self.address.retry_after(address, now)));
        // Never zero: a caller told to retry immediately would.
        Err(wait.max(Duration::from_secs(1)))
    }

    /// Whether `user_id` may have their current password checked again.
    ///
    /// Touches neither of the sign-in buckets, so a password change cannot use up somebody's ability to sign in.
    pub fn allow_password_check(&self, user_id: &str, now: Instant) -> Result<(), Duration> {
        if self.password_check.allow(user_id, now) {
            return Ok(());
        }
        Err(self
            .password_check
            .retry_after(user_id, now)
            .max(Duration::from_secs(1)))
    }
}

/// Bounds how often each secret may be asked about.
///
/// Verify is an oracle: it answers a question about a value. Bounding the rate is what keeps it from being a way to
/// guess a value one try at a time. Per secret rather than per caller, so more accounts do not buy more guesses.
pub struct VerifyLimiter(Bucket);

impl Default for VerifyLimiter {
    fn default() -> VerifyLimiter {
        VerifyLimiter(Bucket::new(PER_SECRET_VERIFY, Instant::now()))
    }
}

impl VerifyLimiter {
    /// Returns whether secret `name` may be asked about now. The attempt counts whether or not it is allowed.
    pub(crate) fn allow(&self, name: &str, now: Instant) -> bool {
        self.0.allow(name, now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Distinct keys inside one window: 5,000 a second.
    const FLOOD: usize = 300_000;

    const MOMENT: Duration = Duration::from_millis(1);

    fn ip(text: &str) -> IpAddr {
        text.parse().unwrap()
    }

    fn flood(b: &Bucket, now: Instant) {
        for i in 0..FLOOD {
            b.allow(&format!("invented-{i}"), now);
        }
    }

    #[test]
    fn a_key_gets_its_limit_and_then_is_refused() {
        let now = Instant::now();
        let b = Bucket::new(3, now);
        for i in 0..3 {
            assert!(b.allow("alice", now), "attempt {i}");
        }
        assert!(!b.allow("alice", now));
    }

    /// A refused attempt still counts: without that, a key refused mid-window would be free again a window after
    /// its first attempt.
    #[test]
    fn a_refused_attempt_still_counts() {
        let now = Instant::now();
        let b = Bucket::new(1, now);
        assert!(b.allow("alice", now));
        assert!(!b.allow("alice", now + WINDOW / 2));
        // Without the refusal, a window after the first attempt would be free.
        assert!(!b.allow("alice", now + WINDOW + MOMENT));
    }

    /// A spent key gets one attempt back each time one attempt's cost has passed, not its whole limit at once.
    #[test]
    fn a_spent_key_gets_one_attempt_back_at_a_time() {
        let now = Instant::now();
        let b = Bucket::new(5, now);
        for _ in 0..5 {
            assert!(b.allow("alice", now));
        }
        let cost = WINDOW / 5;
        assert!(b.allow("alice", now + cost), "one attempt's cost has passed");
        assert!(!b.allow("alice", now + cost + MOMENT), "and only one");
    }

    #[test]
    fn a_window_with_no_attempts_forgets_everything_before_it() {
        let now = Instant::now();
        let b = Bucket::new(1, now);
        assert!(b.allow("alice", now));
        assert!(b.allow("alice", now + WINDOW));
    }

    #[test]
    fn one_key_does_not_throttle_another() {
        let now = Instant::now();
        let b = Bucket::new(1, now);
        assert!(b.allow("alice", now));
        assert!(b.allow("bob", now));
    }

    /// A flood of invented keys never fills the table, so it locks no other key out.
    #[test]
    fn a_flood_of_new_keys_does_not_throttle_a_key_it_did_not_name() {
        let now = Instant::now();
        let b = Bucket::new(PER_USERNAME, now);
        flood(&b, now);
        for i in 0..1000 {
            assert!(
                b.allow(&format!("person-{i}"), now),
                "person-{i} was throttled by the flood"
            );
        }
    }

    /// Nor does a flood give a throttled key its attempts back, which forgetting keys to make room would.
    #[test]
    fn a_flood_of_new_keys_does_not_free_a_throttled_key() {
        let now = Instant::now();
        let b = Bucket::new(PER_USERNAME, now);
        for _ in 0..PER_USERNAME {
            assert!(b.allow("admin", now));
        }
        flood(&b, now);
        assert!(!b.allow("admin", now), "the flood reset admin's attempts");
    }

    /// A key hammered far past its limit waits one attempt's cost after the hammering stops, as one just at it
    /// would.
    #[test]
    fn hammering_a_key_does_not_hold_it_longer() {
        let now = Instant::now();
        let b = Bucket::new(2, now);
        for _ in 0..1000 {
            b.allow("alice", now);
        }
        assert_eq!(b.retry_after("alice", now), WINDOW / 2);
        assert!(b.allow("alice", now + WINDOW / 2));
    }

    #[test]
    fn a_refused_key_is_free_once_told_wait_has_passed() {
        let now = Instant::now();
        let b = Bucket::new(2, now);
        b.allow("alice", now);
        b.allow("alice", now + WINDOW / 4);
        let wait = b.retry_after("alice", now + WINDOW / 4);
        assert!(wait > Duration::ZERO, "a spent key was told to wait for nothing");
        let free = now + WINDOW / 4 + wait;
        assert!(
            b.retry_after("alice", free - MOMENT) > Duration::ZERO,
            "{wait:?} was early"
        );
        assert!(b.allow("alice", free), "still refused after {wait:?}");
    }

    #[test]
    fn a_key_under_its_limit_waits_for_nothing() {
        let now = Instant::now();
        let b = Bucket::new(2, now);
        b.allow("alice", now);
        assert_eq!(b.retry_after("alice", now), Duration::ZERO);
    }

    #[test]
    fn a_throttled_caller_is_told_how_long_to_wait() {
        let t = LoginThrottle::default();
        let now = Instant::now();
        for _ in 0..PER_USERNAME {
            t.allow("alice", Some(ip("10.0.0.1")), now).unwrap();
        }
        let wait = t.allow("alice", Some(ip("10.0.0.1")), now).unwrap_err();
        assert!(wait > Duration::ZERO && wait <= WINDOW / PER_USERNAME, "{wait:?}");
    }

    /// Guessing one password against many accounts never trips the per-username bucket, which is the whole reason
    /// the per-address one exists.
    #[test]
    fn spreading_guesses_across_usernames_still_runs_into_the_address_limit() {
        let t = LoginThrottle::default();
        let now = Instant::now();
        for i in 0..PER_ADDRESS {
            t.allow(&format!("user-{i}"), Some(ip("10.0.0.1")), now)
                .unwrap_or_else(|_| panic!("attempt {i} should be allowed"));
        }
        assert!(t.allow("user-fresh", Some(ip("10.0.0.1")), now).is_err());
    }

    /// An attempt its address refused never reached the username bucket, so it spends nobody's allowance there.
    #[test]
    fn an_attempt_the_address_refuses_does_not_count_against_the_username() {
        let t = LoginThrottle::default();
        let now = Instant::now();
        for i in 0..PER_ADDRESS {
            let _ = t.allow(&format!("user-{i}"), Some(ip("10.0.0.1")), now);
        }
        for _ in 0..PER_USERNAME * 2 {
            assert!(t.allow("alice", Some(ip("10.0.0.1")), now).is_err());
        }
        for i in 0..PER_USERNAME {
            assert!(t.allow("alice", Some(ip("10.0.0.2")), now).is_ok(), "attempt {i}");
        }
    }

    /// One client inventing a username per request, from one address or from behind a proxy, and then the
    /// administrator signing in from elsewhere.
    #[test]
    fn a_flood_of_invented_usernames_does_not_lock_out_admin() {
        for address in [Some(ip("10.0.0.1")), None] {
            let t = LoginThrottle::default();
            let now = Instant::now();
            for i in 0..FLOOD {
                let _ = t.allow(&format!("invented-{i}"), address, now);
            }
            let admin_from = address.map(|_| ip("10.0.0.2"));
            assert!(
                t.allow("admin", admin_from, now).is_ok(),
                "admin locked out, flood from {address:?}"
            );
        }
    }

    /// Sharing the sign-in bucket would let anyone holding a session spend that account's ability to sign in.
    #[test]
    fn checking_the_current_password_does_not_spend_the_sign_in_allowance() {
        let t = LoginThrottle::default();
        let now = Instant::now();
        for i in 0..PER_PASSWORD_CHECK {
            t.allow_password_check("u_1", now)
                .unwrap_or_else(|_| panic!("check {i} should be allowed"));
        }
        assert!(
            t.allow("admin", Some(ip("10.0.0.1")), now).is_ok(),
            "signing in was throttled"
        );
    }

    /// Bounded all the same: a session somebody walked away from does not buy unlimited guesses at the password.
    #[test]
    fn current_password_checks_are_bounded() {
        let t = LoginThrottle::default();
        let now = Instant::now();
        for _ in 0..PER_PASSWORD_CHECK {
            t.allow_password_check("u_1", now).unwrap();
        }
        assert!(t.allow_password_check("u_1", now).is_err());
        assert!(
            t.allow_password_check("u_2", now).is_ok(),
            "another account was caught in it"
        );
    }

    /// And one address filling its bucket does not lock everybody else out.
    #[test]
    fn one_address_running_out_does_not_throttle_another() {
        let t = LoginThrottle::default();
        let now = Instant::now();
        for i in 0..PER_ADDRESS {
            let _ = t.allow(&format!("user-{i}"), Some(ip("10.0.0.1")), now);
        }
        assert!(t.allow("alice", Some(ip("10.0.0.2")), now).is_ok());
    }

    /// Behind a proxy every attempt shares the proxy's address, so the address bucket is not counted there:
    /// one bad guess per name goes on past thirty, and the sixth against one name is still refused.
    #[test]
    fn without_an_address_only_the_username_bucket_counts() {
        let t = LoginThrottle::default();
        let now = Instant::now();
        for i in 0..PER_ADDRESS + 1 {
            assert!(t.allow(&format!("user-{i}"), None, now).is_ok(), "attempt {i}");
        }
        for _ in 0..PER_USERNAME {
            t.allow("alice", None, now).unwrap();
        }
        assert!(t.allow("alice", None, now).is_err());
    }

    /// One IPv6 subscriber holds a /64, so another address in it buys no fresh allowance, while the next /64 has
    /// its own.
    #[test]
    fn an_ipv6_client_is_counted_by_its_64() {
        let t = LoginThrottle::default();
        let now = Instant::now();
        for i in 0..PER_ADDRESS {
            t.allow(&format!("user-{i}"), Some(ip(&format!("2001:db8:0:1::{i:x}"))), now)
                .unwrap_or_else(|_| panic!("attempt {i} should be allowed"));
        }
        assert!(t.allow("user-fresh", Some(ip("2001:db8:0:1:ffff::1")), now).is_err());
        assert!(
            t.allow("user-fresh", Some(ip("2001:db8:0:2::1")), now).is_ok(),
            "the next /64 was counted with it"
        );
    }

    /// An IPv4 client on a dual-stack socket is counted by its IPv4 address, mapped or not: it shares an allowance
    /// with its plain form, and not with other mapped clients.
    #[test]
    fn an_ipv4_mapped_client_is_counted_by_its_ipv4_address() {
        let t = LoginThrottle::default();
        let now = Instant::now();
        for i in 0..PER_ADDRESS {
            let _ = t.allow(&format!("user-{i}"), Some(ip("::ffff:10.0.0.1")), now);
        }
        assert!(
            t.allow("user-fresh", Some(ip("10.0.0.1")), now).is_err(),
            "the mapped and plain forms of 10.0.0.1 were counted apart"
        );
        assert!(
            t.allow("user-fresh", Some(ip("::ffff:10.0.0.2")), now).is_ok(),
            "10.0.0.2 was counted with 10.0.0.1"
        );
    }

    /// The oracle's bound. A refused attempt still counts, so asking again while refused keeps the secret refused, and
    /// stopping gives its attempts back.
    #[test]
    fn a_secret_can_only_be_asked_about_so_often() {
        let limiter = VerifyLimiter::default();
        let t0 = Instant::now();

        for i in 0..PER_SECRET_VERIFY {
            assert!(limiter.allow("es-auth", t0), "attempt {i} should be allowed");
        }
        assert!(!limiter.allow("es-auth", t0), "the bound holds");
        assert!(limiter.allow("kafka-west-sasl", t0), "another secret has its own bound");
        for second in 1..=WINDOW.as_secs() {
            assert!(
                !limiter.allow("es-auth", t0 + Duration::from_secs(second)),
                "asked again at {second}s"
            );
        }

        // The last refusal was a window after the first attempt. One attempt's share of the window later, an attempt is
        // allowed again.
        let share = WINDOW / PER_SECRET_VERIFY;
        assert!(
            limiter.allow("es-auth", t0 + WINDOW + share),
            "not back after its share of the window"
        );

        let stopped = t0 + WINDOW * 3;
        for i in 0..PER_SECRET_VERIFY {
            assert!(
                limiter.allow("es-auth", stopped),
                "attempt {i} after stopping should be allowed"
            );
        }
    }
}
