//! Minting, listing, withdrawing and spending enrollment codes.
//!
//! An enrollment code is the one value an operator pastes to bring a worker in. Minting one reads the authority this
//! leader is serving under, so a worker taking it knows what to accept before it has anything else to go on.
//!
//! The leader's address is not minted with it. This process cannot know what address reaches it from somewhere else --
//! a bind of `127.0.0.1` and a proxy both make that a guess -- so the page that shows an enrollment code fills it in
//! from the address the operator reached the leader at, and lets them correct it.

use crate::enrollment_code::Authority;
use crate::leader::envelope::Refusal;
use crate::leader::{AppState, tls};
use crate::sync::Mutex;

/// What a permanent enrollment code brings in and how long it lasts, where the operator says nothing: the one machine
/// they are walking to, and a day to get there. There is no ceiling; how far an enrollment code reaches is the
/// operator's call.
pub(crate) const DEFAULT_USES: i64 = 1;
pub(crate) const DEFAULT_LIFETIME_HOURS: i64 = 24;

/// Whether this leader presents a certificate of its own, which is the only case where the root an enrollment code pins
/// is this leader's to have an opinion about.
///
/// Two questions. Whether this process is serving TLS, because a leader moved behind a proxy keeps the authority
/// it once made and pinning workers to a certificate it no longer presents would strand every one of them --
/// answered outright, with nothing on disk to fail reading. And whether there is an authority at all, because a
/// leader serving no TLS of its own has none to name -- asked with [`tls::has_own_material`] rather than a plain
/// existence check, since an upload's own two renames leave a set of this leader's under a third name for the
/// length of one, and a check that missed it would read a leader mid-upload the same as one that never had a
/// certificate. `Err` where that could not be told, which is not the same fact as either yes or no.
fn serving_its_own(dir: &std::path::Path) -> Result<bool, String> {
    if !crate::startup_config::leader_tls_enabled() {
        return Ok(false);
    }
    tls::has_own_material(dir)
}

/// What this leader is presenting, as everything that decides whether an enrollment code still brings a worker in.
///
/// One value, read once, because every surface that speaks about an enrollment code has to say the same thing about it:
/// the page an operator acts on, the warning that alerts them, and the enrollment that refuses. Answered apart, those
/// drifted -- each reading its own subset of whether a rotation is open, whether this leader presents a certificate of
/// its own, and whose certificate it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Presenting {
    /// A certificate of this leader's own, signed under `signing`, and under `coming` once any open rotation
    /// finishes. The same root whenever none is open.
    Own { signing: String, coming: String },
    /// A certificate an operator supplied, signed under `signing`. An enrollment code naming some other root brings
    /// nobody in here either.
    Theirs { signing: String },
    /// No certificate of this leader's own: it serves plain HTTP, or sits behind a proxy holding somebody else's.
    /// An enrollment code that pins a root pins one no handshake here presents.
    NothingOfItsOwn,
    /// The files could not be read, so nothing about any enrollment code is decided on.
    Unreadable,
}

/// What an enrollment code is worth against what this leader presents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Standing {
    /// Brings a worker in, now and after any open rotation.
    Good,
    /// Brings a worker in until the cutover, which retires the root it names.
    UntilCutover,
    /// Names a root this leader has left. Brings nobody in.
    Stale,
}

impl Presenting {
    pub fn read(dir: &std::path::Path) -> Presenting {
        match serving_its_own(dir) {
            Ok(false) => return Presenting::NothingOfItsOwn,
            Err(_) => return Presenting::Unreadable,
            Ok(true) => {}
        }
        let Ok((materials, rotation)) = tls::current_and_rotation(dir) else {
            return Presenting::Unreadable;
        };
        let Ok(root) = tls::signing_root(&materials.ca_pem, &materials.served) else {
            return Presenting::Unreadable;
        };
        if materials.supplied {
            return Presenting::Theirs {
                signing: root.fingerprint,
            };
        }
        // A rotation publishes the incoming root beside the one being served and moves nothing else, so this is
        // the only place the two roots differ. Read under the same lock as the certificate: a cutover between the
        // two would remove the rotation record and pair the root it just retired with an answer that says nothing
        // is being replaced.
        let coming = match rotation {
            Some(rotation) => rotation.incoming,
            None => root.fingerprint.clone(),
        };
        Presenting::Own {
            signing: root.fingerprint,
            coming,
        }
    }

    /// What `fingerprint`, as this leader wrote it down when it minted the enrollment code, is worth now.
    pub(crate) fn standing_of(&self, fingerprint: &str) -> Standing {
        let Some(may) = self.may_have_named() else {
            // Not the enrollment code's fault, and not something to send an operator to replace an enrollment code
            // over.
            return Standing::Good;
        };
        if !may.contains(&fingerprint) {
            return Standing::Stale;
        }
        match self {
            Presenting::Own { signing, coming } if signing != coming && fingerprint == signing => {
                Standing::UntilCutover
            }
            _ => Standing::Good,
        }
    }

    /// The roots an enrollment code may have been minted against and still bring a worker in.
    ///
    /// One list, which [`Presenting::standing_of`] reads rather than deciding again: the page, the warning and the
    /// spend all turn on this, and the spend is in SQL's company where `standing_of` cannot be called. Two answers
    /// to one question is how the page came to call an enrollment code good that the spend refused.
    ///
    /// Ordered, and the first is the one an enrollment code minted now names -- see [`Presenting::mints_against`].
    ///
    /// `None` where this leader cannot say. That is a refusal for the caller to make, not permission: an enrollment
    /// code let in against no check at all is the whole hole this closes, and a worker at a first boot racing a leader
    /// still coming up asks again in a moment and gets a real answer.
    pub(crate) fn may_have_named(&self) -> Option<Vec<&str>> {
        match self {
            // The root being moved to as well: ordinary minting is refused while a rotation is open, so nothing names
            // it -- except the enrollment code this leader mints for the worker inside its own process, which has to
            // survive whichever way that rotation ends.
            //
            // And naming no root, for the same worker. It is handed the authority out of band and never reads the
            // field, so there is no root it could name that a cutover or an abandonment could not turn against it:
            // whichever of the two this leader keeps, the other is the one the enrollment code would have been minted
            // for. The cost is that an enrollment code minted long ago on a leader with no certificate of its own reads
            // as usable here, on a leader whose certificate it cannot reach. Telling the two apart needs the enrollment
            // code to say which it is, which is a column it does not have.
            Presenting::Own { signing, coming } => Some(vec![signing, coming, ""]),
            // Whether the platform's roots reach an operator's certificate is theirs to know. An enrollment code naming
            // no root reaches this leader where they do, and fails the handshake before it gets here where they do not
            // -- so refusing it here would only turn a working enrollment into a refusal.
            Presenting::Theirs { signing } => Some(vec![signing, ""]),
            // Nothing of this leader's own is presented, so naming no root is the only thing that reaches it.
            Presenting::NothingOfItsOwn => Some(vec![""]),
            Presenting::Unreadable => None,
        }
    }

    /// The root to mint the worker inside this process an enrollment code against.
    ///
    /// Nothing, where this leader has a certificate of its own. That worker is handed the authority out of band and
    /// never reads the field, and naming either root of an open rotation would put the enrollment code at the mercy of
    /// how that rotation ends -- a cutover invalidates one, an abandonment the other, and a refused enrollment stops
    /// this process rather than just that thread.
    ///
    /// The operator's own certificate has no such pair, so an enrollment code minted under one names it.
    ///
    /// Always something [`Presenting::may_have_named`] accepts, which is what
    /// `what_this_leader_mints_against_is_something_it_accepts` holds it to.
    pub fn mints_against(&self) -> &str {
        match self {
            Presenting::Theirs { signing } => signing,
            Presenting::Own { .. } | Presenting::NothingOfItsOwn | Presenting::Unreadable => "",
        }
    }

    /// Whether a rotation is open, which is the only time an enrollment code can be [`Standing::UntilCutover`].
    pub(crate) fn rotating(&self) -> bool {
        matches!(self, Presenting::Own { signing, coming } if signing != coming)
    }
}

/// The authority a worker taking this enrollment code will pin to, and when it expires.
///
/// A leader with no authority of its own is one serving plain HTTP, or one behind a proxy holding a publicly
/// issued certificate. Both are verified by the platform's own roots, and a fingerprint would pin a worker to a
/// certificate the leader never presents.
pub(crate) fn authority_of(state: &AppState) -> Result<(Authority, Option<i64>), Refusal> {
    let dir = tls::dir_of(&state.data_dir);
    if !serving_its_own(&dir).map_err(Refusal::internal)? {
        return Ok((Authority::System, None));
    }
    // An enrollment code pins its worker to this root for good, so none is minted while workers cannot verify what this
    // leader presents.
    let materials = tls::current_if_agreed(&dir)?;
    // The root that signs what this leader serves, of however many the file holds. An enrollment code names one
    // fingerprint and a worker keeps the certificate matching it; during a rollover, naming the wrong one of two would
    // pin a worker to a root that vouches for nothing this leader presents.
    let root = tls::signing_root(&materials.ca_pem, &materials.served).map_err(Refusal::internal)?;
    Ok((Authority::Pinned(root.fingerprint), Some(root.not_after_millis)))
}

/// Which authority an enrollment code names, and so how long it goes on bringing a worker in.
///
/// Three states rather than a yes and a no: during a rotation an enrollment code naming the outgoing root still works,
/// and an operator told only that it does not match what is coming would withdraw the one thing they still have a
/// window to spend.
#[derive(Debug, serde::Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum NamesAuthority {
    /// The one this leader serves under, and will still serve under when any open rotation finishes.
    Served,
    /// The one it is rotating away from. This enrollment code brings a worker in until the cutover.
    UntilCutover,
    /// One it has already stopped serving under. This enrollment code brings nobody in.
    Replaced,
}

pub(crate) static ENROLLMENT_RETRIED: Mutex<crate::logs::Relog> = Mutex::new(crate::logs::Relog::new());

#[cfg(test)]
mod tests {
    use super::{Presenting, Standing};

    const SIGNING: &str = "the root signed under";
    const COMING: &str = "the root being moved to";
    const LEFT: &str = "a root left behind";

    /// One answer, for every surface that speaks about an enrollment code. Three states because three exist: an
    /// enrollment code naming the root being left works until the cutover, which is neither of the other two.
    #[test]
    fn an_enrollment_code_is_worth_one_of_three_things_against_what_this_leader_presents() {
        let rotating = Presenting::Own {
            signing: SIGNING.to_string(),
            coming: COMING.to_string(),
        };
        assert_eq!(rotating.standing_of(COMING), Standing::Good);
        assert_eq!(rotating.standing_of(SIGNING), Standing::UntilCutover);
        assert_eq!(rotating.standing_of(LEFT), Standing::Stale);

        let settled = Presenting::Own {
            signing: SIGNING.to_string(),
            coming: SIGNING.to_string(),
        };
        assert_eq!(settled.standing_of(SIGNING), Standing::Good);
        assert_eq!(
            settled.standing_of(LEFT),
            Standing::Stale,
            "nothing is being replaced, so nothing has a window"
        );
        assert!(!settled.rotating());
        assert!(rotating.rotating(), "the two roots differ and nothing else says so");
    }

    /// What this leader mints an enrollment code against is something it will accept, in every state it can answer for.
    /// An enrollment code it refuses the moment it is spent is one whose refusal stops the process the worker runs in.
    #[test]
    fn what_this_leader_mints_against_is_something_it_accepts() {
        for presenting in [
            Presenting::Own {
                signing: SIGNING.to_string(),
                coming: COMING.to_string(),
            },
            Presenting::Own {
                signing: SIGNING.to_string(),
                coming: SIGNING.to_string(),
            },
            Presenting::Theirs {
                signing: SIGNING.to_string(),
            },
            Presenting::NothingOfItsOwn,
        ] {
            let mints_against = presenting.mints_against();
            assert!(
                presenting
                    .may_have_named()
                    .is_some_and(|may| may.contains(&mints_against)),
                "{presenting:?} mints against {mints_against:?} and would refuse it"
            );
            assert_eq!(presenting.standing_of(mints_against), Standing::Good, "{presenting:?}");
        }
    }

    /// The worker inside this process is minted an enrollment code naming no root, and a rotation can end either way
    /// while that enrollment code is unspent. Whichever way it ends, the enrollment code has to survive: the refusal is
    /// terminal, and the thread that takes it stops this leader rather than just itself.
    #[test]
    fn the_enrollment_code_for_the_worker_in_this_process_survives_either_end_of_a_rotation() {
        let rotating = Presenting::Own {
            signing: SIGNING.to_string(),
            coming: COMING.to_string(),
        };
        let minted = rotating.mints_against().to_string();

        for ended in [
            // Cut over: the root being moved to is the one signed under now.
            Presenting::Own {
                signing: COMING.to_string(),
                coming: COMING.to_string(),
            },
            // Abandoned: the root being moved from is kept.
            Presenting::Own {
                signing: SIGNING.to_string(),
                coming: SIGNING.to_string(),
            },
        ] {
            assert_eq!(ended.standing_of(&minted), Standing::Good, "{ended:?}");
        }
    }

    /// The three states in which the root to measure against is not this leader's own. What an enrollment code is worth
    /// differs between them.
    #[test]
    fn what_is_not_this_leaders_to_judge_is_told_apart_from_what_is() {
        // Behind a proxy, or on plain HTTP. Any root an enrollment code pins is one no handshake here presents.
        let none = Presenting::NothingOfItsOwn;
        assert_eq!(none.standing_of(SIGNING), Standing::Stale);
        assert_eq!(none.may_have_named(), Some(vec![""]));

        // An operator's certificate. An enrollment code naming another root brings nobody in here either.
        let theirs = Presenting::Theirs {
            signing: SIGNING.to_string(),
        };
        assert_eq!(theirs.standing_of(SIGNING), Standing::Good);
        assert_eq!(theirs.standing_of(LEFT), Standing::Stale);
        assert_eq!(
            theirs.may_have_named(),
            Some(vec![SIGNING, ""]),
            "an enrollment code naming no root reaches an operator's certificate wherever the platform's roots do, and \
             fails the handshake before it gets here where they do not"
        );

        // Nothing read. What an enrollment code is worth is undecided, so a page does not send an operator to replace
        // one over a fault that is not the enrollment code's -- but spending one is an act, and there is nothing to
        // hold it to.
        let unreadable = Presenting::Unreadable;
        assert_eq!(unreadable.standing_of(LEFT), Standing::Good);
        assert_eq!(
            unreadable.may_have_named(),
            None,
            "an enrollment would be let in against no check at all"
        );
    }
}
