//! Enrollment codes, and the credentials that workers get with them.

use rusqlite::{Connection, OptionalExtension};

use super::{Audited, Store};
use crate::leader::store::{
    EnrollmentCodeRecord, NewEnrollmentCode, SecurityEvent, Spend, StoreError, UsableEnrollmentCode,
    WorkerCredentialRecord, WorkerKind,
};

/// Marks an enrollment code withdrawn, once. `withdrawn_at IS NULL` in the predicate is what makes a second withdrawal
/// answer "already gone" rather than moving the date.
const WITHDRAW_CODE: &str = "UPDATE enrollment_codes SET withdrawn_at = ?2 WHERE id = ?1 AND withdrawn_at IS NULL";

/// What makes an enrollment code one that can still bring a worker in. Spliced into the two queries that ask it, so the
/// listing a warning is derived from and the withdrawal a cutover performs cannot come to mean different things.
/// Named rather than positional, because their other bindings differ.
const USABLE_CODE: &str = "withdrawn_at IS NULL AND (expires_at IS NULL OR expires_at > :now) \
                           AND (max_uses IS NULL OR uses < max_uses)";

/// The order both of those answer in: an operator reads the one they just minted first.
const NEWEST_FIRST: &str = "ORDER BY minted_at DESC, id";

fn insert_enrollment_code(conn: &Connection, code: &NewEnrollmentCode) -> Result<(), StoreError> {
    conn.execute(
        "INSERT INTO enrollment_codes
                (id, code_hash, fingerprint, group_id, minted_by, minted_at, expires_at, max_uses, kind)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        (
            &code.id,
            &code.code_hash,
            &code.fingerprint,
            &code.group_id,
            &code.minted_by,
            code.minted_at,
            code.expires_at,
            code.max_uses,
            code.kind.as_str(),
        ),
    )?;
    Ok(())
}

/// What spending an enrollment code reads of the one its secret names.
struct Presented {
    id: String,
    expires_at: Option<i64>,
    withdrawn_at: Option<i64>,
    fingerprint: String,
    kind: WorkerKind,
}

/// The worker kind in column `at`. The schema's own check admits nothing else.
fn kind_at(row: &rusqlite::Row<'_>, at: usize) -> rusqlite::Result<WorkerKind> {
    let kind: String = row.get(at)?;
    WorkerKind::parse(&kind).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            at,
            rusqlite::types::Type::Text,
            format!("{kind:?} is not a worker kind").into(),
        )
    })
}

/// The columns [`credential_row`] reads, in its order, for a query over `worker_credentials`. When a worker was
/// brought in is its enrollment code's to say.
const CREDENTIAL_COLUMNS: &str = "worker_id, token_hash, revoked, used, kind,
    (SELECT MIN(used_at) FROM enrollment_code_uses
      WHERE enrollment_code_uses.worker_id = worker_credentials.worker_id)";

/// A `worker_credentials` row selected as [`CREDENTIAL_COLUMNS`].
fn credential_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<WorkerCredentialRecord> {
    Ok(WorkerCredentialRecord {
        worker_id: row.get(0)?,
        token_hash: row.get(1)?,
        revoked: row.get::<_, i64>(2)? != 0,
        used: row.get::<_, i64>(3)? != 0,
        kind: kind_at(row, 4)?,
        enrolled_at: row.get(5)?,
    })
}

/// The workers an enrollment code brought in, oldest first.
fn used_by(conn: &Connection, code_id: &str) -> Result<Vec<String>, StoreError> {
    let mut statement =
        conn.prepare("SELECT worker_id FROM enrollment_code_uses WHERE code_id = ?1 ORDER BY used_at, worker_id")?;
    Ok(statement
        .query_map((code_id,), |row| row.get(0))?
        .collect::<Result<Vec<String>, _>>()?)
}

impl Store {
    /// `code_hash` is already hashed; the store never sees a raw secret.
    pub fn create_enrollment_code(&self, code: &NewEnrollmentCode) -> Result<(), StoreError> {
        let conn = self.conn();
        insert_enrollment_code(&conn, code)
    }

    /// An enrollment code, and the security event saying who minted it, logged once it commits. An enrollment code
    /// that exists with nobody recorded as having asked for it is the failure this rules out.
    pub(crate) fn create_enrollment_code_recorded(
        &self,
        code: &NewEnrollmentCode,
        event: &SecurityEvent,
    ) -> Result<(), StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        insert_enrollment_code(&tx, code)?;
        tx.note(event);
        tx.commit()?;
        Ok(())
    }

    /// Every enrollment code still usable, and every one that brought in a worker the leader still has, newest first.
    /// The second is provenance: which workers to revoke when an enrollment code leaks. Such a code leaves with the last
    /// of those workers, so the list is never longer than the workers and the usable enrollment codes together.
    pub(crate) fn list_enrollment_codes(&self, now_ms: i64) -> Result<Vec<EnrollmentCodeRecord>, StoreError> {
        let conn = self.conn();
        // A forgotten worker's use is deleted with it, and a removed one's row stays, marked (`remove_worker`).
        let mut statement = conn.prepare(&format!(
            "SELECT id, fingerprint, group_id, minted_by, minted_at, expires_at, max_uses, uses, withdrawn_at, kind
               FROM enrollment_codes
              WHERE ({USABLE_CODE})
                 OR id IN (SELECT code_id FROM enrollment_code_uses JOIN worker_credentials USING (worker_id)
                            WHERE removed_at IS NULL)
              {NEWEST_FIRST}"
        ))?;
        let rows: Vec<EnrollmentCodeRecord> = statement
            .query_map(rusqlite::named_params! { ":now": now_ms }, |row| {
                Ok(EnrollmentCodeRecord {
                    id: row.get(0)?,
                    fingerprint: row.get(1)?,
                    group_id: row.get(2)?,
                    minted_by: row.get(3)?,
                    minted_at: row.get(4)?,
                    expires_at: row.get(5)?,
                    max_uses: row.get(6)?,
                    uses: row.get(7)?,
                    withdrawn_at: row.get(8)?,
                    kind: kind_at(row, 9)?,
                    used_by: Vec::new(),
                })
            })?
            .collect::<Result<_, _>>()?;

        let mut used =
            conn.prepare("SELECT worker_id FROM enrollment_code_uses WHERE code_id = ?1 ORDER BY used_at, worker_id")?;
        rows.into_iter()
            .map(|code| {
                let used_by = used
                    .query_map((&code.id,), |row| row.get(0))?
                    .collect::<Result<Vec<String>, _>>()?;
                Ok(EnrollmentCodeRecord { used_by, ..code })
            })
            .collect()
    }

    /// The withdrawal [`Store::withdraw_enrollment_code_recorded`] makes, without the security event saying who made
    /// it.
    #[cfg(test)]
    pub(crate) fn withdraw_enrollment_code(&self, id: &str, now_ms: i64) -> Result<bool, StoreError> {
        let conn = self.conn();
        Ok(conn.execute(WITHDRAW_CODE, (id, now_ms))? > 0)
    }

    /// Withdraw the enrollment code `id` and log the security event saying who withdrew it once that commits; `false`
    /// if no enrollment code has that id. A spent enrollment code is withdrawn like any other: what it already brought
    /// in stays enrolled, and what it would have brought in no longer can. The row stays, marked withdrawn: which
    /// workers it brought in is what an operator acts on next, and deleting it leaves `enrollment_code_uses` rows
    /// belonging to nothing.
    pub(crate) fn withdraw_enrollment_code_recorded(
        &self,
        id: &str,
        event: &SecurityEvent,
    ) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        let withdrawn = tx.execute(WITHDRAW_CODE, (id, event.at))? > 0;
        if withdrawn {
            tx.note(event);
        }
        tx.commit()?;
        Ok(withdrawn)
    }

    /// Every enrollment code that can still bring a worker in, newest first.
    pub(crate) fn list_usable_enrollment_codes(&self, now_ms: i64) -> Result<Vec<UsableEnrollmentCode>, StoreError> {
        let conn = self.conn();
        let mut usable = conn.prepare(&format!(
            "SELECT id, group_id, fingerprint FROM enrollment_codes WHERE {USABLE_CODE} {NEWEST_FIRST}"
        ))?;
        usable
            .query_map(rusqlite::named_params! { ":now": now_ms }, |row| {
                Ok(UsableEnrollmentCode {
                    id: row.get(0)?,
                    group_id: row.get(1)?,
                    fingerprint: row.get(2)?,
                })
            })?
            .collect::<Result<_, _>>()
            .map_err(Into::into)
    }

    /// Removes the credential this `token_hash` was issued for, where it is still the one `worker_id` holds.
    ///
    /// Removed rather than revoked: the token never reached the worker, so there is no identity to keep a record of,
    /// and a revoked row would occupy the worker id for good -- [`Store::spend_enrollment_code`] refuses one that has
    /// ever enrolled. The hash is in the predicate so this can only take back the row it was called about.
    pub(crate) fn remove_worker_credential(&self, worker_id: &str, token_hash: &str) -> Result<bool, StoreError> {
        let conn = self.conn();
        Ok(conn.execute(
            "DELETE FROM worker_credentials WHERE worker_id = ?1 AND token_hash = ?2",
            (worker_id, token_hash),
        )? > 0)
    }

    /// Gives a spend of `code_id` back, as one transaction: the credential `token_hash` bought, the row in
    /// `enrollment_code_uses` recording who took it, and the use itself.
    ///
    /// For a spend this leader cannot vouch for right now rather than one it will never vouch for -- the worker is told
    /// to retry the very same enrollment code, and a use left spent while nothing was issued for it would make that
    /// retry fail on an enrollment code with none left, or collide with the row this spend already wrote on one that
    /// has.
    pub(crate) fn unspend_enrollment_code(
        &self,
        code_id: &str,
        worker_id: &str,
        token_hash: &str,
    ) -> Result<(), StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM worker_credentials WHERE worker_id = ?1 AND token_hash = ?2",
            (worker_id, token_hash),
        )?;
        tx.execute(
            "DELETE FROM enrollment_code_uses WHERE code_id = ?1 AND worker_id = ?2",
            (code_id, worker_id),
        )?;
        tx.execute(
            "UPDATE enrollment_codes SET uses = uses - 1 WHERE id = ?1 AND uses > 0",
            (code_id,),
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Withdraws every enrollment code that can still bring a worker in and names a root outside `may_have_named`, each
    /// with the row saying so, in one transaction. Answers with the ids withdrawn.
    ///
    /// An enrollment code that already brought its workers in is left alone: it enrolls nobody else whatever it names,
    /// and withdrawing it would rewrite the provenance an operator reads it for.
    ///
    /// `event` is asked for a row per id, because which enrollment codes these are is not known until the transaction
    /// has read them -- and an enrollment code withdrawn with nobody recorded as having withdrawn it is the hole
    /// [`Store::withdraw_enrollment_code_recorded`] exists to avoid.
    pub(crate) fn withdraw_enrollment_codes_not_naming(
        &self,
        may_have_named: &[&str],
        now_ms: i64,
        event: &dyn Fn(&str) -> SecurityEvent,
    ) -> Result<Vec<String>, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        // Read inside the transaction the withdrawal happens in, so an enrollment code spent between the two is not
        // withdrawn out from under the worker it just let in.
        let ids: Vec<String> = {
            let mut usable = tx.prepare(&format!(
                "SELECT id, fingerprint FROM enrollment_codes WHERE {USABLE_CODE} {NEWEST_FIRST}"
            ))?;
            // Filtered here rather than in the predicate: the roots an enrollment code may have been minted against are
            // a list this leader builds, and one of them is the empty fingerprint the worker inside this process is
            // minted an enrollment code against -- which a `<>` comparison selects and a cutover would then withdraw
            // out from under it, stopping this leader with it.
            usable
                .query_map(rusqlite::named_params! { ":now": now_ms }, |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .filter_map(|row| match row {
                    Ok((id, fingerprint)) => (!may_have_named.contains(&fingerprint.as_str())).then_some(Ok(id)),
                    Err(e) => Some(Err(e)),
                })
                .collect::<Result<_, _>>()?
        };
        for id in &ids {
            tx.execute(WITHDRAW_CODE, (id, now_ms))?;
            tx.note(&event(id));
        }
        tx.commit()?;
        Ok(ids)
    }

    /// Two questions about the authority, and both are asked here so neither can be answered against a state that has
    /// moved. `presented` is the root the pasted enrollment code names, which must be the one it was minted against:
    /// that value rides in the clear beside the secret and only the secret is hashed, so a holder can edit one and not
    /// the other, and an enrollment code edited to name no root leaves its worker trusting every platform root in place
    /// of the one it was given. `may_have_named` are the roots an enrollment code minted against them can still be
    /// spent for, which is about this leader having moved rather than the enrollment code having been edited.
    ///
    /// Spends one use against `worker_id` and stores its credential, or says why it could not.
    ///
    /// One transaction, because "this enrollment code brought in this worker" and "this worker holds this credential"
    /// are one fact. Spending first and storing after would burn a use on a worker that never got a credential.
    ///
    /// A worker this same enrollment code already brought in, holding a credential nothing has used, is retrying an
    /// enrollment whose answer it never received. It gets `token_hash` in place of that credential, and no second
    /// use is spent: it is the same worker.
    pub(crate) fn spend_enrollment_code(
        &self,
        code_hash: &str,
        worker_id: &str,
        token_hash: &str,
        now_ms: i64,
        presented: &str,
        may_have_named: &[&str],
    ) -> Result<Spend, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;

        let found = tx
            .query_row(
                "SELECT id, expires_at, withdrawn_at, fingerprint, kind FROM enrollment_codes WHERE code_hash = ?1",
                (code_hash,),
                |row| {
                    Ok(Presented {
                        id: row.get(0)?,
                        expires_at: row.get(1)?,
                        withdrawn_at: row.get(2)?,
                        fingerprint: row.get(3)?,
                        kind: kind_at(row, 4)?,
                    })
                },
            )
            .optional()?;
        let Some(Presented {
            id,
            expires_at,
            withdrawn_at,
            fingerprint,
            kind,
        }) = found
        else {
            return Ok(Spend::Unknown);
        };
        // Before the expiry: a withdrawn enrollment code is withdrawn whatever its dates say, and the two are different
        // things to be told.
        if withdrawn_at.is_some() {
            return Ok(Spend::Withdrawn);
        }
        if let Some(expires_at) = expires_at
            && now_ms >= expires_at
        {
            return Ok(Spend::Expired { expired_at: expires_at });
        }
        // The row's fingerprint, not the one pasted with the secret. Inside this transaction, so no cutover lands
        // between reading it and spending the use.
        //
        // What was pasted against what this leader wrote down. Asked before the rest, because an edited enrollment code
        // is about the request rather than about anything here having changed.
        if presented != fingerprint {
            return Ok(Spend::Altered);
        }
        if !may_have_named.contains(&fingerprint.as_str()) {
            return Ok(Spend::WrongAuthority);
        }

        // A retry: this enrollment code already brought this worker in, and the credential that bought has
        // authenticated nothing. The answer carrying it was lost or never kept, so the worker holds nothing. It is the
        // same worker, so no second use is spent. After the checks above, because a retry is still a spend of this
        // enrollment code, and a withdrawn one brings nobody in.
        let retried = tx.execute(
            "UPDATE worker_credentials SET token_hash = ?2
              WHERE worker_id = ?1 AND revoked = 0 AND used = 0
                AND EXISTS (SELECT 1 FROM enrollment_code_uses WHERE code_id = ?3 AND worker_id = ?1)",
            (worker_id, token_hash, &id),
        )?;
        if retried > 0 {
            tx.commit()?;
            return Ok(Spend::Spent {
                code_id: id,
                fingerprint,
            });
        }

        // `uses < max_uses` in the predicate is what makes two workers presenting the last use atomic: the second
        // matches zero rows and reads the count back as spent out.
        let taken = tx.execute(
            "UPDATE enrollment_codes SET uses = uses + 1 WHERE id = ?1 AND (max_uses IS NULL OR uses < max_uses)",
            (&id,),
        )?;
        if taken == 0 {
            let used_by = used_by(&tx, &id)?;
            return Ok(Spend::Exhausted { used_by });
        }

        // The credential in the same transaction. A worker id that has ever enrolled is refused here, and the
        // rollback gives the use back rather than spending it on a worker that got nothing.
        let stored = tx.execute(
            "INSERT OR IGNORE INTO worker_credentials (worker_id, token_hash, revoked, used, kind)
             VALUES (?1, ?2, 0, 0, ?3)",
            (worker_id, token_hash, kind.as_str()),
        )?;
        if stored == 0 {
            return Ok(Spend::AlreadyEnrolled);
        }
        tx.execute(
            "INSERT INTO enrollment_code_uses (code_id, worker_id, used_at) VALUES (?1, ?2, ?3)",
            (&id, worker_id, now_ms),
        )?;
        tx.commit()?;
        Ok(Spend::Spent {
            code_id: id,
            fingerprint,
        })
    }

    /// Errors if `worker_id` has ever enrolled, revoked or not. An enrollment code must not take over an existing
    /// worker's identity or resurrect a revoked one.
    #[cfg(test)]
    pub(crate) fn store_worker_credential(&self, worker_id: &str, token_hash: &str) -> Result<(), StoreError> {
        let conn = self.conn();
        let inserted = conn.execute(
            "INSERT OR IGNORE INTO worker_credentials (worker_id, token_hash, revoked) VALUES (?1, ?2, 0)",
            (worker_id, token_hash),
        )?;
        if inserted == 0 {
            return Err(StoreError::conflict(format!(
                "worker {worker_id:?} is already enrolled; a worker that lost its credential \
                 needs a new worker id"
            )));
        }
        Ok(())
    }

    pub(crate) fn get_worker_credential_by_hash(
        &self,
        token_hash: &str,
    ) -> Result<Option<WorkerCredentialRecord>, StoreError> {
        let conn = self.conn();
        let mut stmt = conn.prepare(&format!(
            "SELECT {CREDENTIAL_COLUMNS} FROM worker_credentials WHERE token_hash = ?1"
        ))?;
        stmt.query_row((token_hash,), credential_row)
            .optional()
            .map_err(StoreError::from)
    }

    /// Records that this credential has authenticated a request, which ends the window in which a retried
    /// enrollment may replace it.
    pub(crate) fn mark_credential_used(&self, token_hash: &str) -> Result<(), StoreError> {
        let conn = self.conn();
        conn.execute(
            "UPDATE worker_credentials SET used = 1 WHERE token_hash = ?1 AND used = 0",
            (token_hash,),
        )?;
        Ok(())
    }

    /// Forgets an ephemeral worker that is gone: its credential, and what its enrollment code says it brought in, in
    /// one transaction. `false` where there was nothing to forget -- no such worker, a permanent one, or one revoked,
    /// which is kept so it stays out.
    pub(crate) fn forget_worker(&self, worker_id: &str) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        let forgotten = tx.execute(
            "DELETE FROM worker_credentials WHERE worker_id = ?1 AND kind = 'ephemeral' AND revoked = 0",
            (worker_id,),
        )? > 0;
        // The enrollment code's count stays: it says how many it brought in. Its list says who is still there.
        if forgotten {
            tx.execute("DELETE FROM enrollment_code_uses WHERE worker_id = ?1", (worker_id,))?;
        }
        tx.commit()?;
        Ok(forgotten)
    }

    /// Removes a worker for good: revoked, and left out of [`Store::list_worker_credentials`] from now on. Its row
    /// stays, so its id is never enrolled again. `false` where no such worker has enrolled, or it is already removed.
    pub(crate) fn remove_worker(
        &self,
        worker_id: &str,
        now_ms: i64,
        event: Option<&SecurityEvent>,
    ) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        let updated = tx.execute(
            "UPDATE worker_credentials SET revoked = 1, removed_at = ?2 WHERE worker_id = ?1 AND removed_at IS NULL",
            (worker_id, now_ms),
        )? > 0;
        if let (true, Some(event)) = (updated, event) {
            tx.note(event);
        }
        tx.commit()?;
        Ok(updated)
    }

    /// `false` if `worker_id` has never enrolled.
    pub(crate) fn revoke_worker_credential(
        &self,
        worker_id: &str,
        event: Option<&SecurityEvent>,
    ) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        let updated = tx.execute(
            "UPDATE worker_credentials SET revoked = 1 WHERE worker_id = ?1",
            (worker_id,),
        )? > 0;
        if let (true, Some(event)) = (updated, event) {
            tx.note(event);
        }
        tx.commit()?;
        Ok(updated)
    }

    /// Every worker that has ever enrolled, revoked or not, ordered by `worker_id`, less those forgotten or removed. The only
    /// record of a worker that enrolled and never heartbeated.
    pub(crate) fn list_worker_credentials(&self) -> Result<Vec<WorkerCredentialRecord>, StoreError> {
        let conn = self.conn();
        let mut stmt = conn.prepare(&format!(
            "SELECT {CREDENTIAL_COLUMNS} FROM worker_credentials WHERE removed_at IS NULL ORDER BY worker_id"
        ))?;
        let rows = stmt.query_map((), credential_row)?.collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{AN_HOUR, NOW, a_code, recording, store};
    use super::*;

    #[test]
    fn an_enrollment_code_for_one_worker_is_spent_by_the_first_and_refused_to_the_second() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();

        assert!(matches!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap(),
            Spend::Spent { .. }
        ));
        match s.spend_enrollment_code("h1", "w2", "t2", NOW, "fp", &["fp"]).unwrap() {
            Spend::Exhausted { used_by } => assert_eq!(used_by, ["w1"]),
            other => panic!("{other:?}"),
        }
        assert!(s.get_worker_credential_by_hash("t2").unwrap().is_none());
    }

    #[test]
    fn an_enrollment_code_minted_for_a_fleet_brings_in_that_many_and_stops() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 3, NOW + AN_HOUR)).unwrap();
        for worker in ["w1", "w2", "w3"] {
            assert!(matches!(
                s.spend_enrollment_code("h1", worker, &format!("t-{worker}"), NOW, "fp", &["fp"])
                    .unwrap(),
                Spend::Spent { .. }
            ));
        }
        match s.spend_enrollment_code("h1", "w4", "t4", NOW, "fp", &["fp"]).unwrap() {
            Spend::Exhausted { used_by } => assert_eq!(used_by, ["w1", "w2", "w3"]),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn an_enrollment_code_past_its_expiry_is_refused_and_says_so() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW)).unwrap();
        match s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap() {
            Spend::Expired { expired_at } => assert_eq!(expired_at, NOW),
            other => panic!("{other:?}"),
        }
        assert!(s.get_worker_credential_by_hash("t1").unwrap().is_none());
    }

    /// An enrollment code carries its authority in the clear beside the secret, and only the secret is hashed: whoever
    /// holds one can edit the first and not the second. So the root an enrollment code names is read off the row this
    /// leader wrote, which is the copy nobody else has had their hands on.
    #[test]
    fn an_enrollment_code_is_held_to_the_authority_it_was_minted_against_not_the_one_presented() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();

        // "fp" is what `a_code` wrote down; this is a leader that has since moved to another root.
        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["the root signed under now"])
                .unwrap(),
            Spend::WrongAuthority
        );
        assert_eq!(
            s.list_enrollment_codes(NOW).unwrap()[0].uses,
            0,
            "the use was spent on a worker that got nothing"
        );
        assert!(s.get_worker_credential_by_hash("t1").unwrap().is_none());

        assert!(matches!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap(),
            Spend::Spent { .. }
        ));
    }

    /// A credential taken back before its token ever reached the worker leaves no identity to keep a record of, and a
    /// revoked row would hold that worker id for good -- an enrollment code cannot be spent by one that has enrolled
    /// before. The hash is in the predicate, so this can only take back the row it was called about.
    #[test]
    fn a_credential_taken_back_frees_the_worker_id_it_was_issued_for() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        s.create_enrollment_code(&a_code("j2", "h2", 1, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap();

        assert!(
            !s.remove_worker_credential("w1", "another token entirely").unwrap(),
            "a credential this call did not issue was taken back"
        );
        assert!(s.remove_worker_credential("w1", "t1").unwrap());
        assert!(s.get_worker_credential_by_hash("t1").unwrap().is_none());

        assert!(
            matches!(
                s.spend_enrollment_code("h2", "w1", "t2", NOW, "fp", &["fp"]).unwrap(),
                Spend::Spent { .. }
            ),
            "the worker id is still occupied, so the remedy this leader names cannot be taken"
        );
    }

    /// An enrollment code a leader tells the worker to send again has to still have a use in it, and the same worker id
    /// has to be free to take it -- both are things spending it just changed, and `unspend_enrollment_code` is what
    /// puts them back. A single-use enrollment code with the credential merely deleted would tell a worker to retry an
    /// enrollment code with none left; a multi-use one would collide with the row this spend already wrote for the same
    /// worker.
    #[test]
    fn unspending_an_enrollment_code_lets_the_same_worker_spend_it_again() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        let Spend::Spent { code_id, .. } = s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap()
        else {
            panic!("expected the enrollment code to spend")
        };

        s.unspend_enrollment_code(&code_id, "w1", "t1").unwrap();

        assert!(s.get_worker_credential_by_hash("t1").unwrap().is_none());
        assert_eq!(
            s.list_enrollment_codes(NOW).unwrap()[0].uses,
            0,
            "the use came back with the credential"
        );
        assert!(
            matches!(
                s.spend_enrollment_code("h1", "w1", "t2", NOW, "fp", &["fp"]).unwrap(),
                Spend::Spent { .. }
            ),
            "the same enrollment code, the same worker id, spent as if the first attempt had never happened"
        );
    }

    /// The authority rides the pasted enrollment code in the clear beside the secret, and only the secret is hashed.
    /// Edited to name no root, it would spend cleanly wherever naming none is also acceptable -- and leave its worker
    /// trusting every platform root in place of the one it was given.
    #[test]
    fn an_enrollment_code_edited_to_name_a_different_authority_is_refused() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();

        // What a leader serving an operator's publicly trusted certificate accepts: that root, or none.
        let may = ["fp", ""];
        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "", &may).unwrap(),
            Spend::Altered,
            "an enrollment code minted against a root was spent naming none, and its worker would trust every \
             platform root"
        );
        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "another root entirely", &may)
                .unwrap(),
            Spend::Altered
        );
        assert!(
            matches!(
                s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &may).unwrap(),
                Spend::Spent { .. }
            ),
            "the enrollment code as it was minted"
        );
    }

    /// Naming no root is an authority like any other, and held to like one: it is what an enrollment code minted on a
    /// leader presenting none of its own was written down as, and it reaches nothing else.
    #[test]
    fn an_enrollment_code_that_pins_no_root_is_held_to_naming_none() {
        let s = store();
        s.create_enrollment_code(&NewEnrollmentCode {
            fingerprint: String::new(),
            ..a_code("j1", "h1", 1, NOW + AN_HOUR)
        })
        .unwrap();

        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "", &["a root this leader signs under"])
                .unwrap(),
            Spend::WrongAuthority,
            "the platform's roots do not reach a certificate this leader signed itself"
        );
        assert!(matches!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "", &[""]).unwrap(),
            Spend::Spent { .. }
        ));
    }

    #[test]
    fn a_secret_this_leader_never_minted_is_unknown() {
        let s = store();
        assert_eq!(
            s.spend_enrollment_code("nope", "w1", "t1", NOW, "fp", &["fp"]).unwrap(),
            Spend::Unknown
        );
    }

    /// The use is given back rather than spent on a worker that got no credential.
    #[test]
    fn a_worker_id_that_has_enrolled_before_costs_the_enrollment_code_nothing() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        s.store_worker_credential("w1", "already").unwrap();

        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap(),
            Spend::AlreadyEnrolled
        );
        assert_eq!(
            s.list_enrollment_codes(NOW).unwrap()[0].uses,
            0,
            "the use was not spent"
        );
        assert!(matches!(
            s.spend_enrollment_code("h1", "w2", "t2", NOW, "fp", &["fp"]).unwrap(),
            Spend::Spent { .. }
        ));
    }

    /// A worker whose enrollment answer was lost asks again, with the same enrollment code and the same id. The
    /// credential it was issued has authenticated nothing, so it never arrived: the retry replaces it, and spends no
    /// second use.
    #[test]
    fn a_retried_enrollment_replaces_a_credential_nothing_has_used() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        assert!(matches!(
            s.spend_enrollment_code("h1", "w1", "lost", NOW, "fp", &["fp"]).unwrap(),
            Spend::Spent { .. }
        ));

        assert!(
            matches!(
                s.spend_enrollment_code("h1", "w1", "kept", NOW, "fp", &["fp"]).unwrap(),
                Spend::Spent { .. }
            ),
            "the enrollment code's one use went to this worker, so its retry needs none"
        );
        assert!(
            s.get_worker_credential_by_hash("lost").unwrap().is_none(),
            "the credential in the lost answer still authenticates"
        );
        let kept = s
            .get_worker_credential_by_hash("kept")
            .unwrap()
            .expect("the retry's credential");
        assert_eq!(kept.worker_id, "w1");
        assert!(!kept.used);
        let code = &s.list_enrollment_codes(NOW).unwrap()[0];
        assert_eq!((code.uses, code.used_by.as_slice()), (1, ["w1".to_string()].as_slice()));
    }

    /// Once a credential has authenticated anything, the worker holds it. A retry carries only an enrollment code and a
    /// worker id, and a stranger can hold both.
    #[test]
    fn a_credential_in_use_is_not_replaced_by_a_retry() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 2, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap();
        s.mark_credential_used("t1").unwrap();

        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t2", NOW, "fp", &["fp"]).unwrap(),
            Spend::AlreadyEnrolled
        );
        assert!(s.get_worker_credential_by_hash("t1").unwrap().is_some_and(|c| c.used));
        assert!(s.get_worker_credential_by_hash("t2").unwrap().is_none());
    }

    /// A retry is of the enrollment that issued the credential. Another enrollment code presented for the same id is a
    /// second enrollment of a worker that has one, and a revoked worker is brought back by neither.
    #[test]
    fn only_the_enrollment_code_that_enrolled_a_worker_retries_it_and_never_once_revoked() {
        let s = store();
        // A use to spare, so what refuses the revoked worker is its being enrolled and not the count.
        s.create_enrollment_code(&a_code("j1", "h1", 2, NOW + AN_HOUR)).unwrap();
        s.create_enrollment_code(&a_code("j2", "h2", 1, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap();

        assert_eq!(
            s.spend_enrollment_code("h2", "w1", "t2", NOW, "fp", &["fp"]).unwrap(),
            Spend::AlreadyEnrolled
        );

        s.revoke_worker_credential("w1", None).unwrap();
        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t3", NOW, "fp", &["fp"]).unwrap(),
            Spend::AlreadyEnrolled
        );
        assert!(
            s.get_worker_credential_by_hash("t1")
                .unwrap()
                .is_some_and(|c| c.revoked)
        );
    }

    /// An ephemeral enrollment code has no cap and no expiry: an autoscaler spends it for as long as it runs, and it
    /// stops only when an operator withdraws it.
    #[test]
    fn an_ephemeral_enrollment_code_brings_workers_in_until_it_is_withdrawn() {
        let s = store();
        s.create_enrollment_code(&NewEnrollmentCode {
            expires_at: None,
            max_uses: None,
            kind: WorkerKind::Ephemeral,
            ..a_code("j1", "h1", 1, NOW)
        })
        .unwrap();

        // Past any cap a permanent enrollment code has ever had, and long past any date.
        let later = NOW + 365 * 24 * AN_HOUR;
        for n in 0..60 {
            let worker = format!("pod-{n}");
            assert!(
                matches!(
                    s.spend_enrollment_code("h1", &worker, &format!("t-{n}"), later, "fp", &["fp"])
                        .unwrap(),
                    Spend::Spent { .. }
                ),
                "{worker}"
            );
        }
        let code = &s.list_enrollment_codes(later).unwrap()[0];
        assert_eq!((code.uses, code.max_uses, code.expires_at), (60, None, None));
        assert_eq!(code.kind, WorkerKind::Ephemeral);
        assert_eq!(s.list_usable_enrollment_codes(later).unwrap().len(), 1);

        s.withdraw_enrollment_code("j1", later).unwrap();
        assert_eq!(
            s.spend_enrollment_code("h1", "pod-60", "t-60", later, "fp", &["fp"])
                .unwrap(),
            Spend::Withdrawn
        );
    }

    /// Forgetting takes an ephemeral worker's credential and the enrollment code's record of bringing it in, and
    /// nothing else: the enrollment code's count stays, and a permanent or a revoked worker is not forgotten at all.
    #[test]
    fn forgetting_takes_an_ephemeral_worker_and_nothing_else() {
        let s = store();
        s.create_enrollment_code(&NewEnrollmentCode {
            kind: WorkerKind::Ephemeral,
            ..a_code("fleet", "hf", 3, NOW + AN_HOUR)
        })
        .unwrap();
        s.create_enrollment_code(&a_code("vm", "hv", 1, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("hf", "pod-1", "t1", NOW, "fp", &["fp"])
            .unwrap();
        s.spend_enrollment_code("hf", "pod-2", "t2", NOW + 5, "fp", &["fp"])
            .unwrap();
        s.spend_enrollment_code("hv", "vm-1", "tv", NOW, "fp", &["fp"]).unwrap();
        s.revoke_worker_credential("pod-2", None).unwrap();
        assert_eq!(
            s.get_worker_credential_by_hash("t2").unwrap().unwrap().enrolled_at,
            Some(NOW + 5),
            "a worker's enrollment is when its enrollment code brought it in"
        );

        assert!(s.forget_worker("pod-1").unwrap());
        assert!(!s.forget_worker("pod-1").unwrap(), "already forgotten");
        assert!(!s.forget_worker("pod-2").unwrap(), "revoked, so kept to stay out");
        assert!(
            !s.forget_worker("vm-1").unwrap(),
            "permanent, so missed rather than forgotten"
        );

        let left: Vec<String> = s
            .list_worker_credentials()
            .unwrap()
            .into_iter()
            .map(|c| c.worker_id)
            .collect();
        assert_eq!(left, ["pod-2", "vm-1"]);
        let fleet = s
            .list_enrollment_codes(NOW)
            .unwrap()
            .into_iter()
            .find(|j| j.id == "fleet")
            .unwrap();
        assert_eq!((fleet.uses, fleet.used_by), (2, vec!["pod-2".to_string()]));
    }

    /// A worker is what the enrollment code that brought it in says it is, for its life.
    #[test]
    fn a_worker_keeps_the_kind_of_the_enrollment_code_that_brought_it_in() {
        let s = store();
        s.create_enrollment_code(&a_code("permanent", "hp", 1, NOW + AN_HOUR))
            .unwrap();
        s.create_enrollment_code(&NewEnrollmentCode {
            kind: WorkerKind::Ephemeral,
            ..a_code("ephemeral", "he", 1, NOW + AN_HOUR)
        })
        .unwrap();
        s.spend_enrollment_code("hp", "vm", "tp", NOW, "fp", &["fp"]).unwrap();
        s.spend_enrollment_code("he", "pod", "te", NOW, "fp", &["fp"]).unwrap();

        let kinds: Vec<(String, WorkerKind)> = s
            .list_worker_credentials()
            .unwrap()
            .into_iter()
            .map(|c| (c.worker_id, c.kind))
            .collect();
        assert_eq!(
            kinds,
            [
                ("pod".to_string(), WorkerKind::Ephemeral),
                ("vm".to_string(), WorkerKind::Permanent)
            ]
        );
        assert_eq!(
            s.get_worker_credential_by_hash("te").unwrap().unwrap().kind,
            WorkerKind::Ephemeral
        );
    }

    /// A retry is still a spend of its enrollment code, and a withdrawn enrollment code brings nobody in -- not even
    /// the worker it brought in before.
    #[test]
    fn a_withdrawn_enrollment_code_retries_nothing() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap();
        s.withdraw_enrollment_code("j1", NOW).unwrap();

        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t2", NOW, "fp", &["fp"]).unwrap(),
            Spend::Withdrawn
        );
        assert!(s.get_worker_credential_by_hash("t1").unwrap().is_some());
        assert!(s.get_worker_credential_by_hash("t2").unwrap().is_none());
    }

    /// A cutover withdraws exactly the enrollment codes that could still have brought a worker in under the root it
    /// retired.
    ///
    /// `list_usable_enrollment_codes` is what a warning about these same enrollment codes is derived from, and the two
    /// share one predicate. This reads the withdrawal back through that listing, so a change to either is a change to
    /// both.
    #[test]
    fn a_cutover_withdraws_every_usable_enrollment_code_off_the_authority_and_no_other() {
        let s = store();
        let promoted = "incoming";
        let named = |id: &str, fingerprint: &str, max_uses: i64, expires_at: i64| NewEnrollmentCode {
            fingerprint: fingerprint.to_string(),
            ..a_code(id, id, max_uses, expires_at)
        };
        s.create_enrollment_code(&named("outgoing-live", "outgoing", 1, NOW + AN_HOUR))
            .unwrap();
        s.create_enrollment_code(&named("outgoing-spent", "outgoing", 1, NOW + AN_HOUR))
            .unwrap();
        s.create_enrollment_code(&named("outgoing-expired", "outgoing", 1, NOW))
            .unwrap();
        s.create_enrollment_code(&named("outgoing-withdrawn", "outgoing", 1, NOW + AN_HOUR))
            .unwrap();
        s.create_enrollment_code(&named("incoming-live", promoted, 1, NOW + AN_HOUR))
            .unwrap();
        assert!(
            matches!(
                s.spend_enrollment_code("outgoing-spent", "w1", "t1", NOW, "outgoing", &["outgoing"])
                    .unwrap(),
                Spend::Spent { .. }
            ),
            "the enrollment code this test needs spent was refused, so it is still usable and proves nothing"
        );
        s.withdraw_enrollment_code("outgoing-withdrawn", NOW).unwrap();

        // What this leader mints the worker inside its own process. A cutover taking it would refuse that
        // worker's enrollment, and that refusal stops this leader rather than just the thread.
        s.create_enrollment_code(&NewEnrollmentCode {
            fingerprint: String::new(),
            ..a_code("rootless", "rootless", 1, NOW + AN_HOUR)
        })
        .unwrap();

        let (withdrawn, events) = recording(|| {
            s.withdraw_enrollment_codes_not_naming(&[promoted, ""], NOW, &|id| SecurityEvent {
                recorded: Default::default(),
                id: format!("e-{id}"),
                at: NOW,
                actor: "system".to_string(),
                by_agent: false,
                action: "enrollment-code-withdrawn".to_string(),
                target: id.to_string(),
                target_id: None,
                outcome: "ok".to_string(),
            })
            .unwrap()
        });
        assert_eq!(
            withdrawn,
            ["outgoing-live"],
            "an enrollment code this leader would still accept was withdrawn"
        );

        // The same answer read the other way: nothing still able to bring a worker in names anything but the root
        // now signed under.
        let mut left: Vec<String> = s
            .list_usable_enrollment_codes(NOW)
            .unwrap()
            .into_iter()
            .map(|code| code.id)
            .collect();
        left.sort();
        assert_eq!(left, ["incoming-live", "rootless"]);
        assert_eq!(
            events
                .iter()
                .filter(|(_, subject, _)| subject == "code for worker group default")
                .count(),
            1,
            "an enrollment code was withdrawn with nobody recorded as having withdrawn it"
        );
    }

    #[test]
    fn an_outstanding_enrollment_code_reads_back_as_it_was_minted() {
        let s = store();
        s.create_enrollment_code(&a_code("live", "h1", 1, NOW + AN_HOUR))
            .unwrap();

        let listed = s.list_enrollment_codes(NOW).unwrap();
        assert_eq!(listed.iter().map(|j| j.id.as_str()).collect::<Vec<_>>(), ["live"]);
        assert_eq!(listed[0].minted_by, "u_1");
        assert_eq!(listed[0].max_uses, Some(1));
        assert_eq!(listed[0].withdrawn_at, None);
    }

    #[test]
    fn an_enrollment_code_says_which_workers_it_brought_in() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 5, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap();
        s.spend_enrollment_code("h1", "w2", "t2", NOW + 1, "fp", &["fp"])
            .unwrap();

        let outstanding = s.list_enrollment_codes(NOW).unwrap();
        assert_eq!(outstanding[0].used_by, ["w1", "w2"]);
        assert_eq!(outstanding[0].uses, 2);
    }

    /// An enrollment code that is gone with nobody recorded as having withdrawn it is the same hole in the audit as one
    /// that exists with nobody recorded as having minted it.
    #[test]
    fn withdrawing_an_enrollment_code_and_recording_it_are_one_transaction() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        let event = SecurityEvent {
            recorded: Default::default(),
            id: "e1".to_string(),
            at: NOW,
            actor: "u_1".to_string(),
            by_agent: false,
            action: "enrollment-code-withdrawn".to_string(),
            target: "j1".to_string(),
            target_id: None,
            outcome: "ok".to_string(),
        };

        let (withdrawn, events) = recording(|| s.withdraw_enrollment_code_recorded("j1", &event).unwrap());
        assert!(withdrawn);
        assert_eq!(events.len(), 1);

        // Nothing to withdraw says nothing: an event for an enrollment code that was already gone would be a record
        // of an act that did not happen.
        let (withdrawn, events) = recording(|| s.withdraw_enrollment_code_recorded("j1", &event).unwrap());
        assert!(!withdrawn);
        assert_eq!(events.len(), 0);
    }

    /// What it already brought in stays enrolled: withdrawing an enrollment code is not un-enrolling a worker. And
    /// which workers it brought in is exactly what an operator acts on next, so the record stays with them.
    #[test]
    fn withdrawing_an_enrollment_code_stops_it_bringing_in_anybody_else() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 5, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap();

        assert!(s.withdraw_enrollment_code("j1", NOW).unwrap());
        assert!(!s.withdraw_enrollment_code("j1", NOW).unwrap(), "already withdrawn");
        assert_eq!(
            s.spend_enrollment_code("h1", "w2", "t2", NOW, "fp", &["fp"]).unwrap(),
            Spend::Withdrawn
        );
        assert!(s.get_worker_credential_by_hash("t1").unwrap().is_some());

        let listed = s.list_enrollment_codes(NOW).unwrap();
        assert_eq!(
            listed.len(),
            1,
            "a withdrawn enrollment code took its own provenance with it"
        );
        assert_eq!(listed[0].used_by, vec!["w1".to_string()]);
        assert_eq!(listed[0].withdrawn_at, Some(NOW));
    }

    /// An enrollment code spent to its limit is when `used_by` matters most: it is the whole of who arrived on that
    /// secret.
    #[test]
    fn an_enrollment_code_spent_out_still_says_who_it_brought_in() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap();

        let listed = s.list_enrollment_codes(NOW).unwrap();
        assert_eq!(
            listed.len(),
            1,
            "a spent-out enrollment code took its own provenance with it"
        );
        assert_eq!(listed[0].used_by, vec!["w1".to_string()]);
        assert_eq!(Some(listed[0].uses), listed[0].max_uses);
    }

    /// One that can no longer be used stays while any worker it brought in does, revoked or not, and goes with the last.
    /// One still usable stays whoever is gone.
    #[test]
    fn a_dead_enrollment_code_goes_with_the_last_worker_it_brought_in() {
        let s = store();
        s.create_enrollment_code(&a_code("spent", "h1", 2, NOW + AN_HOUR))
            .unwrap();
        s.create_enrollment_code(&a_code("usable", "h2", 2, NOW + AN_HOUR))
            .unwrap();
        s.create_enrollment_code(&NewEnrollmentCode {
            kind: WorkerKind::Ephemeral,
            max_uses: None,
            expires_at: None,
            ..a_code("fleet", "h3", 1, NOW)
        })
        .unwrap();
        for (hash, worker) in [("h1", "w1"), ("h1", "w2"), ("h2", "w3"), ("h3", "pod-1")] {
            s.spend_enrollment_code(hash, worker, &format!("t-{worker}"), NOW, "fp", &["fp"])
                .unwrap();
        }
        let listed = || {
            let mut ids: Vec<String> = (s.list_enrollment_codes(NOW).unwrap().into_iter())
                .map(|code| code.id)
                .collect();
            ids.sort();
            ids
        };
        s.withdraw_enrollment_code("fleet", NOW).unwrap();
        assert!(s.remove_worker("w1", NOW, None).unwrap());
        assert!(s.remove_worker("w3", NOW, None).unwrap());
        s.revoke_worker_credential("w2", None).unwrap();
        assert_eq!(listed(), ["fleet", "spent", "usable"], "w2 and pod-1 are still here");

        assert!(s.remove_worker("w2", NOW, None).unwrap());
        assert!(s.forget_worker("pod-1").unwrap());
        assert_eq!(listed(), ["usable"]);
    }

    /// One that brought nobody in says nothing, and goes when it stops being usable.
    #[test]
    fn an_enrollment_code_that_expired_unused_is_not_kept() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        assert_eq!(s.list_enrollment_codes(NOW).unwrap().len(), 1, "outstanding");
        assert!(s.list_enrollment_codes(NOW + 2 * AN_HOUR).unwrap().is_empty());
    }

    #[test]
    fn store_and_look_up_worker_credential_by_hash() {
        let s = store();
        s.store_worker_credential("worker-1", "tokenhash1").unwrap();
        let cred = s.get_worker_credential_by_hash("tokenhash1").unwrap().unwrap();
        assert_eq!(cred.worker_id, "worker-1");
        assert!(!cred.revoked);
    }

    #[test]
    fn enrolling_an_existing_worker_id_is_refused_and_keeps_the_old_credential() {
        let s = store();
        s.store_worker_credential("worker-1", "tokenhash1").unwrap();
        assert!(s.store_worker_credential("worker-1", "tokenhash2").is_err());
        assert!(s.get_worker_credential_by_hash("tokenhash1").unwrap().is_some());
        assert!(s.get_worker_credential_by_hash("tokenhash2").unwrap().is_none());
    }

    #[test]
    fn a_revoked_worker_id_stays_revoked_after_an_enrollment_attempt() {
        let s = store();
        s.store_worker_credential("worker-1", "tokenhash1").unwrap();
        s.revoke_worker_credential("worker-1", None).unwrap();
        assert!(s.store_worker_credential("worker-1", "tokenhash2").is_err());
        let cred = s.get_worker_credential_by_hash("tokenhash1").unwrap().unwrap();
        assert!(cred.revoked);
        assert!(s.get_worker_credential_by_hash("tokenhash2").unwrap().is_none());
    }

    #[test]
    fn revoke_worker_credential_marks_it_revoked() {
        let s = store();
        s.store_worker_credential("worker-1", "tokenhash1").unwrap();
        assert!(s.revoke_worker_credential("worker-1", None).unwrap());
        let cred = s.get_worker_credential_by_hash("tokenhash1").unwrap().unwrap();
        assert!(cred.revoked);
    }

    #[test]
    fn revoke_worker_credential_on_an_unknown_worker_returns_false_not_an_error() {
        let s = store();
        assert!(!s.revoke_worker_credential("nope", None).unwrap());
    }

    #[test]
    fn list_worker_credentials_includes_a_revoked_worker() {
        let s = store();
        s.store_worker_credential("worker-1", "hash1").unwrap();
        s.revoke_worker_credential("worker-1", None).unwrap();
        let creds = s.list_worker_credentials().unwrap();
        assert_eq!(creds.len(), 1);
        assert_eq!(creds[0].worker_id, "worker-1");
        assert!(creds[0].revoked);
    }

    #[test]
    fn list_worker_credentials_is_ordered_by_worker_id() {
        let s = store();
        for id in ["worker-b", "worker-a", "worker-c"] {
            s.store_worker_credential(id, &format!("hash-{id}")).unwrap();
        }
        let ids: Vec<String> = s
            .list_worker_credentials()
            .unwrap()
            .into_iter()
            .map(|c| c.worker_id)
            .collect();
        assert_eq!(ids, vec!["worker-a", "worker-b", "worker-c"]);
    }
}
