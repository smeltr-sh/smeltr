//! What each person's agent may use and is told to do, and their conversations with it.

use rusqlite::OptionalExtension;

use super::accounts::user_exists;
use super::{Audited, Store};
use crate::leader::access::AgentPermissions;
use crate::leader::store::{AccountError, ConversationRecord, SecurityEvent, StoreError};

fn conversation_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ConversationRecord> {
    Ok(ConversationRecord {
        id: row.get(0)?,
        user_id: row.get(1)?,
        title: row.get(2)?,
        created_at: row.get(3)?,
        updated_at: row.get(4)?,
    })
}

impl Store {
    /// What `user_id` lets their own agent use: the default until they have said.
    pub fn agent_permissions_of(&self, user_id: &str) -> Result<AgentPermissions, StoreError> {
        let conn = self.conn();
        let permissions: Option<String> = conn
            .query_row(
                "SELECT permissions FROM agent_permissions WHERE user_id = ?1",
                (user_id,),
                |row| row.get(0),
            )
            .optional()?;
        match permissions {
            None => Ok(AgentPermissions::default()),
            Some(permissions) => serde_json::from_str(&permissions)
                .map_err(|e| StoreError::failed(format!("reading the agent permissions of {user_id}: {e}"))),
        }
    }

    /// Replace what `user_id` lets their own agent use, with `event` written in the same transaction.
    pub fn put_agent_permissions(
        &self,
        user_id: &str,
        permissions: &AgentPermissions,
        event: &SecurityEvent,
    ) -> Result<Result<(), AccountError>, StoreError> {
        let encoded = serde_json::to_string(permissions)
            .map_err(|e| StoreError::failed(format!("encoding agent permissions: {e}")))?;
        self.put_for_agent(
            "INSERT INTO agent_permissions (user_id, permissions) VALUES (?1, ?2)
             ON CONFLICT(user_id) DO UPDATE SET permissions = excluded.permissions",
            user_id,
            &encoded,
            event,
        )
    }

    /// What `user_id` tells their own agent to do in every conversation: empty until they have said.
    pub fn agent_instructions_of(&self, user_id: &str) -> Result<String, StoreError> {
        let conn = self.conn();
        let instructions = conn
            .query_row(
                "SELECT instructions FROM agent_instructions WHERE user_id = ?1",
                (user_id,),
                |row| row.get(0),
            )
            .optional()?;
        Ok(instructions.unwrap_or_default())
    }

    /// Replace what `user_id` tells their own agent to do, with `event` written in the same transaction.
    pub fn put_agent_instructions(
        &self,
        user_id: &str,
        instructions: &str,
        event: &SecurityEvent,
    ) -> Result<Result<(), AccountError>, StoreError> {
        self.put_for_agent(
            "INSERT INTO agent_instructions (user_id, instructions) VALUES (?1, ?2)
             ON CONFLICT(user_id) DO UPDATE SET instructions = excluded.instructions",
            user_id,
            instructions,
            event,
        )
    }

    /// Run `upsert`, which keeps `value` for `user_id`, with `event` written in the same transaction.
    fn put_for_agent(
        &self,
        upsert: &str,
        user_id: &str,
        value: &str,
        event: &SecurityEvent,
    ) -> Result<Result<(), AccountError>, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        if !user_exists(&tx, user_id)? {
            return Ok(Err(AccountError::NoSuchUser));
        }
        tx.execute(upsert, (user_id, value))?;
        tx.note(event);
        tx.commit()?;
        Ok(Ok(()))
    }

    /// Keep a new conversation, with no turns yet.
    pub fn create_conversation(&self, conversation: &ConversationRecord) -> Result<(), StoreError> {
        let conn = self.conn();
        conn.execute(
            "INSERT INTO agent_conversations (id, user_id, title, created_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params![
                conversation.id,
                conversation.user_id,
                conversation.title,
                conversation.created_at,
                conversation.updated_at
            ],
        )?;
        Ok(())
    }

    /// `user_id`'s conversations, the one added to last first.
    pub fn conversations_of(&self, user_id: &str) -> Result<Vec<ConversationRecord>, StoreError> {
        let conn = self.conn();
        let mut stmt = conn.prepare(
            "SELECT id, user_id, title, created_at, updated_at FROM agent_conversations
             WHERE user_id = ?1 ORDER BY updated_at DESC",
        )?;
        let rows = stmt.query_map((user_id,), conversation_row)?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// The conversation `id`, whoever's it is.
    pub fn conversation(&self, id: &str) -> Result<Option<ConversationRecord>, StoreError> {
        let conn = self.conn();
        Ok(conn
            .query_row(
                "SELECT id, user_id, title, created_at, updated_at FROM agent_conversations WHERE id = ?1",
                (id,),
                conversation_row,
            )
            .optional()?)
    }

    /// The turns of `conversation_id` from turn `from`, counted from 0, up to before turn `to`, or to the last turn
    /// without `to`, in the order [`Store::append_turn`] was given them, and how many it holds in all. Only those
    /// turns are read, so a caller that holds the earlier ones pays for the new ones alone.
    pub fn turns_of(&self, id: &str, from: usize, to: Option<usize>) -> Result<(Vec<String>, usize), StoreError> {
        let conn = self.conn();
        let held: i64 = conn.query_row(
            "SELECT COALESCE(MAX(seq), 0) FROM agent_turns WHERE conversation_id = ?1",
            (id,),
            |r| r.get(0),
        )?;
        // A turn's `seq` is its place counted from 1: `append_turn` gives each the next, and nothing removes a turn
        // alone, so `seq > from` skips exactly `from` turns.
        let mut stmt = conn.prepare(
            "SELECT turn FROM agent_turns WHERE conversation_id = ?1 AND seq > ?2 AND (?3 IS NULL OR seq <= ?3)
             ORDER BY seq",
        )?;
        let place = |n: usize| i64::try_from(n).unwrap_or(i64::MAX);
        let read = stmt
            .query_map(rusqlite::params![id, place(from), to.map(place)], |r| r.get(0))?
            .collect::<Result<_, _>>()?;
        Ok((read, usize::try_from(held).unwrap_or(0)))
    }

    /// Add `turn` after the last of `conversation_id`'s, and mark it touched `at`. False when there is no such
    /// conversation, deleted while its turn ran.
    pub fn append_turn(&self, conversation_id: &str, turn: &str, at: i64) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        let n = tx.execute(
            "UPDATE agent_conversations SET updated_at = ?2 WHERE id = ?1",
            rusqlite::params![conversation_id, at],
        )?;
        if n == 0 {
            return Ok(false);
        }
        tx.execute(
            "INSERT INTO agent_turns (conversation_id, seq, turn)
             VALUES (?1, (SELECT COALESCE(MAX(seq), 0) + 1 FROM agent_turns WHERE conversation_id = ?1), ?2)",
            (conversation_id, turn),
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Remove a conversation and its turns. False when there was none.
    pub fn delete_conversation(&self, id: &str) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM agent_turns WHERE conversation_id = ?1", (id,))?;
        let n = tx.execute("DELETE FROM agent_conversations WHERE id = ?1", (id,))?;
        tx.commit()?;
        Ok(n > 0)
    }

    /// Remove every conversation not added to since `before`, in milliseconds since the epoch. How many went.
    pub fn delete_conversations_untouched_since(&self, before: i64) -> Result<usize, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM agent_turns WHERE conversation_id IN
             (SELECT id FROM agent_conversations WHERE updated_at < ?1)",
            (before,),
        )?;
        let n = tx.execute("DELETE FROM agent_conversations WHERE updated_at < ?1", (before,))?;
        tx.commit()?;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{change, new_user, role_event, store};
    use super::*;
    use crate::leader::store::{AccountChange, NewLocalUser};

    #[test]
    fn a_conversation_keeps_its_turns_in_order_until_it_ages_out() {
        let s = store();
        let at = |id: &str, updated_at: i64| ConversationRecord {
            id: id.to_string(),
            user_id: "u_admin".to_string(),
            title: id.to_string(),
            created_at: 1,
            updated_at,
        };
        s.create_conversation(&at("c_old", 10)).unwrap();
        s.create_conversation(&at("c_new", 20)).unwrap();
        assert!(s.append_turn("c_old", "first", 30).unwrap());
        assert!(s.append_turn("c_old", "second", 40).unwrap());
        assert!(!s.append_turn("c_gone", "x", 40).unwrap());
        assert_eq!(s.turns_of("c_old", 0, None).unwrap().0, ["first", "second"]);
        assert!(s.append_turn("c_old", "third", 50).unwrap());
        let read = |from, to| s.turns_of("c_old", from, to).unwrap();
        assert_eq!(read(1, None), (vec!["second".to_string(), "third".to_string()], 3));
        assert_eq!(read(1, Some(2)).0, ["second"]);
        assert_eq!(read(5, Some(9)), (vec![], 3), "a range past the last reads nothing");
        let listed: Vec<String> = s
            .conversations_of("u_admin")
            .unwrap()
            .into_iter()
            .map(|c| c.id)
            .collect();
        assert_eq!(listed, ["c_old", "c_new"], "the one added to last comes first");

        assert_eq!(s.delete_conversations_untouched_since(25).unwrap(), 1);
        assert!(s.conversation("c_new").unwrap().is_none());
        assert!(s.delete_conversation("c_old").unwrap());
        assert!(s.turns_of("c_old", 0, None).unwrap().0.is_empty());
    }

    #[test]
    fn a_persons_agent_permissions_are_the_default_until_they_set_them() {
        let s = store();
        s.bootstrap_administrator(NewLocalUser {
            id: "u_admin",
            username: "admin",
            display_name: "admin",
            password_hash: "x",
            must_change: false,
        })
        .unwrap();
        assert_eq!(s.agent_permissions_of("u_admin").unwrap(), AgentPermissions::default());
        let administrator = AgentPermissions {
            administrator: true,
            ..AgentPermissions::default()
        };
        s.put_agent_permissions(
            "u_admin",
            &administrator,
            &role_event("agent-permissions-put", "u_admin"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(s.agent_permissions_of("u_admin").unwrap(), administrator);
        assert_eq!(
            s.put_agent_permissions("u_none", &administrator, &role_event("agent-permissions-put", "u_none"))
                .unwrap(),
            Err(AccountError::NoSuchUser)
        );
    }

    #[test]
    fn a_persons_agent_instructions_are_kept_until_their_account_is_deleted() {
        let s = store();
        s.bootstrap_administrator(new_user("u_admin", "admin")).unwrap();
        s.create_local_user(new_user("u_ann", "ann"), &[], &role_event("create", "u_ann"))
            .unwrap()
            .unwrap();
        let put = |id: &str, text: &str| {
            s.put_agent_instructions(id, text, &role_event("agent-instructions-put", id))
                .unwrap()
        };
        assert_eq!(s.agent_instructions_of("u_ann").unwrap(), "");
        put("u_ann", "Map to ECS.").unwrap();
        put("u_ann", "Map to OCSF.").unwrap();
        assert_eq!(s.agent_instructions_of("u_ann").unwrap(), "Map to OCSF.");
        assert_eq!(put("u_none", "Map to ECS."), Err(AccountError::NoSuchUser));
        change(&s, "u_ann", AccountChange::Enabled(false)).unwrap();
        s.delete_user("u_ann", &role_event("delete", "u_ann")).unwrap().unwrap();
        assert_eq!(s.agent_instructions_of("u_ann").unwrap(), "");
    }
}
