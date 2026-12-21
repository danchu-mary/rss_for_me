//! Local SQLite storage layer (`local.db`) for feedhub-desktop.

use std::fs;
use std::path::Path;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection, OptionalExtension, Row};
use thiserror::Error;

use crate::filter_engine::{validate_pattern, FilterError};
use crate::models::{
    FeedItem, FilterAction, FilterRule, FilterScope, ItemState, LocalStats, NewFilterRule,
};

const SCHEMA_VERSION: i64 = 1;

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id INTEGER NOT NULL,
    guid_hash TEXT NOT NULL UNIQUE,
    canonical_url TEXT NOT NULL,
    title TEXT NOT NULL,
    author TEXT,
    summary TEXT,
    media_url TEXT,
    published_at INTEGER NOT NULL,
    fetched_at INTEGER NOT NULL,
    meta_json TEXT,
    source_type TEXT,
    source_name TEXT
);

CREATE TABLE IF NOT EXISTS item_states (
    guid_hash TEXT PRIMARY KEY,
    is_read INTEGER NOT NULL DEFAULT 0,
    is_starred INTEGER NOT NULL DEFAULT 0,
    read_later INTEGER NOT NULL DEFAULT 0,
    note TEXT,
    updated_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS filter_rules (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('include', 'exclude', 'tag', 'boost')),
    pattern TEXT NOT NULL,
    target_scope TEXT NOT NULL DEFAULT 'all' CHECK (target_scope IN ('all', 'title', 'author', 'source')),
    tag_name TEXT,
    enabled INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS sync_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_local_items_fetched ON items(fetched_at);
CREATE INDEX IF NOT EXISTS idx_local_items_published ON items(published_at);
CREATE INDEX IF NOT EXISTS idx_local_items_source_type ON items(source_type);
"#;

pub const SYNC_KEY_CURSOR: &str = "last_since_cursor";
pub const SYNC_KEY_AFTER_ID: &str = "last_since_after_id";

#[derive(Debug, Error)]
pub enum DbError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("filesystem error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid filter rule: {0}")]
    Filter(#[from] FilterError),
    #[error("invalid enum value in database: {0}")]
    InvalidValue(String),
    #[error("filter rule {0} not found")]
    RuleNotFound(i64),
}

#[derive(Debug, Clone, Default)]
pub struct ItemQuery {
    pub unread_only: bool,
    pub platform: Option<String>,
    pub limit: Option<usize>,
}

pub struct LocalDb {
    conn: Connection,
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

impl LocalDb {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, DbError> {
        let p = path.as_ref();
        if let Some(parent) = p.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let conn = Connection::open(p)?;
        let db = Self { conn };
        db.configure_and_migrate(true)?;
        Ok(db)
    }

    pub fn open_in_memory() -> Result<Self, DbError> {
        let conn = Connection::open_in_memory()?;
        let db = Self { conn };
        db.configure_and_migrate(false)?;
        Ok(db)
    }

    fn configure_and_migrate(&self, enable_wal: bool) -> Result<(), DbError> {
        if enable_wal {
            self.conn.pragma_update(None, "journal_mode", "WAL")?;
            self.conn.pragma_update(None, "synchronous", "NORMAL")?;
        }
        self.conn.pragma_update(None, "foreign_keys", "ON")?;
        self.conn.pragma_update(None, "busy_timeout", 5000)?;
        self.conn.execute_batch(SCHEMA_SQL)?;

        let version: i64 = self
            .conn
            .pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version < SCHEMA_VERSION {
            self.conn
                .pragma_update(None, "user_version", SCHEMA_VERSION)?;
        }
        Ok(())
    }

    /// Upsert synced items keyed by `guid_hash`. Returns count of rows inserted or updated.
    pub fn upsert_items(&mut self, items: &[FeedItem]) -> Result<usize, DbError> {
        if items.is_empty() {
            return Ok(0);
        }
        let tx = self.conn.transaction()?;
        let mut count = 0usize;
        {
            let mut stmt = tx.prepare(
                r#"
                INSERT INTO items (
                    source_id, guid_hash, canonical_url, title, author,
                    summary, media_url, published_at, fetched_at, meta_json,
                    source_type, source_name
                )
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
                ON CONFLICT(guid_hash) DO UPDATE SET
                    title = excluded.title,
                    author = excluded.author,
                    summary = excluded.summary,
                    media_url = excluded.media_url,
                    published_at = excluded.published_at,
                    fetched_at = excluded.fetched_at,
                    meta_json = excluded.meta_json,
                    source_type = COALESCE(excluded.source_type, items.source_type),
                    source_name = COALESCE(excluded.source_name, items.source_name)
                "#,
            )?;
            for item in items {
                count += stmt.execute(params![
                    item.source_id,
                    item.guid_hash,
                    item.canonical_url,
                    item.title,
                    item.author,
                    item.summary,
                    item.media_url,
                    item.published_at,
                    item.fetched_at,
                    item.meta_json,
                    item.source_type,
                    item.source_name,
                ])?;
            }
        }
        tx.commit()?;
        Ok(count)
    }

    pub fn list_items_with_states(
        &self,
        query: &ItemQuery,
    ) -> Result<Vec<(FeedItem, ItemState)>, DbError> {
        let mut sql = String::from(
            r#"
            SELECT
                i.id, i.source_id, i.guid_hash, i.canonical_url, i.title,
                i.author, i.summary, i.media_url, i.published_at, i.fetched_at,
                i.meta_json, i.source_type, i.source_name,
                COALESCE(st.is_read, 0) AS is_read,
                COALESCE(st.is_starred, 0) AS is_starred,
                COALESCE(st.read_later, 0) AS read_later,
                st.note AS note,
                COALESCE(st.updated_at, 0) AS state_updated_at
            FROM items i
            LEFT JOIN item_states st ON st.guid_hash = i.guid_hash
            WHERE 1 = 1
            "#,
        );
        let mut binds: Vec<rusqlite::types::Value> = Vec::new();

        if query.unread_only {
            sql.push_str(" AND COALESCE(st.is_read, 0) = 0");
        }
        if let Some(platform) = query.platform.as_deref() {
            sql.push_str(" AND i.source_type = ?");
            binds.push(rusqlite::types::Value::Text(platform.to_string()));
        }
        sql.push_str(" ORDER BY i.published_at DESC, i.fetched_at DESC, i.id DESC");
        if let Some(limit) = query.limit {
            sql.push_str(" LIMIT ?");
            binds.push(rusqlite::types::Value::Integer(limit as i64));
        }

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(binds), row_to_item_and_state)?;
        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    pub fn get_item_state(&self, guid_hash: &str) -> Result<ItemState, DbError> {
        let state = self
            .conn
            .query_row(
                "SELECT guid_hash, is_read, is_starred, read_later, note, updated_at FROM item_states WHERE guid_hash = ?1",
                params![guid_hash],
                |row| {
                    Ok(ItemState {
                        guid_hash: row.get(0)?,
                        is_read: row.get::<_, i64>(1)? != 0,
                        is_starred: row.get::<_, i64>(2)? != 0,
                        read_later: row.get::<_, i64>(3)? != 0,
                        note: row.get(4)?,
                        updated_at: row.get(5)?,
                    })
                },
            )
            .optional()?;
        Ok(state.unwrap_or_else(|| ItemState::default_for(guid_hash)))
    }

    pub fn set_read(&self, guid_hash: &str, is_read: bool) -> Result<ItemState, DbError> {
        self.upsert_flag(guid_hash, "is_read", is_read)
    }

    pub fn toggle_read(&self, guid_hash: &str) -> Result<ItemState, DbError> {
        let current = self.get_item_state(guid_hash)?;
        self.set_read(guid_hash, !current.is_read)
    }

    pub fn set_starred(&self, guid_hash: &str, is_starred: bool) -> Result<ItemState, DbError> {
        self.upsert_flag(guid_hash, "is_starred", is_starred)
    }

    pub fn toggle_starred(&self, guid_hash: &str) -> Result<ItemState, DbError> {
        let current = self.get_item_state(guid_hash)?;
        self.set_starred(guid_hash, !current.is_starred)
    }

    pub fn set_read_later(&self, guid_hash: &str, read_later: bool) -> Result<ItemState, DbError> {
        self.upsert_flag(guid_hash, "read_later", read_later)
    }

    pub fn toggle_read_later(&self, guid_hash: &str) -> Result<ItemState, DbError> {
        let current = self.get_item_state(guid_hash)?;
        self.set_read_later(guid_hash, !current.read_later)
    }

    pub fn set_note(&self, guid_hash: &str, note: Option<&str>) -> Result<ItemState, DbError> {
        let ts = now_unix();
        self.conn.execute(
            r#"
            INSERT INTO item_states (guid_hash, note, updated_at)
            VALUES (?1, ?2, ?3)
            ON CONFLICT(guid_hash) DO UPDATE SET
                note = excluded.note,
                updated_at = excluded.updated_at
            "#,
            params![guid_hash, note, ts],
        )?;
        self.get_item_state(guid_hash)
    }

    fn upsert_flag(
        &self,
        guid_hash: &str,
        column: &str,
        value: bool,
    ) -> Result<ItemState, DbError> {
        let ts = now_unix();
        let flag = if value { 1i64 } else { 0i64 };
        let sql = format!(
            r#"
            INSERT INTO item_states (guid_hash, {column}, updated_at)
            VALUES (?1, ?2, ?3)
            ON CONFLICT(guid_hash) DO UPDATE SET
                {column} = excluded.{column},
                updated_at = excluded.updated_at
            "#
        );
        self.conn.execute(&sql, params![guid_hash, flag, ts])?;
        self.get_item_state(guid_hash)
    }

    pub fn add_rule(&self, new_rule: &NewFilterRule) -> Result<FilterRule, DbError> {
        validate_pattern(&new_rule.pattern, &new_rule.name)?;
        self.conn.execute(
            r#"
            INSERT INTO filter_rules (name, action, pattern, target_scope, tag_name, enabled)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6)
            "#,
            params![
                new_rule.name.trim(),
                new_rule.action.as_str(),
                new_rule.pattern.trim(),
                new_rule.target_scope.as_str(),
                new_rule.tag_name.as_deref().map(str::trim),
                if new_rule.enabled { 1i64 } else { 0i64 },
            ],
        )?;
        let id = self.conn.last_insert_rowid();
        self.get_rule(id)
    }

    pub fn get_rule(&self, id: i64) -> Result<FilterRule, DbError> {
        self.conn
            .query_row(
                "SELECT id, name, action, pattern, target_scope, tag_name, enabled FROM filter_rules WHERE id = ?1",
                params![id],
                row_to_rule,
            )
            .optional()?
            .ok_or(DbError::RuleNotFound(id))
    }

    pub fn list_rules(&self, enabled_only: bool) -> Result<Vec<FilterRule>, DbError> {
        let sql = if enabled_only {
            "SELECT id, name, action, pattern, target_scope, tag_name, enabled FROM filter_rules WHERE enabled = 1 ORDER BY id ASC"
        } else {
            "SELECT id, name, action, pattern, target_scope, tag_name, enabled FROM filter_rules ORDER BY id ASC"
        };
        let mut stmt = self.conn.prepare(sql)?;
        let rows = stmt.query_map([], row_to_rule)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn toggle_rule(&self, id: i64) -> Result<FilterRule, DbError> {
        let current = self.get_rule(id)?;
        let next = if current.enabled { 0i64 } else { 1i64 };
        self.conn.execute(
            "UPDATE filter_rules SET enabled = ?1 WHERE id = ?2",
            params![next, id],
        )?;
        self.get_rule(id)
    }

    pub fn delete_rule(&self, id: i64) -> Result<(), DbError> {
        let changed = self
            .conn
            .execute("DELETE FROM filter_rules WHERE id = ?1", params![id])?;
        if changed == 0 {
            return Err(DbError::RuleNotFound(id));
        }
        Ok(())
    }

    pub fn get_sync_state(&self, key: &str) -> Result<Option<String>, DbError> {
        let value = self
            .conn
            .query_row(
                "SELECT value FROM sync_state WHERE key = ?1",
                params![key],
                |row| row.get(0),
            )
            .optional()?;
        Ok(value)
    }

    pub fn set_sync_state(&self, key: &str, value: &str) -> Result<(), DbError> {
        self.conn.execute(
            r#"
            INSERT INTO sync_state (key, value) VALUES (?1, ?2)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            "#,
            params![key, value],
        )?;
        Ok(())
    }

    pub fn get_sync_cursor(&self) -> Result<(i64, Option<i64>), DbError> {
        let cursor = self
            .get_sync_state(SYNC_KEY_CURSOR)?
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let after_id = self
            .get_sync_state(SYNC_KEY_AFTER_ID)?
            .and_then(|s| s.parse::<i64>().ok());
        Ok((cursor, after_id))
    }

    pub fn set_sync_cursor(&self, cursor: i64, after_id: Option<i64>) -> Result<(), DbError> {
        self.set_sync_state(SYNC_KEY_CURSOR, &cursor.to_string())?;
        if let Some(id) = after_id {
            self.set_sync_state(SYNC_KEY_AFTER_ID, &id.to_string())?;
        }
        Ok(())
    }

    pub fn get_stats(&self) -> Result<LocalStats, DbError> {
        let total_items: i64 =
            self.conn
                .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))?;
        let unread_items: i64 = self.conn.query_row(
            r#"
            SELECT COUNT(*)
            FROM items i
            LEFT JOIN item_states st ON st.guid_hash = i.guid_hash
            WHERE COALESCE(st.is_read, 0) = 0
            "#,
            [],
            |r| r.get(0),
        )?;
        let starred_items: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM item_states WHERE is_starred = 1",
            [],
            |r| r.get(0),
        )?;
        let read_later_items: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM item_states WHERE read_later = 1",
            [],
            |r| r.get(0),
        )?;
        let rule_count: i64 =
            self.conn
                .query_row("SELECT COUNT(*) FROM filter_rules", [], |r| r.get(0))?;
        let enabled_rule_count: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM filter_rules WHERE enabled = 1",
            [],
            |r| r.get(0),
        )?;
        let (last_cursor, _) = self.get_sync_cursor()?;

        let mut stmt = self.conn.prepare(
            "SELECT COALESCE(source_type, 'unknown'), COUNT(*) FROM items GROUP BY COALESCE(source_type, 'unknown') ORDER BY 2 DESC",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
        let mut by_platform = Vec::new();
        for row in rows {
            by_platform.push(row?);
        }

        Ok(LocalStats {
            total_items,
            unread_items,
            starred_items,
            read_later_items,
            rule_count,
            enabled_rule_count,
            last_cursor,
            by_platform,
        })
    }
}

fn row_to_item_and_state(row: &Row<'_>) -> rusqlite::Result<(FeedItem, ItemState)> {
    let guid_hash: String = row.get(2)?;
    let item = FeedItem {
        id: row.get(0)?,
        source_id: row.get(1)?,
        guid_hash: guid_hash.clone(),
        canonical_url: row.get(3)?,
        title: row.get(4)?,
        author: row.get(5)?,
        summary: row.get(6)?,
        media_url: row.get(7)?,
        published_at: row.get(8)?,
        fetched_at: row.get(9)?,
        meta_json: row.get(10)?,
        source_type: row.get(11)?,
        source_name: row.get(12)?,
    };
    let state = ItemState {
        guid_hash,
        is_read: row.get::<_, i64>(13)? != 0,
        is_starred: row.get::<_, i64>(14)? != 0,
        read_later: row.get::<_, i64>(15)? != 0,
        note: row.get(16)?,
        updated_at: row.get(17)?,
    };
    Ok((item, state))
}

fn row_to_rule(row: &Row<'_>) -> rusqlite::Result<FilterRule> {
    let action_raw: String = row.get(2)?;
    let scope_raw: String = row.get(4)?;
    let action = FilterAction::from_str(&action_raw)
        .map_err(|e| rusqlite::Error::FromSqlConversionFailure(2, rusqlite::types::Type::Text, e.into()))?;
    let target_scope = FilterScope::from_str(&scope_raw)
        .map_err(|e| rusqlite::Error::FromSqlConversionFailure(4, rusqlite::types::Type::Text, e.into()))?;
    Ok(FilterRule {
        id: row.get(0)?,
        name: row.get(1)?,
        action,
        pattern: row.get(3)?,
        target_scope,
        tag_name: row.get(5)?,
        enabled: row.get::<_, i64>(6)? != 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_item(hash: &str, title: &str, source_type: &str) -> FeedItem {
        FeedItem {
            id: 0,
            source_id: 1,
            guid_hash: hash.into(),
            canonical_url: format!("https://example.com/{hash}"),
            title: title.into(),
            author: Some("Alice".into()),
            summary: Some("Summary".into()),
            media_url: None,
            published_at: 100,
            fetched_at: 200,
            meta_json: None,
            source_type: Some(source_type.into()),
            source_name: Some("Demo".into()),
        }
    }

    #[test]
    fn upsert_deduplicates_and_tracks_state() {
        let mut db = LocalDb::open_in_memory().unwrap();
        let a = sample_item("h1", "First Title", "rss");
        let b = sample_item("h2", "Video", "youtube");
        db.upsert_items(&[a, b]).unwrap();
        assert_eq!(db.get_stats().unwrap().total_items, 2);

        // Re-upsert same guid_hash updates in place without creating duplicates
        let updated = sample_item("h1", "Updated Title", "rss");
        db.upsert_items(&[updated]).unwrap();
        let stats = db.get_stats().unwrap();
        assert_eq!(stats.total_items, 2);
        assert_eq!(stats.unread_items, 2);

        let st = db.toggle_read("h1").unwrap();
        assert!(st.is_read);
        let st = db.toggle_starred("h1").unwrap();
        assert!(st.is_starred);
        let st = db.toggle_read_later("h2").unwrap();
        assert!(st.read_later);

        let unread = db
            .list_items_with_states(&ItemQuery {
                unread_only: true,
                platform: None,
                limit: None,
            })
            .unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!(unread[0].0.guid_hash, "h2");

        let yt_only = db
            .list_items_with_states(&ItemQuery {
                unread_only: false,
                platform: Some("youtube".into()),
                limit: None,
            })
            .unwrap();
        assert_eq!(yt_only.len(), 1);
    }

    #[test]
    fn rules_crud_and_cursor_persistence() {
        let db = LocalDb::open_in_memory().unwrap();
        let r = db
            .add_rule(&NewFilterRule {
                name: "rust-boost".into(),
                action: FilterAction::Boost,
                pattern: "rust".into(),
                target_scope: FilterScope::Title,
                tag_name: Some("15".into()),
                enabled: true,
            })
            .unwrap();
        assert!(r.enabled);
        let toggled = db.toggle_rule(r.id).unwrap();
        assert!(!toggled.enabled);
        assert_eq!(db.list_rules(true).unwrap().len(), 0);
        assert_eq!(db.list_rules(false).unwrap().len(), 1);

        db.set_sync_cursor(1700000500, Some(42)).unwrap();
        assert_eq!(db.get_sync_cursor().unwrap(), (1700000500, Some(42)));
    }
}
