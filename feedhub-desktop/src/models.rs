//! Core domain models shared across SQLite storage, sync client, filter engine, and CLI/UI.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceType {
    Rss,
    Youtube,
    Reddit,
    XBridge,
}

impl SourceType {
    pub fn as_str(&self) -> &'static str {
        match self {
            SourceType::Rss => "rss",
            SourceType::Youtube => "youtube",
            SourceType::Reddit => "reddit",
            SourceType::XBridge => "x_bridge",
        }
    }
}

impl fmt::Display for SourceType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SourceType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "rss" => Ok(SourceType::Rss),
            "youtube" | "yt" => Ok(SourceType::Youtube),
            "reddit" => Ok(SourceType::Reddit),
            "x_bridge" | "xbridge" | "x" => Ok(SourceType::XBridge),
            other => Err(format!(
                "unsupported platform '{other}' (expected: rss, youtube, reddit, x_bridge)"
            )),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Source {
    pub id: i64,
    #[serde(rename = "type")]
    pub source_type: String,
    pub name: String,
    pub url: String,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub poll_interval_sec: i64,
    pub last_polled_at: Option<i64>,
    pub error_count: i64,
    pub last_error: Option<String>,
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeedItem {
    #[serde(default)]
    pub id: i64,
    pub source_id: i64,
    pub guid_hash: String,
    pub canonical_url: String,
    pub title: String,
    pub author: Option<String>,
    pub summary: Option<String>,
    pub media_url: Option<String>,
    pub published_at: i64,
    pub fetched_at: i64,
    pub meta_json: Option<String>,
    #[serde(default)]
    pub source_type: Option<String>,
    #[serde(default)]
    pub source_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ItemState {
    pub guid_hash: String,
    pub is_read: bool,
    pub is_starred: bool,
    pub read_later: bool,
    pub note: Option<String>,
    pub updated_at: i64,
}

impl ItemState {
    pub fn default_for(guid_hash: impl Into<String>) -> Self {
        Self {
            guid_hash: guid_hash.into(),
            is_read: false,
            is_starred: false,
            read_later: false,
            note: None,
            updated_at: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilterAction {
    Include,
    Exclude,
    Tag,
    Boost,
}

impl FilterAction {
    pub fn as_str(&self) -> &'static str {
        match self {
            FilterAction::Include => "include",
            FilterAction::Exclude => "exclude",
            FilterAction::Tag => "tag",
            FilterAction::Boost => "boost",
        }
    }
}

impl fmt::Display for FilterAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for FilterAction {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "include" => Ok(FilterAction::Include),
            "exclude" => Ok(FilterAction::Exclude),
            "tag" => Ok(FilterAction::Tag),
            "boost" => Ok(FilterAction::Boost),
            other => Err(format!(
                "invalid filter action '{other}' (expected: include, exclude, tag, boost)"
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilterScope {
    All,
    Title,
    Author,
    Source,
}

impl FilterScope {
    pub fn as_str(&self) -> &'static str {
        match self {
            FilterScope::All => "all",
            FilterScope::Title => "title",
            FilterScope::Author => "author",
            FilterScope::Source => "source",
        }
    }
}

impl fmt::Display for FilterScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for FilterScope {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "all" => Ok(FilterScope::All),
            "title" => Ok(FilterScope::Title),
            "author" => Ok(FilterScope::Author),
            "source" => Ok(FilterScope::Source),
            other => Err(format!(
                "invalid target scope '{other}' (expected: all, title, author, source)"
            )),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FilterRule {
    pub id: i64,
    pub name: String,
    pub action: FilterAction,
    pub pattern: String,
    pub target_scope: FilterScope,
    pub tag_name: Option<String>,
    pub enabled: bool,
}

#[derive(Debug, Clone)]
pub struct NewFilterRule {
    pub name: String,
    pub action: FilterAction,
    pub pattern: String,
    pub target_scope: FilterScope,
    pub tag_name: Option<String>,
    pub enabled: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FilterEvaluation {
    pub excluded: bool,
    pub included: bool,
    pub tags: Vec<String>,
    pub score: i32,
    pub matched_rules: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeedItemView {
    pub item: FeedItem,
    pub state: ItemState,
    pub filter: FilterEvaluation,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub db_size_mb: f64,
    pub last_polled_at: Option<i64>,
    pub source_error_count: i64,
    pub total_items: i64,
    pub retention_days: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncResponse {
    pub items: Vec<FeedItem>,
    pub next_cursor: i64,
    #[serde(default)]
    pub next_after_id: Option<i64>,
    pub has_more: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncReport {
    pub pages: usize,
    pub fetched_items: usize,
    pub upserted_items: usize,
    pub cursor: i64,
    pub after_id: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalStats {
    pub total_items: i64,
    pub unread_items: i64,
    pub starred_items: i64,
    pub read_later_items: i64,
    pub rule_count: i64,
    pub enabled_rule_count: i64,
    pub last_cursor: i64,
    pub by_platform: Vec<(String, i64)>,
}
