//! HTTP sync client calling collector-worker with Bearer authentication.

use std::time::Duration;

use reqwest::blocking::Client;
use reqwest::header::{AUTHORIZATION, HeaderValue};
use thiserror::Error;

use crate::db::{DbError, LocalDb};
use crate::models::{HealthResponse, Source, SyncReport, SyncResponse};

#[derive(Debug, Error)]
pub enum SyncError {
    #[error("API URL must not be empty")]
    EmptyUrl,
    #[error("API token must not be empty")]
    EmptyToken,
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("server returned HTTP {status}: {body}")]
    ServerStatus { status: u16, body: String },
    #[error("database error: {0}")]
    Db(#[from] DbError),
    #[error("sync pagination stalled at cursor {cursor} (after_id={after_id:?})")]
    StalledCursor { cursor: i64, after_id: Option<i64> },
}

pub struct SyncClient {
    http: Client,
    base_url: String,
    api_token: String,
}

impl SyncClient {
    pub fn new(base_url: impl Into<String>, api_token: impl Into<String>) -> Result<Self, SyncError> {
        let raw_url = base_url.into();
        let trimmed_url = raw_url.trim().trim_end_matches('/').to_string();
        if trimmed_url.is_empty() {
            return Err(SyncError::EmptyUrl);
        }
        let raw_token = api_token.into();
        let trimmed_token = raw_token.trim().to_string();
        if trimmed_token.is_empty() {
            return Err(SyncError::EmptyToken);
        }

        let http = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()?;

        Ok(Self {
            http,
            base_url: trimmed_url,
            api_token: trimmed_token,
        })
    }

    fn auth_header(&self) -> HeaderValue {
        HeaderValue::from_str(&format!("Bearer {}", self.api_token))
            .unwrap_or_else(|_| HeaderValue::from_static(""))
    }

    fn get_json<T: serde::de::DeserializeOwned>(&self, url: &str) -> Result<T, SyncError> {
        let resp = self
            .http
            .get(url)
            .header(AUTHORIZATION, self.auth_header())
            .send()?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().unwrap_or_default();
            return Err(SyncError::ServerStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json::<T>()?)
    }

    pub fn health(&self) -> Result<HealthResponse, SyncError> {
        let url = format!("{}/health", self.base_url);
        self.get_json(&url)
    }

    pub fn sources(&self) -> Result<Vec<Source>, SyncError> {
        let url = format!("{}/sources", self.base_url);
        self.get_json(&url)
    }

    pub fn fetch_items_page(
        &self,
        since: i64,
        after_id: Option<i64>,
        limit: usize,
    ) -> Result<SyncResponse, SyncError> {
        let bounded = limit.clamp(1, 500);
        let url = match after_id {
            Some(id) => format!(
                "{}/sync/items?since={since}&after_id={id}&limit={bounded}",
                self.base_url
            ),
            None => format!("{}/sync/items?since={since}&limit={bounded}", self.base_url),
        };
        self.get_json(&url)
    }

    /// Incrementally pull all new items from the server and persist cursors page-by-page.
    pub fn sync_all(&self, db: &mut LocalDb, page_limit: usize) -> Result<SyncReport, SyncError> {
        let (mut cursor, mut after_id) = db.get_sync_cursor()?;
        let mut pages = 0usize;
        let mut fetched_items = 0usize;
        let mut upserted_items = 0usize;

        loop {
            let page = self.fetch_items_page(cursor, after_id, page_limit)?;
            pages += 1;
            let page_count = page.items.len();
            fetched_items += page_count;

            if !page.items.is_empty() {
                upserted_items += db.upsert_items(&page.items)?;
            }

            let next_cursor = page.next_cursor;
            let next_after_id = page.next_after_id;

            if page.has_more && next_cursor == cursor && next_after_id == after_id {
                return Err(SyncError::StalledCursor {
                    cursor,
                    after_id,
                });
            }

            cursor = next_cursor;
            after_id = next_after_id;
            db.set_sync_cursor(cursor, after_id)?;

            if !page.has_more || page_count == 0 {
                break;
            }
        }

        Ok(SyncReport {
            pages,
            fetched_items,
            upserted_items,
            cursor,
            after_id,
        })
    }
}
