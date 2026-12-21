//! FeedHub desktop core library.
//!
//! Designed so a future GTK4/libadwaita UI can depend directly on these modules
//! while `main.rs` serves as a headless CLI harness for verification.

pub mod db;
pub mod filter_engine;
pub mod models;
pub mod sync;

pub use db::{DbError, ItemQuery, LocalDb};
pub use filter_engine::{FilterEngine, FilterError};
pub use models::{
    FeedItem, FeedItemView, FilterAction, FilterEvaluation, FilterRule, FilterScope,
    HealthResponse, ItemState, LocalStats, NewFilterRule, Source, SourceType, SyncReport,
    SyncResponse,
};
pub use sync::{SyncClient, SyncError};
