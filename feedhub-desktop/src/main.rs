//! Headless CLI harness verifying feedhub-desktop core modules without a GUI.

use std::path::PathBuf;
use std::process::ExitCode;

use chrono::{DateTime, Utc};
use clap::{Parser, Subcommand};

use feedhub_desktop::{
    FilterAction, FilterEngine, FilterScope, ItemQuery, LocalDb, NewFilterRule, SourceType,
    SyncClient,
};

#[derive(Debug, Parser)]
#[command(
    name = "feedhub-desktop",
    version,
    about = "FeedHub Rust core CLI (verification harness)"
)]
struct Cli {
    /// Collector worker base URL (env: FEEDHUB_API_URL)
    #[arg(long, env = "FEEDHUB_API_URL", global = true)]
    url: Option<String>,

    /// Bearer API token (env: FEEDHUB_API_TOKEN)
    #[arg(long, env = "FEEDHUB_API_TOKEN", global = true)]
    token: Option<String>,

    /// Path to local SQLite DB (env: FEEDHUB_DB_PATH)
    #[arg(long, env = "FEEDHUB_DB_PATH", default_value = "data/local.db", global = true)]
    db: PathBuf,

    /// Emit JSON output
    #[arg(long, global = true)]
    json: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Check collector-worker /health
    Health,
    /// List registered sources on collector-worker
    Sources,
    /// Run incremental sync from collector-worker into local.db
    Sync {
        #[arg(long, default_value_t = 200)]
        limit: usize,
    },
    /// List locally synced items with filter engine applied
    List {
        #[arg(long)]
        unread: bool,
        #[arg(long)]
        platform: Option<SourceType>,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        /// Include items excluded by filter rules
        #[arg(long)]
        all: bool,
    },
    /// Show local SQLite statistics
    Stats,
    /// Manage local filter rules
    Rule {
        #[command(subcommand)]
        action: RuleCommands,
    },
}

#[derive(Debug, Subcommand)]
enum RuleCommands {
    /// Add a new filter rule
    Add {
        #[arg(long)]
        name: String,
        #[arg(long)]
        action: FilterAction,
        #[arg(long)]
        pattern: String,
        #[arg(long, default_value = "all")]
        scope: FilterScope,
        #[arg(long)]
        tag: Option<String>,
        /// Treat pattern as regular expression (prefixes `re:` automatically)
        #[arg(long)]
        regex: bool,
    },
    /// List all local filter rules
    List,
    /// Toggle a filter rule enabled/disabled by ID
    Toggle { id: i64 },
}

fn format_ts(ts: i64) -> String {
    DateTime::<Utc>::from_timestamp(ts, 0)
        .map(|dt| dt.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_else(|| ts.to_string())
}

fn build_client(cli: &Cli) -> Result<SyncClient, String> {
    let url = cli
        .url
        .as_deref()
        .ok_or_else(|| "missing --url or FEEDHUB_API_URL".to_string())?;
    let token = cli
        .token
        .as_deref()
        .ok_or_else(|| "missing --token or FEEDHUB_API_TOKEN".to_string())?;
    SyncClient::new(url, token).map_err(|e| e.to_string())
}

fn run(cli: Cli) -> Result<(), String> {
    match &cli.command {
        Commands::Health => {
            let client = build_client(&cli)?;
            let health = client.health().map_err(|e| e.to_string())?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&health).unwrap());
            } else {
                println!("status:             {}", health.status);
                println!("db_size_mb:         {:.4}", health.db_size_mb);
                println!(
                    "last_polled_at:     {}",
                    health
                        .last_polled_at
                        .map(format_ts)
                        .unwrap_or_else(|| "never".into())
                );
                println!("source_error_count: {}", health.source_error_count);
                println!("total_items:        {}", health.total_items);
                println!("retention_days:     {}", health.retention_days);
            }
        }
        Commands::Sources => {
            let client = build_client(&cli)?;
            let sources = client.sources().map_err(|e| e.to_string())?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&sources).unwrap());
            } else if sources.is_empty() {
                println!("No sources registered.");
            } else {
                for s in sources {
                    let state = if s.enabled { "on" } else { "off" };
                    let polled = s
                        .last_polled_at
                        .map(format_ts)
                        .unwrap_or_else(|| "never".into());
                    println!(
                        "#{} [{}] ({}) {} | errors={} | last_poll={} | {}",
                        s.id, s.source_type, state, s.name, s.error_count, polled, s.url
                    );
                    if let Some(err) = s.last_error {
                        println!("    last_error: {err}");
                    }
                }
            }
        }
        Commands::Sync { limit } => {
            let client = build_client(&cli)?;
            let mut db = LocalDb::open(&cli.db).map_err(|e| e.to_string())?;
            let report = client.sync_all(&mut db, *limit).map_err(|e| e.to_string())?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&report).unwrap());
            } else {
                println!(
                    "Synced {} pages | fetched={} upserted={} | cursor={} after_id={:?}",
                    report.pages, report.fetched_items, report.upserted_items, report.cursor, report.after_id
                );
            }
        }
        Commands::List {
            unread,
            platform,
            limit,
            all,
        } => {
            let db = LocalDb::open(&cli.db).map_err(|e| e.to_string())?;
            let rules = db.list_rules(true).map_err(|e| e.to_string())?;
            let engine = FilterEngine::compile(&rules).map_err(|e| e.to_string())?;
            let raw_items = db
                .list_items_with_states(&ItemQuery {
                    unread_only: *unread,
                    platform: platform.map(|p| p.as_str().to_string()),
                    limit: None,
                })
                .map_err(|e| e.to_string())?;
            let mut views = engine.apply(raw_items, *all);
            views.truncate(*limit);

            if cli.json {
                println!("{}", serde_json::to_string_pretty(&views).unwrap());
            } else if views.is_empty() {
                println!("No items matched.");
            } else {
                for v in views {
                    let read_mark = if v.state.is_read { " " } else { "*" };
                    let star_mark = if v.state.is_starred { "★" } else { " " };
                    let excl_mark = if v.filter.excluded { " [EXCLUDED]" } else { "" };
                    let plat = v.item.source_type.as_deref().unwrap_or("unknown");
                    let tags = if v.filter.tags.is_empty() {
                        String::new()
                    } else {
                        format!(" #{}", v.filter.tags.join(" #"))
                    };
                    println!(
                        "{read_mark}{star_mark} [{plat}] (score={}) {}{excl_mark}{tags}",
                        v.filter.score, v.item.title
                    );
                    println!(
                        "   {} | {}",
                        format_ts(v.item.published_at),
                        v.item.canonical_url
                    );
                }
            }
        }
        Commands::Stats => {
            let db = LocalDb::open(&cli.db).map_err(|e| e.to_string())?;
            let stats = db.get_stats().map_err(|e| e.to_string())?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&stats).unwrap());
            } else {
                println!("total_items:        {}", stats.total_items);
                println!("unread_items:       {}", stats.unread_items);
                println!("starred_items:      {}", stats.starred_items);
                println!("read_later_items:   {}", stats.read_later_items);
                println!(
                    "filter_rules:       {} ({} enabled)",
                    stats.rule_count, stats.enabled_rule_count
                );
                println!("last_cursor:        {}", stats.last_cursor);
                if !stats.by_platform.is_empty() {
                    println!("by_platform:");
                    for (plat, count) in stats.by_platform {
                        println!("  {plat}: {count}");
                    }
                }
            }
        }
        Commands::Rule { action } => {
            let db = LocalDb::open(&cli.db).map_err(|e| e.to_string())?;
            match action {
                RuleCommands::Add {
                    name,
                    action,
                    pattern,
                    scope,
                    tag,
                    regex,
                } => {
                    let stored_pattern = if *regex && !pattern.trim_start().starts_with("re:") {
                        format!("re:{pattern}")
                    } else {
                        pattern.clone()
                    };
                    let created = db
                        .add_rule(&NewFilterRule {
                            name: name.clone(),
                            action: *action,
                            pattern: stored_pattern,
                            target_scope: *scope,
                            tag_name: tag.clone(),
                            enabled: true,
                        })
                        .map_err(|e| e.to_string())?;
                    if cli.json {
                        println!("{}", serde_json::to_string_pretty(&created).unwrap());
                    } else {
                        println!(
                            "Added rule #{} '{}' ({}, scope={}, pattern={})",
                            created.id, created.name, created.action, created.target_scope, created.pattern
                        );
                    }
                }
                RuleCommands::List => {
                    let rules = db.list_rules(false).map_err(|e| e.to_string())?;
                    if cli.json {
                        println!("{}", serde_json::to_string_pretty(&rules).unwrap());
                    } else if rules.is_empty() {
                        println!("No filter rules configured.");
                    } else {
                        for r in rules {
                            let state = if r.enabled { "on" } else { "off" };
                            let extra = r
                                .tag_name
                                .as_deref()
                                .map(|t| format!(" tag/weight={t}"))
                                .unwrap_or_default();
                            println!(
                                "#{} [{state}] {} | action={} scope={} pattern='{}'{extra}",
                                r.id, r.name, r.action, r.target_scope, r.pattern
                            );
                        }
                    }
                }
                RuleCommands::Toggle { id } => {
                    let updated = db.toggle_rule(*id).map_err(|e| e.to_string())?;
                    if cli.json {
                        println!("{}", serde_json::to_string_pretty(&updated).unwrap());
                    } else {
                        println!(
                            "Rule #{} '{}' is now {}",
                            updated.id,
                            updated.name,
                            if updated.enabled { "enabled" } else { "disabled" }
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    dotenvy::dotenv().ok();
    let cli = Cli::parse();
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}
