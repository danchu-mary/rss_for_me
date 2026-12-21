//! Local filter engine supporting keyword & regex matching with
//! `exclude`, `include`, `tag`, and `boost` evaluation.

use regex::{Regex, RegexBuilder};
use thiserror::Error;

use crate::models::{
    FeedItem, FeedItemView, FilterAction, FilterEvaluation, FilterRule, FilterScope, ItemState,
};

pub const DEFAULT_BOOST_SCORE: i32 = 10;
pub const REGEX_PREFIX: &str = "re:";

#[derive(Debug, Error)]
pub enum FilterError {
    #[error("invalid regex in rule '{rule_name}': {source}")]
    InvalidRegex {
        rule_name: String,
        source: regex::Error,
    },
    #[error("filter pattern must not be empty")]
    EmptyPattern,
}

enum Matcher {
    Substring(String),
    Regex(Regex),
}

impl Matcher {
    fn is_match(&self, haystack: &str) -> bool {
        match self {
            Matcher::Substring(needle) => haystack.to_lowercase().contains(needle),
            Matcher::Regex(re) => re.is_match(haystack),
        }
    }
}

struct CompiledRule {
    rule: FilterRule,
    matcher: Matcher,
}

impl CompiledRule {
    fn matches_item(&self, item: &FeedItem) -> bool {
        match self.rule.target_scope {
            FilterScope::Title => self.matcher.is_match(&item.title),
            FilterScope::Author => item
                .author
                .as_deref()
                .map(|a| self.matcher.is_match(a))
                .unwrap_or(false),
            FilterScope::Source => {
                let source_name_hit = item
                    .source_name
                    .as_deref()
                    .map(|s| self.matcher.is_match(s))
                    .unwrap_or(false);
                let source_type_hit = item
                    .source_type
                    .as_deref()
                    .map(|s| self.matcher.is_match(s))
                    .unwrap_or(false);
                let url_hit = self.matcher.is_match(&item.canonical_url);
                source_name_hit || source_type_hit || url_hit
            }
            FilterScope::All => {
                if self.matcher.is_match(&item.title) {
                    return true;
                }
                if let Some(author) = item.author.as_deref() {
                    if self.matcher.is_match(author) {
                        return true;
                    }
                }
                if let Some(summary) = item.summary.as_deref() {
                    if self.matcher.is_match(summary) {
                        return true;
                    }
                }
                if let Some(source_name) = item.source_name.as_deref() {
                    if self.matcher.is_match(source_name) {
                        return true;
                    }
                }
                if let Some(source_type) = item.source_type.as_deref() {
                    if self.matcher.is_match(source_type) {
                        return true;
                    }
                }
                self.matcher.is_match(&item.canonical_url)
            }
        }
    }
}

pub fn validate_pattern(pattern: &str, rule_name: &str) -> Result<(), FilterError> {
    let _ = compile_matcher(pattern, rule_name)?;
    Ok(())
}

fn compile_matcher(pattern: &str, rule_name: &str) -> Result<Matcher, FilterError> {
    let trimmed = pattern.trim();
    if trimmed.is_empty() {
        return Err(FilterError::EmptyPattern);
    }

    if let Some(expr) = trimmed.strip_prefix(REGEX_PREFIX) {
        if expr.trim().is_empty() {
            return Err(FilterError::EmptyPattern);
        }
        let re = RegexBuilder::new(expr)
            .case_insensitive(true)
            .build()
            .map_err(|source| FilterError::InvalidRegex {
                rule_name: rule_name.to_string(),
                source,
            })?;
        Ok(Matcher::Regex(re))
    } else {
        Ok(Matcher::Substring(trimmed.to_lowercase()))
    }
}

/// Compiled filter engine ready for fast evaluation across synced items.
pub struct FilterEngine {
    rules: Vec<CompiledRule>,
}

impl FilterEngine {
    pub fn compile(rules: &[FilterRule]) -> Result<Self, FilterError> {
        let mut compiled = Vec::with_capacity(rules.len());
        for rule in rules {
            if !rule.enabled {
                continue;
            }
            let matcher = compile_matcher(&rule.pattern, &rule.name)?;
            compiled.push(CompiledRule {
                rule: rule.clone(),
                matcher,
            });
        }
        Ok(Self { rules: compiled })
    }

    pub fn evaluate(&self, item: &FeedItem) -> FilterEvaluation {
        let mut eval = FilterEvaluation::default();
        let mut matched_exclude = false;
        let mut matched_include = false;

        for cr in &self.rules {
            if !cr.matches_item(item) {
                continue;
            }
            eval.matched_rules.push(cr.rule.name.clone());
            match cr.rule.action {
                FilterAction::Exclude => {
                    matched_exclude = true;
                }
                FilterAction::Include => {
                    matched_include = true;
                }
                FilterAction::Tag => {
                    if let Some(tag) = cr
                        .rule
                        .tag_name
                        .as_deref()
                        .map(str::trim)
                        .filter(|t| !t.is_empty())
                    {
                        if !eval.tags.iter().any(|existing| existing == tag) {
                            eval.tags.push(tag.to_string());
                        }
                    }
                }
                FilterAction::Boost => {
                    let delta = cr
                        .rule
                        .tag_name
                        .as_deref()
                        .and_then(|s| s.trim().parse::<i32>().ok())
                        .unwrap_or(DEFAULT_BOOST_SCORE);
                    eval.score += delta;
                }
            }
        }

        eval.included = matched_include;
        // Explicit include rules override exclude rules.
        eval.excluded = matched_exclude && !matched_include;
        eval
    }

    pub fn apply(
        &self,
        items: Vec<(FeedItem, ItemState)>,
        include_excluded: bool,
    ) -> Vec<FeedItemView> {
        let mut views: Vec<FeedItemView> = items
            .into_iter()
            .filter_map(|(item, state)| {
                let filter = self.evaluate(&item);
                if filter.excluded && !include_excluded {
                    return None;
                }
                Some(FeedItemView {
                    item,
                    state,
                    filter,
                })
            })
            .collect();

        views.sort_by(|a, b| {
            b.filter
                .score
                .cmp(&a.filter.score)
                .then_with(|| b.item.published_at.cmp(&a.item.published_at))
                .then_with(|| b.item.fetched_at.cmp(&a.item.fetched_at))
        });

        views
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_item(title: &str, author: Option<&str>, source_name: Option<&str>) -> FeedItem {
        FeedItem {
            id: 1,
            source_id: 1,
            guid_hash: "abc".into(),
            canonical_url: "https://example.com/post".into(),
            title: title.into(),
            author: author.map(Into::into),
            summary: Some("Deep dive into systems programming".into()),
            media_url: None,
            published_at: 1000,
            fetched_at: 1000,
            meta_json: None,
            source_type: Some("rss".into()),
            source_name: source_name.map(Into::into),
        }
    }

    fn rule(
        id: i64,
        name: &str,
        action: FilterAction,
        pattern: &str,
        target_scope: FilterScope,
        tag_name: Option<&str>,
    ) -> FilterRule {
        FilterRule {
            id,
            name: name.into(),
            action,
            pattern: pattern.into(),
            target_scope,
            tag_name: tag_name.map(Into::into),
            enabled: true,
        }
    }

    #[test]
    fn exclude_include_tag_boost_evaluation() {
        let rules = vec![
            rule(1, "mute-crypto", FilterAction::Exclude, "crypto", FilterScope::Title, None),
            rule(2, "keep-rust", FilterAction::Include, "re:\\brust\\b", FilterScope::Title, None),
            rule(3, "tag-systems", FilterAction::Tag, "systems", FilterScope::All, Some("systems")),
            rule(4, "boost-rust", FilterAction::Boost, "rust", FilterScope::Title, Some("25")),
            rule(5, "mute-author", FilterAction::Exclude, "spammer", FilterScope::Author, None),
        ];
        let engine = FilterEngine::compile(&rules).unwrap();

        let excluded = engine.evaluate(&sample_item("Crypto news today", Some("Alice"), None));
        assert!(excluded.excluded);
        assert!(!excluded.included);

        let rescued = engine.evaluate(&sample_item("Rust and crypto security", Some("Alice"), None));
        assert!(!rescued.excluded);
        assert!(rescued.included);
        assert_eq!(rescued.score, 25);
        assert_eq!(rescued.tags, vec!["systems"]);

        let author_muted = engine.evaluate(&sample_item("Normal post", Some("Spammer"), None));
        assert!(author_muted.excluded);
    }

    #[test]
    fn invalid_regex_fails_validation() {
        let err = validate_pattern("re:[unclosed", "bad").unwrap_err();
        assert!(err.to_string().contains("bad"));
    }
}
