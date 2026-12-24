//! FxTwitter (FxEmbed) fetcher: public JSON API, no X account required.
//!
//! All endpoints are plain GETs against `api.fxtwitter.com` (or a
//! self-hosted compatible instance). Raw responses are stored behind an
//! envelope (`{"_xflow":{"fetcher":"fxtwitter"},"status":{...}}`) so the
//! media/link/quote extractors can route by fetcher without a schema
//! migration; x_web rows keep their GraphQL shape.

use crate::config::AppConfig;
use crate::models::{Source, SourceType, Tweet, TweetComment};
use chrono::{DateTime, TimeZone, Utc};
use serde_json::Value;
use sqlx::PgPool;
use std::collections::HashSet;
use std::time::Duration;

use super::media;
use super::{is_spam, parse_x_datetime, validate_fxtwitter_tweet_id};

const MAX_RETRIES: usize = 4;
/// Retry waits sized to ride out the FxTwitter edge fleet's wave-shaped
/// outages (minutes of degradation, then recovery): 5s, 30s, 60s. After
/// the last failure the request gives up and the source simply waits for
/// the next poll cycle — data is picked up then, deduped by primary key.
const RETRY_DELAYS_MS: [u64; 3] = [5_000, 30_000, 60_000];
/// Test builds shrink the waits so retry tests stay fast while exercising
/// the same attempt-count logic.
const RETRY_DELAYS_MS_TEST: [u64; 3] = [10, 20, 30];

pub struct FxTwitterFetcher {
    config: AppConfig,
    client: reqwest::Client,
    base_url: String,
}

impl FxTwitterFetcher {
    fn retry_delay_ms() -> &'static [u64] {
        if cfg!(test) {
            &RETRY_DELAYS_MS_TEST
        } else {
            &RETRY_DELAYS_MS
        }
    }

    pub async fn new(config: &AppConfig, _pool: &PgPool) -> anyhow::Result<Self> {
        // The public instance sits behind Cloudflare, which rejects requests
        // without a User-Agent (HTTP 401); reqwest sends none by default.
        let client = reqwest::Client::builder()
            .user_agent("xflow/0.1 (+https://github.com/leilinen/xflow)")
            .timeout(Duration::from_secs(
                config.fetch.fxtwitter.timeout_seconds.max(1),
            ))
            .build()?;
        Ok(Self {
            base_url: config
                .fetch
                .fxtwitter
                .base_url
                .trim_end_matches('/')
                .to_string(),
            config: config.clone(),
            client,
        })
    }

    /// GET a JSON document with bounded retries on 429/5xx/network errors.
    /// GET a JSON document with bounded retries on 429/5xx/network errors
    /// and on 404s that carry no API message. The FxTwitter edge fleet
    /// intermittently returns bare 404s (no "message" field) for accounts
    /// that exist — a spurious "not found" from one edge node — while the
    /// documented `{"code":404,"message":"User not found"}` shape is only
    /// produced for accounts that genuinely do not exist. Bare 404s retry
    /// like 5xx; message-carrying 404s fail immediately so `/add`
    /// validation stays authoritative.
    async fn get_json(&self, path: &str) -> anyhow::Result<Value> {
        let url = format!("{}{}", self.base_url, path);
        let mut attempt = 0usize;
        loop {
            let result = self.client.get(&url).send().await;
            match result {
                Ok(response) => {
                    let status = response.status();
                    if !status.is_success() {
                        // Surface the API's message when present ({"code",
                        // "message"}); spurious 404 bodies carry only "code".
                        let body = response.text().await.unwrap_or_default();
                        let body_value: Option<Value> = serde_json::from_str(&body).ok();
                        let message = body_value
                            .as_ref()
                            .and_then(|v| v.get("message"))
                            .and_then(Value::as_str)
                            .map(str::to_string);
                        let spurious_404 = status.as_u16() == 404 && message.is_none();
                        if (spurious_404
                            || status == reqwest::StatusCode::TOO_MANY_REQUESTS
                            || status.is_server_error())
                            && attempt + 1 < MAX_RETRIES
                        {
                            tracing::debug!(
                                status = %status,
                                path,
                                spurious_404,
                                "fxtwitter retryable status"
                            );
                            attempt += 1;
                            tokio::time::sleep(Duration::from_millis(
                                Self::retry_delay_ms()[attempt - 1],
                            ))
                            .await;
                            continue;
                        }
                        return match (status.as_u16(), message) {
                            (404, Some(message)) => Err(anyhow::anyhow!(
                                "FxTwitter request failed for {path}: {message}"
                            )),
                            (404, None) => Err(anyhow::anyhow!(
                                "FxTwitter request failed for {path}: not found (HTTP 404)"
                            )),
                            _ => Err(anyhow::anyhow!(
                                "FxTwitter request failed for {path}: HTTP {status}"
                            )),
                        };
                    }
                    let value: Value = response.json().await.map_err(|err| {
                        anyhow::anyhow!("FxTwitter returned invalid JSON for {path}: {err}")
                    })?;
                    let code = value.get("code").and_then(Value::as_i64);
                    if let Some(code) = code {
                        if code != 200 {
                            let message = value
                                .get("message")
                                .and_then(Value::as_str)
                                .unwrap_or("no message");
                            return Err(anyhow::anyhow!(
                                "FxTwitter request failed for {path}: code {code}: {message}"
                            ));
                        }
                    }
                    return Ok(value);
                }
                Err(err) => {
                    if attempt + 1 < MAX_RETRIES {
                        tracing::debug!(error = %err, path, "fxtwitter network error, retrying");
                        attempt += 1;
                        tokio::time::sleep(Duration::from_millis(
                            Self::retry_delay_ms()[attempt - 1],
                        ))
                        .await;
                        continue;
                    }
                    return Err(anyhow::anyhow!(
                        "FxTwitter request failed for {path}: {err}"
                    ));
                }
            }
        }
    }

    async fn fetch_profile_statuses(
        &self,
        handle: &str,
        count: usize,
    ) -> anyhow::Result<Vec<Value>> {
        // with_replies=1 routes the request through the UserTweetsAndReplies
        // query; the plain timeline endpoint has been returning fleet-wide
        // HTTP 500 since 2026-12-10 (upstream issue FixTweet/FxTwitter#2850).
        // xflow never filtered replies from timelines, so the wider result
        // set matches existing behavior.
        let path = format!("/2/profile/{handle}/statuses?count={count}&with_replies=1");
        let value = self.get_json(&path).await?;
        Ok(value
            .get("results")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }

    async fn fetch_user(&self, handle: &str) -> anyhow::Result<FxUser> {
        let value = self.get_json(&format!("/2/profile/{handle}")).await?;
        parse_user(&value).ok_or_else(|| anyhow::anyhow!("X user @{handle} was not found"))
    }

    async fn fetch_statuses_by_cursor(
        &self,
        handle: &str,
        cursor: Option<&str>,
    ) -> anyhow::Result<(Vec<Value>, Option<String>)> {
        let path = match cursor {
            Some(cursor) => format!(
                "/2/profile/{handle}/statuses?count=100&with_replies=1&cursor={}",
                urlencode(cursor)
            ),
            // See fetch_profile_statuses for why with_replies=1 is set.
            None => format!("/2/profile/{handle}/statuses?count=100&with_replies=1"),
        };
        let value = self.get_json(&path).await?;
        let results = value
            .get("results")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let bottom = value
            .pointer("/cursor/bottom")
            .and_then(Value::as_str)
            .map(String::from);
        Ok((results, bottom))
    }
}

fn urlencode(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Parsed profile identity. `username`/`name`/`id` are read by tests;
/// production only needs the existence probe.
#[derive(Debug, Clone)]
struct FxUser {
    #[allow(dead_code)]
    id: String,
    #[allow(dead_code)]
    username: String,
    #[allow(dead_code)]
    name: String,
}

fn parse_user(value: &Value) -> Option<FxUser> {
    let user = value.get("user")?;
    let username = user.get("screen_name").and_then(Value::as_str)?;
    if username.is_empty() {
        return None;
    }
    Some(FxUser {
        id: user
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        username: username.to_string(),
        name: user
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or(username)
            .to_string(),
    })
}

/// Map one FxTwitter status object to a Tweet.
///
/// Reposts keep the x_web convention: the row's author is the reposter
/// (`reposted_by`) and the text gains the `RT @original: ` prefix, so
/// channel cards always explain where a third-party tweet came from. The
/// raw payload keeps the original author untouched.
fn status_to_tweet(status: &Value, source: &Source) -> Option<Tweet> {
    if status.get("type").and_then(Value::as_str) == Some("tombstone") {
        return None;
    }
    let tweet_id = status.get("id").and_then(Value::as_str)?.to_string();
    if tweet_id.is_empty() {
        return None;
    }
    let original_username = status
        .pointer("/author/screen_name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let original_name = status
        .pointer("/author/name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let original_text = status
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();

    let (author_username, author_name, text) = match status.get("reposted_by") {
        Some(reposted_by) if !reposted_by.is_null() => {
            let reposter = reposted_by
                .get("screen_name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let reposter_name = reposted_by
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            (
                reposter.to_string(),
                reposter_name.to_string(),
                format!("RT @{original_username}: {original_text}"),
            )
        }
        _ => (original_username.clone(), original_name, original_text),
    };

    let created_at = status
        .get("created_at")
        .and_then(Value::as_str)
        .and_then(parse_x_datetime)
        .or_else(|| {
            status
                .get("created_timestamp")
                .and_then(Value::as_i64)
                .and_then(|ts| Utc.timestamp_opt(ts, 0).single())
        })
        .unwrap_or_else(Utc::now);

    Some(Tweet {
        tweet_id,
        source_type: source.source_type.clone(),
        source_value: source.value.clone(),
        author_username,
        author_name,
        text,
        url: status
            .get("url")
            .and_then(Value::as_str)
            .map(String::from)
            .unwrap_or_else(|| {
                format!(
                    "https://x.com/{original_username}/status/{}",
                    status.get("id").and_then(Value::as_str).unwrap_or_default()
                )
            }),
        created_at,
        fetched_at: Utc::now(),
        raw: serde_json::json!({
            "_xflow": {"fetcher": "fxtwitter"},
            "status": status
        }),
    })
}

/// True when the status is a reply to another tweet.
///
/// Timeline polling uses `with_replies=1` (upstream #2850 workaround), so
/// the stream includes the account's replies; those are dropped here and
/// not delivered to Telegram. Single-tweet fetches (share) and comment
/// views are unaffected — they address a known id directly.
fn is_reply_status(status: &Value) -> bool {
    status
        .get("replying_to")
        .map(|r| !r.is_null())
        .unwrap_or(false)
}

/// True when the timeline entry belongs to the polled account itself:
/// the author is the source handle, or the entry is a repost BY the
/// source handle (mapped author = reposter).
///
/// `with_replies=1` walks conversation threads, so it also returns
/// standalone tweets from OTHER users that the account replied to. Those
/// parents carry no `replying_to` marker, so an author check is the only
/// reliable way to keep the timeline scoped to the source.
fn belongs_to_source(status: &Value, handle: &str) -> bool {
    let lower_handle = handle.to_ascii_lowercase();
    if let Some(author) = status
        .pointer("/author/screen_name")
        .and_then(Value::as_str)
    {
        if author.eq_ignore_ascii_case(&lower_handle) {
            return true;
        }
    }
    match status.get("reposted_by") {
        Some(reposted_by) if !reposted_by.is_null() => reposted_by
            .get("screen_name")
            .and_then(Value::as_str)
            .map(|reposter| reposter.eq_ignore_ascii_case(&lower_handle))
            .unwrap_or(false),
        _ => false,
    }
}

fn statuses_to_tweets(statuses: &[Value], source: &Source) -> Vec<Tweet> {
    let handle = source.value.trim_start_matches('@');
    let mut seen = HashSet::new();
    let mut tweets = Vec::new();
    for status in statuses {
        // Replies are fetched only as a side effect of the with_replies=1
        // workaround; they are not delivered.
        if is_reply_status(status) {
            continue;
        }
        // Conversation threads also include the OTHER side of each reply:
        // standalone parent tweets authored by strangers. Only the polled
        // account's own tweets and reposts are delivered.
        if !belongs_to_source(status, handle) {
            continue;
        }
        if let Some(tweet) = status_to_tweet(status, source) {
            if seen.insert(tweet.tweet_id.clone()) {
                tweets.push(tweet);
            }
        }
    }
    tweets
}

/// Map a /2/status/{id} response to the focal tweet.
///
/// The returned status must expose the requested id exactly, mirroring
/// `parse_focal_tweet` for x_web.
fn focal_status_to_tweet(value: &Value, tweet_id: &str) -> anyhow::Result<Tweet> {
    let status = value
        .get("status")
        .ok_or_else(|| anyhow::anyhow!("FxTwitter response did not contain status {tweet_id}"))?;
    if status.get("type").and_then(Value::as_str) == Some("tombstone") {
        let reason = status
            .get("reason")
            .and_then(Value::as_str)
            .unwrap_or("unknown reason");
        return Err(anyhow::anyhow!(
            "FxTwitter tweet {tweet_id} is unavailable: {reason}"
        ));
    }
    let status_id = status.get("id").and_then(Value::as_str).unwrap_or("");
    if status_id != tweet_id {
        return Err(anyhow::anyhow!(
            "FxTwitter response did not contain status {tweet_id}"
        ));
    }
    let source = Source {
        source_type: SourceType::Account,
        value: status
            .pointer("/author/screen_name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        label: None,
        limit: None,
    };
    status_to_tweet(status, &source)
        .ok_or_else(|| anyhow::anyhow!("FxTwitter status {tweet_id} could not be parsed"))
}

/// Map a /2/conversation/{id} response to direct replies of `tweet_id`.
fn replies_to_comments(value: &Value, tweet_id: &str) -> Vec<TweetComment> {
    let mut comments = Vec::new();
    let Some(replies) = value.get("replies").and_then(Value::as_array) else {
        return comments;
    };
    let mut seen = HashSet::new();
    for reply in replies {
        if reply.get("type").and_then(Value::as_str) == Some("tombstone") {
            continue;
        }
        // Only direct replies to the focal tweet.
        let parent_id = reply
            .pointer("/replying_to/status")
            .and_then(Value::as_str)
            .unwrap_or("");
        if parent_id != tweet_id {
            continue;
        }
        let Some(comment_id) = reply.get("id").and_then(Value::as_str) else {
            continue;
        };
        let text = reply
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let created_at = reply
            .get("created_at")
            .and_then(Value::as_str)
            .and_then(parse_x_datetime)
            .or_else(|| {
                reply
                    .get("created_timestamp")
                    .and_then(Value::as_i64)
                    .and_then(|ts| Utc.timestamp_opt(ts, 0).single())
            })
            .unwrap_or_else(Utc::now);

        let media_urls: Vec<String> = reply
            .pointer("/media/photos")
            .and_then(Value::as_array)
            .map(|photos| {
                photos
                    .iter()
                    .filter_map(|p| p.get("url").and_then(Value::as_str))
                    .map(String::from)
                    .collect()
            })
            .unwrap_or_default();

        let external_links: Vec<String> = reply
            .pointer("/raw_text/facets")
            .and_then(Value::as_array)
            .map(|facets| {
                facets
                    .iter()
                    .filter(|f| f.get("type").and_then(Value::as_str) == Some("url"))
                    .filter_map(|f| f.get("replacement").and_then(Value::as_str))
                    .filter(|url| !media::is_internal_url(url))
                    .map(String::from)
                    .collect()
            })
            .unwrap_or_default();

        if seen.insert(comment_id.to_string()) {
            comments.push(TweetComment {
                tweet_id: comment_id.to_string(),
                author_username: reply
                    .pointer("/author/screen_name")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_string(),
                author_name: reply
                    .pointer("/author/name")
                    .and_then(Value::as_str)
                    .unwrap_or("Unknown")
                    .to_string(),
                text,
                created_at,
                media_urls,
                external_links,
                reply_count: reply.get("replies").and_then(Value::as_u64),
            });
        }
    }
    comments
}

impl FxTwitterFetcher {
    async fn fetch_source_impl(&self, source: &Source) -> anyhow::Result<Vec<Tweet>> {
        if source.source_type != SourceType::Account {
            anyhow::bail!("fxtwitter fetcher currently supports only account sources");
        }
        let limit = source
            .limit
            .unwrap_or(self.config.fetch.default_limit)
            .max(0);
        if limit == 0 {
            return Ok(Vec::new());
        }
        let handle = source.value.trim_start_matches('@');
        // No profile probe here: the profile endpoint has intermittently
        // misreported transient upstream failures as 404 "User not found"
        // (same regression window as FixTweet/FxTwitter#2850), which would
        // wrongly fail the whole source every cycle. The statuses endpoint
        // is authoritative for timeline polling.
        let statuses = self
            .fetch_profile_statuses(handle, limit.clamp(1, 100) as usize)
            .await?;
        let mut tweets = statuses_to_tweets(&statuses, source);
        tweets.sort_by_key(|t| std::cmp::Reverse(t.created_at));
        tweets.truncate(limit as usize);
        Ok(tweets)
    }

    async fn backfill_impl(
        &self,
        username: &str,
        max_pages: usize,
        page_delay: u64,
        cutoff: Option<DateTime<Utc>>,
    ) -> anyhow::Result<(Vec<Tweet>, usize)> {
        let handle = username.trim_start_matches('@');
        let source = Source {
            source_type: SourceType::Account,
            value: handle.to_string(),
            label: None,
            limit: None,
        };
        let mut all_seen = HashSet::new();
        let mut all_tweets: Vec<Tweet> = Vec::new();
        let mut cursor: Option<String> = None;
        let mut pages = 0usize;

        loop {
            let (statuses, bottom) = match self
                .fetch_statuses_by_cursor(handle, cursor.as_deref())
                .await
            {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::warn!(?err, "backfill page request failed, stopping pagination");
                    break;
                }
            };
            pages += 1;
            let page_count_before = all_tweets.len();
            for status in &statuses {
                // Backfill mirrors the timeline: replies and the other side
                // of reply conversations (strangers' parent tweets) are
                // side effects of with_replies=1 and are not collected.
                if is_reply_status(status) || !belongs_to_source(status, handle) {
                    continue;
                }
                if let Some(tweet) = status_to_tweet(status, &source) {
                    if all_seen.insert(tweet.tweet_id.clone()) {
                        all_tweets.push(tweet);
                    }
                }
            }
            let page_new = all_tweets.len() - page_count_before;
            tracing::info!(
                page = pages,
                page_new,
                total = all_tweets.len(),
                "backfill page collected"
            );
            if page_new == 0 {
                tracing::info!("backfill: page returned 0 new tweets, stopping");
                break;
            }
            if let Some(cutoff) = cutoff {
                let all_old = all_tweets
                    .iter()
                    .rev()
                    .take(page_new)
                    .all(|t| t.created_at < cutoff);
                if all_old {
                    tracing::info!(
                        ?cutoff,
                        "backfill: all new tweets are older than cutoff, stopping"
                    );
                    all_tweets.retain(|t| t.created_at >= cutoff);
                    break;
                }
            }
            cursor = bottom;
            if cursor.is_none() {
                tracing::info!("backfill: no bottom cursor found, reached end");
                break;
            }
            if max_pages > 0 && pages >= max_pages {
                tracing::info!(max_pages, "backfill: reached max pages limit");
                break;
            }
            if page_delay > 0 {
                tokio::time::sleep(std::time::Duration::from_secs(page_delay)).await;
            }
        }
        all_tweets.sort_by_key(|t| std::cmp::Reverse(t.created_at));
        Ok((all_tweets, pages))
    }

    async fn fetch_comments_impl(
        &self,
        tweet_id: &str,
        max_comments: usize,
        spam_keywords: &[String],
    ) -> anyhow::Result<Vec<TweetComment>> {
        let value = self
            .get_json(&format!("/2/conversation/{tweet_id}"))
            .await?;
        let mut comments = replies_to_comments(&value, tweet_id);
        comments.sort_by_key(|c| c.created_at);
        let lower_keywords: Vec<String> = spam_keywords.iter().map(|k| k.to_lowercase()).collect();
        comments.retain(|c| !is_spam(&c.text, &lower_keywords));
        comments.truncate(max_comments);
        Ok(comments)
    }

    async fn fetch_single_tweet_impl(&self, tweet_id: &str) -> anyhow::Result<Tweet> {
        validate_fxtwitter_tweet_id(tweet_id)?;
        let value = self.get_json(&format!("/2/status/{tweet_id}")).await?;
        focal_status_to_tweet(&value, tweet_id)
    }
}

// --- Capability adapters used by the dispatch layer in fetch/mod.rs ---

pub(crate) async fn fetch_source(
    config: &AppConfig,
    pool: &PgPool,
    source: &Source,
) -> anyhow::Result<Vec<Tweet>> {
    FxTwitterFetcher::new(config, pool)
        .await?
        .fetch_source_impl(source)
        .await
}

pub(crate) async fn validate_account(config: &AppConfig, pool: &PgPool, username: &str) -> bool {
    match FxTwitterFetcher::new(config, pool).await {
        Ok(fetcher) => fetcher.fetch_user(username).await.is_ok(),
        Err(_) => false,
    }
}

pub(crate) async fn backfill_user(
    config: &AppConfig,
    pool: &PgPool,
    username: &str,
    max_pages: usize,
    page_delay: u64,
    since: Option<chrono::Duration>,
) -> anyhow::Result<super::BackfillResult> {
    let fetcher = FxTwitterFetcher::new(config, pool).await?;
    let username = username.trim_start_matches('@');
    let cutoff = since.map(|d| Utc::now() - d);
    let (tweets, pages) = fetcher
        .backfill_impl(username, max_pages, page_delay, cutoff)
        .await?;
    let summary = super::storage::upsert_tweets(pool, &tweets).await?;
    Ok(super::BackfillResult {
        total: summary.total,
        new: summary.new,
        duplicate: summary.duplicate,
        pages,
    })
}

pub(crate) async fn fetch_tweet_comments(
    config: &AppConfig,
    pool: &PgPool,
    tweet_id: &str,
    max_comments: usize,
) -> anyhow::Result<Vec<TweetComment>> {
    let fetcher = FxTwitterFetcher::new(config, pool).await?;
    let spam_keywords = super::storage::list_spam_keywords(pool).await?;
    fetcher
        .fetch_comments_impl(tweet_id, max_comments, &spam_keywords)
        .await
}

pub(crate) async fn fetch_single_tweet(
    config: &AppConfig,
    pool: &PgPool,
    tweet_id: &str,
) -> anyhow::Result<Tweet> {
    FxTwitterFetcher::new(config, pool)
        .await?
        .fetch_single_tweet_impl(tweet_id)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{Source, SourceType};
    use serde_json::{json, Value};

    fn fixture(name: &str) -> Value {
        let raw = match name {
            "profile" => include_str!("../../tests/fixtures/fxtwitter/profile.json"),
            "timeline" => include_str!("../../tests/fixtures/fxtwitter/timeline.json"),
            "status" => include_str!("../../tests/fixtures/fxtwitter/status.json"),
            "conversation" => include_str!("../../tests/fixtures/fxtwitter/conversation.json"),
            "error_user_not_found" => {
                include_str!("../../tests/fixtures/fxtwitter/error_user_not_found.json")
            }
            "error_status_not_found" => {
                include_str!("../../tests/fixtures/fxtwitter/error_status_not_found.json")
            }
            other => panic!("unknown fixture: {other}"),
        };
        serde_json::from_str(raw).expect("fixture must be valid JSON")
    }

    fn account_source(value: &str) -> Source {
        Source {
            source_type: SourceType::Account,
            value: value.to_string(),
            label: None,
            limit: None,
        }
    }

    #[test]
    fn parses_profile_user() {
        let value = fixture("profile");
        let user = parse_user(&value).unwrap();
        assert_eq!(user.id, "1001");
        assert_eq!(user.username, "fixture_author");
        assert_eq!(user.name, "Fixture Author");
    }

    #[test]
    fn maps_plain_tweet() {
        let timeline = fixture("timeline");
        let statuses = timeline.get("results").unwrap().as_array().unwrap();
        let source = account_source("fixture_author");
        let tweets = statuses_to_tweets(statuses, &source);
        // The reply-status tweet (id ...05) is dropped: replies are a side
        // effect of with_replies=1 and are not delivered.
        let expected = statuses.len() - 1;
        assert_eq!(tweets.len(), expected);
        assert!(tweets.iter().all(|t| t.tweet_id != "2000000000000000005"));
        let plain = tweets
            .iter()
            .find(|t| t.tweet_id == "2000000000000000001")
            .unwrap();
        assert_eq!(plain.author_username, "fixture_author");
        assert_eq!(plain.author_name, "Fixture Author");
        assert_eq!(
            plain.url,
            "https://x.com/fixture_author/status/2000000000000000001"
        );
        assert_eq!(
            plain.raw.get("_xflow").unwrap().get("fetcher").unwrap(),
            "fxtwitter"
        );
        assert!(plain.raw.get("status").is_some());
    }

    #[test]
    fn drops_foreign_author_standalone_tweets() {
        // with_replies=1 walks reply conversations and returns the OTHER
        // side: standalone tweets from users the account replied to. Those
        // carry no replying_to marker but are not the source's tweets.
        let foreign = json!({
            "type": "status",
            "id": "2099999999999999999",
            "text": "stranger's standalone tweet",
            "author": {"screen_name": "some_stranger", "name": "Stranger"},
            "replying_to": null,
            "reposted_by": null,
            "created_at": "Sun Dec 20 12:00:00 +0000 2026",
            "created_timestamp": 1797768000,
            "url": "https://x.com/some_stranger/status/2099999999999999999"
        });
        let own = json!({
            "type": "status",
            "id": "2099999999999999998",
            "text": "own tweet",
            "author": {"screen_name": "Fixture_Author", "name": "Fixture Author"},
            "replying_to": null,
            "reposted_by": null,
            "created_at": "Sun Dec 20 12:01:00 +0000 2026",
            "created_timestamp": 1797768060,
            "url": "https://x.com/Fixture_Author/status/2099999999999999998"
        });
        let source = account_source("fixture_author");
        let tweets = statuses_to_tweets(&[foreign, own], &source);
        assert_eq!(tweets.len(), 1, "only the account's own tweet survives");
        assert_eq!(tweets[0].tweet_id, "2099999999999999998");
        assert_eq!(tweets[0].author_username, "Fixture_Author");
    }

    #[test]
    fn keeps_repost_by_source_handle_case_insensitive() {
        // Repost mapping sets the row author to the reposter; the
        // source-check must accept the repost via reposted_by even though
        // the original author differs, and case-insensitively.
        let repost = json!({
            "type": "status",
            "id": "2099999999999999997",
            "text": "RT @someone_else: their tweet",
            "author": {"screen_name": "someone_else", "name": "Someone Else"},
            "replying_to": null,
            "reposted_by": {"screen_name": "FIXTURE_AUTHOR", "name": "Fixture Author", "id": "1001"},
            "created_at": "Sun Dec 20 12:02:00 +0000 2026",
            "created_timestamp": 1797768120,
            "url": "https://x.com/someone_else/status/2099999999999999997"
        });
        let source = account_source("fixture_author");
        let tweets = statuses_to_tweets(&[repost], &source);
        assert_eq!(tweets.len(), 1);
        assert_eq!(tweets[0].author_username, "FIXTURE_AUTHOR");
    }

    #[test]
    fn maps_repost_with_reposter_author_and_rt_prefix() {
        let timeline = fixture("timeline");
        let statuses = timeline.get("results").unwrap().as_array().unwrap();
        let source = account_source("fixture_author");
        let tweets = statuses_to_tweets(statuses, &source);
        let repost = tweets
            .iter()
            .find(|t| t.tweet_id == "2000000000000000004")
            .unwrap();
        assert_eq!(repost.author_username, "fixture_author");
        assert_eq!(repost.author_name, "Fixture Author");
        assert_eq!(repost.text, "RT @fixture_original: repost fixture text");
        // Raw keeps the original author untouched.
        assert_eq!(
            repost
                .raw
                .pointer("/status/author/screen_name")
                .and_then(Value::as_str),
            Some("fixture_original")
        );
        assert_eq!(
            repost
                .raw
                .pointer("/status/reposted_by/screen_name")
                .and_then(Value::as_str),
            Some("fixture_author")
        );
    }

    #[test]
    fn maps_created_at_from_x_format() {
        let timeline = fixture("timeline");
        let statuses = timeline.get("results").unwrap().as_array().unwrap();
        let source = account_source("fixture_author");
        let tweets = statuses_to_tweets(statuses, &source);
        let plain = tweets
            .iter()
            .find(|t| t.tweet_id == "2000000000000000001")
            .unwrap();
        assert_eq!(plain.created_at.to_rfc3339(), "2026-12-20T10:00:00+00:00");
    }

    #[test]
    fn sorts_tweets_newest_first_and_truncates() {
        let timeline = fixture("timeline");
        let statuses = timeline.get("results").unwrap().as_array().unwrap();
        let source = account_source("fixture_author");
        let mut tweets = statuses_to_tweets(statuses, &source);
        tweets.sort_by_key(|t| std::cmp::Reverse(t.created_at));
        tweets.truncate(3);
        assert_eq!(tweets.len(), 3);
        assert_eq!(tweets[0].tweet_id, "2000000000000000008");
        assert!(tweets[0].created_at >= tweets[1].created_at);
    }

    #[test]
    fn maps_focal_status() {
        let value = fixture("status");
        let tweet = focal_status_to_tweet(&value, "2000000000000000009").unwrap();
        assert_eq!(tweet.tweet_id, "2000000000000000009");
        assert_eq!(tweet.author_username, "fixture_author");
        assert_eq!(tweet.text, "focal fixture tweet with media");
        assert_eq!(tweet.source_value, "fixture_author");
    }

    #[test]
    fn focal_lookup_rejects_wrong_id() {
        let value = fixture("status");
        let err = focal_status_to_tweet(&value, "999").unwrap_err();
        assert!(err.to_string().contains("did not contain status 999"));
    }

    #[test]
    fn maps_tombstone_to_error_with_reason() {
        let mut value = fixture("status");
        let status = value.get_mut("status").unwrap();
        *status = json!({
            "type": "tombstone",
            "id": "2000000000000000009",
            "reason": "deleted"
        });
        let err = focal_status_to_tweet(&value, "2000000000000000009").unwrap_err();
        assert!(err.to_string().contains("unavailable: deleted"));
    }

    #[test]
    fn direct_replies_only_are_kept_in_order() {
        let value = fixture("conversation");
        let comments = replies_to_comments(&value, "2000000000000000009");
        // Replies 91 and 92 target the focal tweet; 93 targets 92 (second
        // level); 94 is spam-shaped but kept (spam filtering is the caller's
        // job with keywords).
        assert_eq!(
            comments
                .iter()
                .map(|c| c.tweet_id.as_str())
                .collect::<Vec<_>>(),
            vec![
                "2000000000000000091",
                "2000000000000000092",
                "2000000000000000094"
            ]
        );
        assert!(comments[0].created_at <= comments[1].created_at);
    }

    #[test]
    fn reply_comment_extracts_media_and_links() {
        let value = fixture("conversation");
        let comments = replies_to_comments(&value, "2000000000000000009");
        let with_photo = comments
            .iter()
            .find(|c| c.tweet_id == "2000000000000000092")
            .unwrap();
        assert_eq!(
            with_photo.media_urls,
            vec!["https://pbs.twimg.com/media/reply1.jpg"]
        );
        assert!(with_photo.external_links.is_empty());
        assert_eq!(with_photo.author_username, "fixture_replier2");
        assert_eq!(with_photo.reply_count, Some(0));
    }

    #[test]
    fn error_user_fixture_shape_is_understood() {
        let value = fixture("error_user_not_found");
        assert_eq!(value.get("code").and_then(Value::as_i64), Some(404));
        assert!(parse_user(&value).is_none());
    }

    #[test]
    fn error_status_fixture_has_null_status() {
        let value = fixture("error_status_not_found");
        assert_eq!(value.get("code").and_then(Value::as_i64), Some(404));
        assert!(value.get("status").map(Value::is_null).unwrap_or(false));
        assert!(
            value.get("message").is_none(),
            "404 status body has no message"
        );
    }

    #[test]
    fn validate_fxtwitter_tweet_id_rejects_single_digit() {
        assert!(validate_fxtwitter_tweet_id("").is_err());
        assert!(validate_fxtwitter_tweet_id("5").is_err());
        assert!(validate_fxtwitter_tweet_id("42").is_ok());
        assert!(validate_fxtwitter_tweet_id("12345678901234567890").is_ok());
        assert!(validate_fxtwitter_tweet_id("123456789012345678901").is_err());
        assert!(validate_fxtwitter_tweet_id("-1").is_err());
        assert!(validate_fxtwitter_tweet_id("１２").is_err());
    }

    #[test]
    fn urlencode_encodes_spaces_and_reserved() {
        assert_eq!(urlencode("BOTTOM CURSOR/1+2"), "BOTTOM%20CURSOR%2F1%2B2");
        assert_eq!(urlencode("safe-value~._"), "safe-value~._");
    }

    // --- Client tests against a local stub server ---

    use crate::config::{AppConfig, FetchConfig, FxTwitterConfig};
    use axum::extract::Path;
    use axum::routing::get;
    use axum::Json;
    use sqlx::postgres::PgPoolOptions;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    type StubQuery = axum::extract::Query<std::collections::HashMap<String, String>>;

    /// Every stub response carries BOTH status and body, so error stubs can
    /// reproduce FxTwitter's `{"code":404,"message":...}` error shape with a
    /// non-200 status (a plain `Err(StatusCode)` would drop the body).
    type StubResponse = (axum::http::StatusCode, Json<Value>);
    type StubFuture = std::pin::Pin<Box<dyn std::future::Future<Output = StubResponse> + Send>>;
    type StubHandler = Arc<dyn Fn(Path<String>, StubQuery) -> StubFuture + Send + Sync>;

    /// Start an axum stub on 127.0.0.1:0 serving handler-generated JSON for
    /// the three API path prefixes; returns the base URL.
    async fn stub_server(handler: StubHandler) -> String {
        let profile_handler = handler.clone();
        let status_handler = handler.clone();
        let conversation_handler = handler;
        let app = axum::Router::new()
            .route(
                "/2/profile/*rest",
                get(move |path, query| {
                    let handler = profile_handler.clone();
                    async move { handler(path, query).await }
                }),
            )
            .route(
                "/2/status/*rest",
                get(move |path, query| {
                    let handler = status_handler.clone();
                    async move { handler(path, query).await }
                }),
            )
            .route(
                "/2/conversation/*rest",
                get(move |path, query| {
                    let handler = conversation_handler.clone();
                    async move { handler(path, query).await }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    fn stub_handler(
        f: impl Fn(Path<String>, StubQuery) -> StubFuture + Send + Sync + 'static,
    ) -> StubHandler {
        Arc::new(f)
    }

    /// A fetcher against the stub, with a lazily-connected pool (never
    /// touched: fxtwitter needs no database).
    async fn stub_fetcher(base_url: String) -> FxTwitterFetcher {
        let config = AppConfig {
            fetch: FetchConfig {
                fxtwitter: FxTwitterConfig {
                    base_url,
                    timeout_seconds: 5,
                },
                ..FetchConfig::default()
            },
            ..AppConfig::default()
        };
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy("postgres://invalid:invalid@127.0.0.1:1/none")
            .expect("lazy pool");
        FxTwitterFetcher::new(&config, &pool)
            .await
            .expect("fetcher builds")
    }

    #[tokio::test]
    async fn client_retries_5xx_then_succeeds() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_for_route = hits.clone();
        let base = stub_server(stub_handler(move |_path, _query| {
            let hits = hits_for_route.clone();
            Box::pin(async move {
                let n = hits.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // Live edge nodes answer 5xx with a code-500 body.
                    (
                        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({"code": 500})),
                    )
                } else {
                    (axum::http::StatusCode::OK, Json(fixture("profile")))
                }
            }) as StubFuture
        }))
        .await;
        let fetcher = stub_fetcher(base).await;
        let value = fetcher.get_json("/2/profile/fixture_author").await.unwrap();
        assert_eq!(value.get("code").and_then(Value::as_i64), Some(200));
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn client_does_not_retry_4xx_with_message() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_for_route = hits.clone();
        let base = stub_server(stub_handler(move |_path, _query| {
            let hits = hits_for_route.clone();
            Box::pin(async move {
                hits.fetch_add(1, Ordering::SeqCst);
                // A message-carrying 404 is authoritative: user truly absent.
                (
                    axum::http::StatusCode::NOT_FOUND,
                    Json(json!({"code": 404, "message": "User not found"})),
                )
            }) as StubFuture
        }))
        .await;
        let fetcher = stub_fetcher(base).await;
        let err = fetcher
            .get_json("/2/profile/fixture_author")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("User not found"), "{err}");
        assert_eq!(hits.load(Ordering::SeqCst), 1, "message 404 must not retry");
    }

    #[tokio::test]
    async fn client_does_not_retry_other_4xx() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_for_route = hits.clone();
        let base = stub_server(stub_handler(move |_path, _query| {
            let hits = hits_for_route.clone();
            Box::pin(async move {
                hits.fetch_add(1, Ordering::SeqCst);
                (
                    axum::http::StatusCode::BAD_REQUEST,
                    Json(json!({"code": 400})),
                )
            }) as StubFuture
        }))
        .await;
        let fetcher = stub_fetcher(base).await;
        let err = fetcher
            .get_json("/2/status/not-a-number")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("HTTP 400"), "{err}");
        assert_eq!(hits.load(Ordering::SeqCst), 1, "other 4xx must not retry");
    }

    #[tokio::test]
    async fn client_retries_spurious_bare_404() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_for_route = hits.clone();
        let base = stub_server(stub_handler(move |_path, _query| {
            let hits = hits_for_route.clone();
            Box::pin(async move {
                let n = hits.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // Edge fleet's spurious shape: 404, no "message" field.
                    (
                        axum::http::StatusCode::NOT_FOUND,
                        Json(json!({"code": 404})),
                    )
                } else {
                    (axum::http::StatusCode::OK, Json(fixture("profile")))
                }
            }) as StubFuture
        }))
        .await;
        let fetcher = stub_fetcher(base).await;
        let value = fetcher.get_json("/2/profile/fixture_author").await.unwrap();
        assert_eq!(value.get("code").and_then(Value::as_i64), Some(200));
        assert_eq!(hits.load(Ordering::SeqCst), 2, "bare 404 must be retried");
    }

    #[tokio::test]
    #[ignore = "exercises the real 5s/30s/60s retry waits (~95s); run explicitly"]
    async fn client_fails_after_spurious_404s_exhaust_retries() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_for_route = hits.clone();
        let base = stub_server(stub_handler(move |_path, _query| {
            let hits = hits_for_route.clone();
            Box::pin(async move {
                hits.fetch_add(1, Ordering::SeqCst);
                (
                    axum::http::StatusCode::NOT_FOUND,
                    Json(json!({"code": 404})),
                )
            }) as StubFuture
        }))
        .await;
        let fetcher = stub_fetcher(base).await;
        let err = fetcher
            .get_json("/2/profile/fixture_author")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not found (HTTP 404)"), "{err}");
        assert_eq!(
            hits.load(Ordering::SeqCst),
            MAX_RETRIES,
            "bare 404 retries exactly MAX_RETRIES times"
        );
    }

    #[tokio::test]
    async fn client_surfaces_404_message() {
        let base = stub_server(stub_handler(move |_path, _query| {
            Box::pin(async move {
                (
                    axum::http::StatusCode::OK,
                    Json(fixture("error_user_not_found")),
                )
            }) as StubFuture
        }))
        .await;
        let fetcher = stub_fetcher(base).await;
        let err = fetcher
            .get_json("/2/profile/missing_user")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("User not found"),
            "error should carry the API message: {err}"
        );
    }

    #[tokio::test]
    async fn pagination_passes_bottom_cursor() {
        let seen_cursors = Arc::new(std::sync::Mutex::new(Vec::new()));
        let route_cursors = seen_cursors.clone();
        let base = stub_server(stub_handler(move |_path, query: StubQuery| {
            let route_cursors = route_cursors.clone();
            Box::pin(async move {
                route_cursors
                    .lock()
                    .unwrap()
                    .push(query.get("cursor").cloned().unwrap_or_default());
                if query.get("cursor").is_none() {
                    (axum::http::StatusCode::OK, Json(json!({
                        "code": 200,
                        "results": [{"type": "status", "id": "2100000000000000001", "text": "page one", "author": {"screen_name": "fixture_author", "name": "Fixture Author"}, "created_at": "Sun Dec 20 10:00:00 +0000 2026", "created_timestamp": 1797760800, "url": "https://x.com/fixture_author/status/2100000000000000001"}],
                        "cursor": {"top": "T", "bottom": "BOTTOM-1"}
                    })))
                } else {
                    (axum::http::StatusCode::OK, Json(json!({
                        "code": 200,
                        "results": [{"type": "status", "id": "2100000000000000002", "text": "page two", "author": {"screen_name": "fixture_author", "name": "Fixture Author"}, "created_at": "Sun Dec 20 09:00:00 +0000 2026", "created_timestamp": 1797757200, "url": "https://x.com/fixture_author/status/2100000000000000002"}],
                        "cursor": {"top": null, "bottom": null}
                    })))
                }
            }) as StubFuture
        }))
        .await;
        let fetcher = stub_fetcher(base).await;

        let (page1, cursor1) = fetcher
            .fetch_statuses_by_cursor("fixture_author", None)
            .await
            .unwrap();
        assert_eq!(page1.len(), 1);
        assert_eq!(cursor1.as_deref(), Some("BOTTOM-1"));

        let (page2, cursor2) = fetcher
            .fetch_statuses_by_cursor("fixture_author", cursor1.as_deref())
            .await
            .unwrap();
        assert_eq!(page2.len(), 1);
        assert_eq!(cursor2, None);

        let cursors = seen_cursors.lock().unwrap();
        assert_eq!(*cursors, vec![String::new(), "BOTTOM-1".to_string()]);
    }

    #[tokio::test]
    async fn fetch_source_impl_truncates_to_limit() {
        let base = stub_server(stub_handler(move |path: Path<String>, query: StubQuery| {
            Box::pin(async move {
                // Profile probe must succeed so the existence check passes.
                if path.ends_with("fixture_author") && query.get("count").is_none() {
                    return (axum::http::StatusCode::OK, Json(fixture("profile")));
                }
                let count: usize = query.get("count").and_then(|c| c.parse().ok()).unwrap_or(0);
                // Deliberately return more than requested (observed server
                // behavior): the client must truncate.
                let results: Vec<Value> = (0..count * 2)
                    .map(|i| {
                        json!({
                            "type": "status",
                            "id": format!("22{i:017}"),
                            "text": format!("tweet {i}"),
                            "author": {"screen_name": "fixture_author", "name": "Fixture Author"},
                            "created_at": "Sun Dec 20 10:00:00 +0000 2026",
                            "created_timestamp": 1797760800 - i as i64,
                            "url": format!("https://x.com/fixture_author/status/22{i:017}")
                        })
                    })
                    .collect();
                (
                    axum::http::StatusCode::OK,
                    Json(json!({"code": 200, "results": results, "cursor": {"bottom": null}})),
                )
            }) as StubFuture
        }))
        .await;
        let fetcher = stub_fetcher(base).await;
        let source = account_source("fixture_author");
        let tweets = fetcher.fetch_source_impl(&source).await.unwrap();
        assert_eq!(tweets.len(), 5, "default_limit is 5; server sent 10");
    }
}
