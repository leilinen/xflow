pub mod pipeline;

use self::pipeline::FetchResult;
use crate::channel;
use crate::channel::telegram;
use crate::channel::telegram::TelegramResult;
use crate::config::AppConfig;
use crate::digest;
use crate::storage;
use serde::Serialize;
use sqlx::PgPool;
use std::time::Duration;

const TOKEN_FRESHNESS_DAYS: i64 = 7;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct WorkerOnceResult {
    pub fetch: FetchResult,
    pub telegram: TelegramResult,
}

pub async fn run_once(config: &AppConfig, pool: &PgPool) -> anyhow::Result<WorkerOnceResult> {
    let fetch = pipeline::run_fetch(config, pool).await?;
    if fetch.failed > 0 {
        tracing::warn!(?fetch.errors, "fetch completed with source failures");
    }
    let channels = channel::configured_channels(config)?;
    let telegram =
        channel::send_undelivered(pool, &channels, 100, config.fetch.max_delivery_retries).await?;
    Ok(WorkerOnceResult { fetch, telegram })
}

/// Pure function to compute the next worker interval based on cycle outcome.
/// Returns (new_interval, new_consecutive_successes).
pub fn adjust_interval(
    current_interval: u64,
    base_interval: u64,
    consecutive_successes: u32,
    failed: i64,
    sources: i64,
) -> (u64, u32) {
    if failed == 0 {
        let successes = consecutive_successes + 1;
        if successes >= 2 && current_interval > base_interval {
            ((current_interval * 2 / 3).max(base_interval), successes)
        } else {
            (current_interval, successes)
        }
    } else if sources > 0 {
        let failure_ratio = failed as f64 / sources as f64;
        if failure_ratio >= 1.0 {
            ((current_interval * 2).min(base_interval * 8), 0)
        } else {
            ((current_interval * 3 / 2).min(base_interval * 4), 0)
        }
    } else {
        (current_interval, consecutive_successes)
    }
}

/// A source is alert-worthy once it has failed this many consecutive
/// cycles. Single-cycle failures are FxTwitter's wave noise: the source
/// recovers next cycle and missed tweets are picked up then.
pub(crate) const ALERT_AFTER_CONSECUTIVE_FAILURES: u32 = 2;

/// Update the per-source consecutive-failure streaks after one fetch
/// cycle, returning the subset of this cycle's errors whose source has
/// now failed enough cycles in a row to alert on. Sources that did not
/// fail this cycle have their streaks cleared.
pub(crate) fn debounce_fetch_alerts(
    streaks: &mut std::collections::HashMap<String, u32>,
    errors: &[pipeline::FetchSourceError],
) -> Vec<pipeline::FetchSourceError> {
    let failed_keys: std::collections::HashSet<String> = errors
        .iter()
        .map(|e| format!("{}:{}", e.source_type, e.source_value))
        .collect();
    for key in failed_keys.iter() {
        *streaks.entry(key.clone()).or_insert(0) += 1;
    }
    streaks.retain(|key, _| failed_keys.contains(key));
    errors
        .iter()
        .filter(|e| {
            let key = format!("{}:{}", e.source_type, e.source_value);
            streaks.get(&key).copied().unwrap_or(0) >= ALERT_AFTER_CONSECUTIVE_FAILURES
        })
        .cloned()
        .collect()
}

pub async fn run_forever(config: AppConfig, pool: PgPool) -> anyhow::Result<()> {
    let shutdown = crate::shutdown::ShutdownToken::new();
    let mut shutdown_handle = shutdown.handle();
    let poller_shutdown = config.telegram.enabled.then(|| shutdown.handle());
    tokio::spawn(crate::shutdown::monitor_signals(shutdown));

    let poller_join = if let Some(poller_shutdown) = poller_shutdown {
        let bot_config = config.clone();
        let bot_pool = pool.clone();
        Some(tokio::spawn(async move {
            if let Err(err) = crate::bot::run_poller(bot_config, bot_pool, poller_shutdown).await {
                tracing::error!(?err, "bot poller crashed");
            }
        }))
    } else {
        None
    };
    let digest_join = if config.telegram.enabled && config.daily_digest.enabled {
        let digest_config = config.clone();
        let digest_pool = pool.clone();
        Some(tokio::spawn(async move {
            if let Err(err) = run_daily_digest_scheduler(digest_config, digest_pool).await {
                tracing::error!(?err, "daily digest scheduler crashed");
            }
        }))
    } else {
        None
    };

    let base_interval = config.fetch.interval_seconds;
    let mut current_interval = base_interval;
    let mut consecutive_successes: u32 = 0;
    // Consecutive-failure counter per source key. FxTwitter's edge fleet
    // fails in short waves (a source fails one cycle, recovers the next);
    // alerting every failed cycle turned that into dozens of Telegram
    // messages per day. Only a source failing 2+ cycles in a row warrants
    // a user-visible alert.
    let mut consecutive_failures: std::collections::HashMap<String, u32> =
        std::collections::HashMap::new();

    loop {
        let cycle_result = tokio::select! {
            biased;
            _ = shutdown_handle.wait() => {
                tracing::info!(
                    reason = "shutdown_signal",
                    "worker stopping: no new fetch cycle will start"
                );
                break;
            }
            cycle_result = run_once(&config, &pool) => cycle_result,
        };
        match &cycle_result {
            Ok(result) => {
                tracing::info!(?result, "worker cycle complete");
                let (next, successes) = adjust_interval(
                    current_interval,
                    base_interval,
                    consecutive_successes,
                    result.fetch.failed,
                    result.fetch.sources,
                );
                current_interval = next;
                consecutive_successes = successes;

                let alerting =
                    debounce_fetch_alerts(&mut consecutive_failures, &result.fetch.errors);
                if !alerting.is_empty() {
                    if let Err(err) = telegram::send_fetch_alert(&config.telegram, &alerting).await
                    {
                        tracing::warn!(?err, "failed to send fetch alert");
                    }
                }
            }
            Err(err) => {
                tracing::error!(?err, "worker cycle failed");
                current_interval = (current_interval * 2).min(base_interval * 8);
                consecutive_successes = 0;
                let generic_error = pipeline::FetchSourceError {
                    source_type: "worker".to_string(),
                    source_value: "cycle".to_string(),
                    message: err.to_string(),
                };
                if let Err(alert_err) =
                    telegram::send_fetch_alert(&config.telegram, &[generic_error]).await
                {
                    tracing::warn!(?alert_err, "failed to send cycle failure alert");
                }
            }
        }

        // Imported tokens only matter to the x_web fetcher; warning about
        // stale tokens under fxtwitter would nag about unused accounts.
        if config.fetch.fetcher == "x_web" {
            warn_stale_tokens(&pool).await;
        }

        tracing::info!(
            current_interval,
            next_cycle_in = current_interval,
            "sleeping until next cycle"
        );
        tokio::select! {
            biased;
            _ = shutdown_handle.wait() => {
                tracing::info!(reason = "shutdown_signal", "worker stopping between cycles");
                break;
            }
            _ = tokio::time::sleep(Duration::from_secs(current_interval)) => {}
        }
    }

    // Wait for the poller: it stops receiving updates and waits (bounded by
    // the executor's drain deadline) for the share executor to finish. The
    // digest scheduler is not part of the share shutdown contract; abort it.
    if let Some(poller) = poller_join {
        match poller.await {
            Ok(()) => tracing::info!("bot poller stopped"),
            Err(join_err) if join_err.is_panic() => {
                tracing::error!(?join_err, "bot poller panicked during shutdown")
            }
            Err(join_err) => tracing::warn!(?join_err, "bot poller join was cancelled"),
        }
    }
    if let Some(digest) = digest_join {
        digest.abort();
    }
    tracing::info!("worker stopped");
    Ok(())
}

async fn warn_stale_tokens(pool: &PgPool) {
    if let Ok(stale) = storage::check_token_freshness(pool, TOKEN_FRESHNESS_DAYS).await {
        for (label, updated_at) in &stale {
            tracing::warn!(
                label,
                updated_at,
                "auth token may be stale (not used/updated in {TOKEN_FRESHNESS_DAYS}+ days), consider refreshing"
            );
        }
    }
}

async fn run_daily_digest_scheduler(config: AppConfig, pool: PgPool) -> anyhow::Result<()> {
    tracing::info!(
        send_time = %config.daily_digest.send_time,
        timezone_offset_hours = config.daily_digest.timezone_offset_hours,
        "daily digest scheduler started"
    );
    loop {
        let now = chrono::Utc::now();
        let due = digest::daily_digest_due_now(now, &config.daily_digest)?;
        if due {
            match send_daily_digest_once(&config, &pool, now, false).await {
                Ok(sent) => {
                    if sent {
                        tracing::info!("daily digest delivered");
                    }
                    let next_due =
                        digest::next_daily_digest_due_at(chrono::Utc::now(), &config.daily_digest)?;
                    sleep_until(next_due).await;
                    continue;
                }
                Err(err) => {
                    tracing::warn!(?err, "daily digest attempt failed, will retry");
                    tokio::time::sleep(Duration::from_secs(900)).await;
                    continue;
                }
            }
        }

        let next_due = digest::next_daily_digest_due_at(now, &config.daily_digest)?;
        sleep_until(next_due).await;
    }
}

async fn sleep_until(when: chrono::DateTime<chrono::Utc>) {
    let now = chrono::Utc::now();
    let duration = when
        .signed_duration_since(now)
        .to_std()
        .unwrap_or_else(|_| Duration::from_secs(0));
    tracing::info!(next_daily_digest_at = %when.to_rfc3339(), "sleeping until daily digest");
    tokio::time::sleep(duration).await;
}

pub async fn send_daily_digest_once(
    config: &AppConfig,
    pool: &PgPool,
    now: chrono::DateTime<chrono::Utc>,
    force: bool,
) -> anyhow::Result<bool> {
    let window = digest::daily_digest_window(now, &config.daily_digest)?;
    let channel = telegram::channel_id(&config.telegram)?;
    if !force && storage::daily_digest_delivered(pool, &window.digest_date, &channel).await? {
        tracing::debug!(
            digest_date = %window.digest_date,
            channel = %channel,
            "daily digest already delivered"
        );
        return Ok(false);
    }
    if force {
        tracing::info!(
            digest_date = %window.digest_date,
            channel = %channel,
            "forcing daily digest delivery"
        );
    }

    let generated =
        match digest::generate_daily_account_digest(pool, &config.daily_digest, now).await {
            Ok(value) => value,
            Err(err) => {
                storage::save_daily_digest_run(
                    pool,
                    storage::DailyDigestRunUpdate {
                        digest_date: &window.digest_date,
                        channel: &channel,
                        window_start: window.window_start,
                        window_end: window.window_end,
                        status: "error",
                        payload: &serde_json::json!({"stage": "generate"}),
                        error: Some(&err.to_string()),
                    },
                )
                .await?;
                return Err(err);
            }
        };

    let payload = serde_json::json!({
        "digest_date": generated.digest_date,
        "account_count": generated.account_count,
        "tweet_count": generated.tweet_count,
        "llm_error": generated.llm_error,
    });

    match telegram::send_daily_digest(&config.telegram, &generated.text).await {
        Ok(receipt) => {
            let mut payload = payload;
            payload["telegram"] = receipt;
            storage::save_daily_digest_run(
                pool,
                storage::DailyDigestRunUpdate {
                    digest_date: &generated.digest_date,
                    channel: &channel,
                    window_start: generated.window_start,
                    window_end: generated.window_end,
                    status: "delivered",
                    payload: &payload,
                    error: None,
                },
            )
            .await?;
            Ok(true)
        }
        Err(err) => {
            storage::save_daily_digest_run(
                pool,
                storage::DailyDigestRunUpdate {
                    digest_date: &generated.digest_date,
                    channel: &channel,
                    window_start: generated.window_start,
                    window_end: generated.window_end,
                    status: "error",
                    payload: &payload,
                    error: Some(&err.to_string()),
                },
            )
            .await?;
            Err(err)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::debounce_fetch_alerts;
    use crate::worker::pipeline::FetchSourceError;

    fn err(source: &str, message: &str) -> FetchSourceError {
        FetchSourceError {
            source_type: "account".to_string(),
            source_value: source.to_string(),
            message: message.to_string(),
        }
    }

    #[test]
    fn single_cycle_failure_does_not_alert() {
        let mut streaks = std::collections::HashMap::new();
        let alerting = debounce_fetch_alerts(&mut streaks, &[err("a", "HTTP 500")]);
        assert!(alerting.is_empty(), "first failure must stay silent");
    }

    #[test]
    fn second_consecutive_failure_alerts() {
        let mut streaks = std::collections::HashMap::new();
        debounce_fetch_alerts(&mut streaks, &[err("a", "HTTP 500")]);
        let alerting = debounce_fetch_alerts(&mut streaks, &[err("a", "HTTP 500")]);
        assert_eq!(alerting.len(), 1);
        assert_eq!(alerting[0].source_value, "a");
    }

    #[test]
    fn recovery_resets_streak() {
        let mut streaks = std::collections::HashMap::new();
        debounce_fetch_alerts(&mut streaks, &[err("a", "HTTP 500")]);
        // a recovers this cycle; b fails instead
        debounce_fetch_alerts(&mut streaks, &[err("b", "HTTP 404")]);
        // a fails again — fresh streak, still silent
        let alerting = debounce_fetch_alerts(&mut streaks, &[err("a", "HTTP 404")]);
        assert!(alerting.is_empty(), "wave noise: a's streak was reset");
        // b failed only in cycle 2; its streak was cleared when it did not
        // fail in cycle 3, so this b failure is a fresh first strike.
        let alerting = debounce_fetch_alerts(&mut streaks, &[err("b", "HTTP 404")]);
        assert!(alerting.is_empty());
        // b now on its second consecutive failure alerts
        let alerting = debounce_fetch_alerts(&mut streaks, &[err("b", "HTTP 404")]);
        assert_eq!(alerting.len(), 1);
        assert_eq!(alerting[0].source_value, "b");
    }

    #[test]
    fn clean_cycle_clears_all_streaks() {
        let mut streaks = std::collections::HashMap::new();
        debounce_fetch_alerts(&mut streaks, &[err("a", "HTTP 500")]);
        debounce_fetch_alerts(&mut streaks, &[]);
        let alerting = debounce_fetch_alerts(&mut streaks, &[err("a", "HTTP 500")]);
        assert!(alerting.is_empty());
    }

    #[test]
    fn persistent_failure_keeps_alerting_each_cycle() {
        // A genuinely broken source keeps alerting every cycle past the
        // threshold so it is never silently swallowed.
        let mut streaks = std::collections::HashMap::new();
        debounce_fetch_alerts(&mut streaks, &[err("a", "HTTP 500")]);
        let first = debounce_fetch_alerts(&mut streaks, &[err("a", "HTTP 500")]);
        assert_eq!(first.len(), 1);
        let second = debounce_fetch_alerts(&mut streaks, &[err("a", "HTTP 500")]);
        assert_eq!(second.len(), 1, "ongoing failures keep alerting");
    }
}
