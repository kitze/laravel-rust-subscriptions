use laravel::db::{self, Transaction};
use serde::{Deserialize, Serialize};

use crate::error::SubscriptionsError;

pub const WINDOW_KIND_MINUTE: &str = "minute";
pub const WINDOW_KIND_DAY: &str = "day";
pub const WINDOW_KIND_BILLING_MINUTE: &str = "billing-minute";

pub const MINUTE_WINDOW_SECS: i64 = 60;
pub const DAY_WINDOW_SECS: i64 = 86_400;

/// Selects which account-wide quota bucket applies to an incoming request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestBucket {
    /// Standard API / data routes enforced against the account's active plan's
    /// `minute` + `day` hard caps across all API keys.
    Data,
    /// Billing & usage endpoints that remain available under their own abuse cap
    /// even when the user's data quota is exhausted.
    Billing,
    /// Custom fixed-window account bucket.
    Custom {
        window_kind: String,
        duration_secs: i64,
        max_requests: i64,
    },
}

impl RequestBucket {
    /// Classifies a route path using the standard convention where billing/usage routes
    /// stay accessible under [`RequestBucket::Billing`].
    #[must_use]
    pub fn classify_path(path: &str) -> Self {
        let trimmed = path.trim();
        if trimmed.starts_with("billing.")
            || trimmed.starts_with("/billing")
            || trimmed.starts_with("/api/billing")
            || trimmed == "usage"
            || trimmed.ends_with(".usage")
            || trimmed == "/usage"
            || trimmed == "/api/usage"
        {
            Self::Billing
        } else {
            Self::Data
        }
    }
}

/// Successful consumption result for one fixed window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WindowLimitOutcome {
    pub window_kind: String,
    pub count: i64,
    pub limit: i64,
    pub remaining: i64,
    pub window_start: i64,
    pub reset_at: i64,
}

/// Outcome returned when enforcing one or more account-wide quota windows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountLimitOutcome {
    pub plan: String,
    pub windows: Vec<WindowLimitOutcome>,
}

/// Daily UTC usage totals stored in `plan_usage_daily`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DailyUsageRecord {
    pub owner_id: String,
    pub utc_date: String,
    pub requests: i64,
    pub units: i64,
}

/// Computes the aligned fixed window `(window_start, reset_at)` in unix epoch seconds.
#[must_use]
pub fn align_window(now_secs: i64, duration_secs: i64) -> (i64, i64) {
    let dur = duration_secs.max(1);
    let start = now_secs.div_euclid(dur).saturating_mul(dur);
    let reset_at = start.saturating_add(dur);
    (start, reset_at)
}

pub(crate) fn validate_owner_id(owner_id: &str) -> Result<String, SubscriptionsError> {
    if owner_id.is_empty() || owner_id.len() > 128 {
        return Err(SubscriptionsError::InvalidInput(
            "owner_id must be 1..=128 bytes".into(),
        ));
    }
    if owner_id.trim() != owner_id || owner_id.chars().any(char::is_control) {
        return Err(SubscriptionsError::InvalidInput(
            "owner_id must not contain leading/trailing whitespace or control characters".into(),
        ));
    }
    Ok(owner_id.to_owned())
}

pub(crate) fn validate_window_kind(kind: &str) -> Result<String, SubscriptionsError> {
    if kind.is_empty()
        || kind.len() > 64
        || !kind
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(SubscriptionsError::InvalidInput(
            "window_kind must be 1..=64 ASCII slug characters".into(),
        ));
    }
    Ok(kind.to_owned())
}

/// Atomically consumes one unit from a single `(owner_id, window_kind)` fixed window inside an
/// existing transaction.
///
/// Uses a single conditional `INSERT ... ON CONFLICT (bucket_key) DO UPDATE ... WHERE ... RETURNING count`
/// so concurrent requests across app instances and multiple API keys serialize cleanly at the DB layer
/// and never exceed `max_requests`.
pub(crate) async fn consume_window_in_tx(
    tx: &mut Transaction<'_>,
    owner_id: &str,
    window_kind: &str,
    duration_secs: i64,
    max_requests: i64,
    now_secs: i64,
) -> Result<WindowLimitOutcome, SubscriptionsError> {
    let owner_id = validate_owner_id(owner_id)?;
    let window_kind = validate_window_kind(window_kind)?;
    if duration_secs <= 0 {
        return Err(SubscriptionsError::InvalidInput(
            "duration_secs must be > 0".into(),
        ));
    }
    if max_requests <= 0 {
        return Err(SubscriptionsError::InvalidInput(
            "max_requests must be > 0".into(),
        ));
    }

    let bucket_key = format!("{owner_id}:{window_kind}");
    let (window_start, reset_at) = align_window(now_secs, duration_secs);

    let row = db::query!(
        tx,
        "INSERT INTO account_request_limits (bucket_key, owner_id, window_kind, window_start, count, updated_at)
         VALUES ({bucket_key}, {owner_id}, {window_kind}, {window_start}, 1, {now_secs})
         ON CONFLICT (bucket_key) DO UPDATE SET
             count = CASE
                 WHEN account_request_limits.window_start < {window_start} THEN 1
                 ELSE account_request_limits.count + 1
             END,
             window_start = CASE
                 WHEN account_request_limits.window_start < {window_start} THEN {window_start}
                 ELSE account_request_limits.window_start
             END,
             updated_at = CASE
                 WHEN account_request_limits.updated_at < {now_secs} THEN {now_secs}
                 ELSE account_request_limits.updated_at
             END
         WHERE account_request_limits.window_start < {window_start}
            OR account_request_limits.count < {max_requests}
         RETURNING count, window_start"
    )
    .select_one()
    .await?;

    let Some(row) = row else {
        // Under clock skew, the stored window_start may be ahead of our local `window_start`.
        // Read the authoritative window_start inside the same transaction for accurate reset_at.
        let stored_start: Option<i64> = db::query!(
            tx,
            "SELECT window_start FROM account_request_limits WHERE bucket_key = {bucket_key} LIMIT 1"
        )
        .scalar()
        .await?;
        let effective_reset_at = stored_start
            .map(|start| start.saturating_add(duration_secs.max(1)))
            .unwrap_or(reset_at);

        return Err(SubscriptionsError::RateLimitExceeded {
            window: window_kind,
            limit: max_requests,
            reset_at: effective_reset_at,
        });
    };

    let count: i64 = row.try_get("count")?;
    let effective_window_start: i64 = row.try_get("window_start")?;
    let effective_reset_at = effective_window_start.saturating_add(duration_secs.max(1));
    let remaining = max_requests.saturating_sub(count).max(0);

    Ok(WindowLimitOutcome {
        window_kind,
        count,
        limit: max_requests,
        remaining,
        window_start: effective_window_start,
        reset_at: effective_reset_at,
    })
}

/// Atomically consumes one request against a standalone fixed window.
pub async fn consume_window_limit(
    owner_id: &str,
    window_kind: &str,
    duration_secs: i64,
    max_requests: i64,
    now_secs: i64,
) -> Result<WindowLimitOutcome, SubscriptionsError> {
    let owner_id = validate_owner_id(owner_id)?;
    let window_kind = validate_window_kind(window_kind)?;

    let tx_res: Result<WindowLimitOutcome, laravel::Error> = db::transaction(async move |tx| {
        consume_window_in_tx(
            tx,
            &owner_id,
            &window_kind,
            duration_secs,
            max_requests,
            now_secs,
        )
        .await
        .map_err(laravel::Error::from)
    })
    .await;

    match tx_res {
        Ok(outcome) => Ok(outcome),
        Err(err) => {
            if let Some(domain_err) = err.downcast_ref::<SubscriptionsError>() {
                return Err(crate::service::clone_subscriptions_err(domain_err));
            }
            Err(err.into())
        }
    }
}

/// Validates a `YYYY-MM-DD` Gregorian calendar UTC date string.
pub(crate) fn validate_utc_date(utc_date: &str) -> Result<String, SubscriptionsError> {
    let bytes = utc_date.as_bytes();
    if bytes.len() != 10
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !bytes
            .iter()
            .enumerate()
            .all(|(idx, b)| idx == 4 || idx == 7 || b.is_ascii_digit())
    {
        return Err(SubscriptionsError::InvalidInput(
            "utc_date must have format YYYY-MM-DD".into(),
        ));
    }
    let year: i32 = utc_date[0..4]
        .parse()
        .map_err(|_| SubscriptionsError::InvalidInput("invalid utc_date year".into()))?;
    let month: u32 = utc_date[5..7]
        .parse()
        .map_err(|_| SubscriptionsError::InvalidInput("invalid utc_date month".into()))?;
    let day: u32 = utc_date[8..10]
        .parse()
        .map_err(|_| SubscriptionsError::InvalidInput("invalid utc_date day".into()))?;
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 {
                29
            } else {
                28
            }
        }
        _ => {
            return Err(SubscriptionsError::InvalidInput(
                "utc_date month must be 01..=12".into(),
            ));
        }
    };
    if day == 0 || day > max_day {
        return Err(SubscriptionsError::InvalidInput(format!(
            "utc_date day {day:02} is invalid for {year:04}-{month:02}"
        )));
    }
    Ok(utc_date.to_owned())
}

/// Formats a unix timestamp (seconds) as a UTC `YYYY-MM-DD` string using civil calendar math.
#[must_use]
pub fn unix_secs_to_utc_date(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    // Howard Hinnant's civil_from_days algorithm (accurate for all i64 timestamps in range).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}")
}
