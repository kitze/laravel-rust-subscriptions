use laravel::config::Section;

pub const DEFAULT_FREE_PLAN_SLUG: &str = "free";
/// 7 days of grace past `paid_until` when no authoritative cancellation/expiry is seen.
pub const DEFAULT_GRACE_PERIOD_SECS: i64 = 7 * 86_400;
/// 5 minutes between routine successful plan syncs.
pub const DEFAULT_SYNC_INTERVAL_SECS: i64 = 5 * 60;
/// 1 hour ceiling for exponential sync failure backoff.
pub const DEFAULT_MAX_SYNC_BACKOFF_SECS: i64 = 60 * 60;
/// Sync older than 24 hours is flagged as stale for observability (never downgrades paid access).
pub const DEFAULT_STALE_SYNC_SECS: i64 = 24 * 60 * 60;
/// A checkout reservation with no checkout found after 2 hours is released.
pub const DEFAULT_CHECKOUT_RESERVATION_TTL_SECS: i64 = 2 * 60 * 60;
/// An open checkout 24 hours past its expiry without a subscription is released.
pub const DEFAULT_CHECKOUT_STALE_SECS: i64 = 24 * 60 * 60;
/// Separate abuse cap for billing & usage routes when data quota is exhausted.
pub const DEFAULT_BILLING_MINUTE_LIMIT: i64 = 30;

/// Environment-backed configuration for `laravel-rust-subscriptions`, discovered automatically
/// by [`crate::SubscriptionsServiceProvider`].
#[derive(Debug, Clone, Section)]
#[non_exhaustive]
pub struct SubscriptionsConfig {
    /// Slug of the default unsubscribed/free tier (default `"free"`).
    #[env("SUBSCRIPTIONS_FREE_PLAN", default = "free")]
    pub free_plan: String,

    /// Outage/dunning grace period in seconds past `paid_until` (default `604800` = 7 days).
    #[env("SUBSCRIPTIONS_GRACE_PERIOD_SECS", default = 604_800)]
    pub grace_period_secs: i64,

    /// Normal interval between successful syncs in seconds (default `300` = 5 min).
    #[env("SUBSCRIPTIONS_SYNC_INTERVAL_SECS", default = 300)]
    pub sync_interval_secs: i64,

    /// Maximum exponential backoff delay in seconds after sync failures (default `3600` = 1 hour).
    #[env("SUBSCRIPTIONS_MAX_SYNC_BACKOFF_SECS", default = 3_600)]
    pub max_sync_backoff_secs: i64,

    /// Age in seconds after which a paid entitlement's sync is considered stale (default `86400`).
    #[env("SUBSCRIPTIONS_STALE_SYNC_SECS", default = 86_400)]
    pub stale_sync_secs: i64,

    /// Deadline in seconds to hold a checkout reservation when no provider checkout was found
    /// (default `7200` = 2 hours).
    #[env("SUBSCRIPTIONS_CHECKOUT_RESERVATION_TTL_SECS", default = 7_200)]
    pub checkout_reservation_ttl_secs: i64,

    /// Deadline in seconds after a checkout's expiry before releasing it if no subscription appeared
    /// (default `86400` = 24 hours).
    #[env("SUBSCRIPTIONS_CHECKOUT_STALE_SECS", default = 86_400)]
    pub checkout_stale_secs: i64,

    /// Separate per-minute request limit for billing/usage routes (default `30`).
    #[env("SUBSCRIPTIONS_BILLING_MINUTE_LIMIT", default = 30)]
    pub billing_minute_limit: i64,

    /// Free tier requests per minute across all API keys (default `120`).
    #[env("SUBSCRIPTIONS_FREE_MINUTE_LIMIT", default = 120)]
    pub free_minute_limit: i64,

    /// Free tier requests per UTC day across all API keys (default `20000`).
    #[env("SUBSCRIPTIONS_FREE_DAY_LIMIT", default = 20_000)]
    pub free_day_limit: i64,

    /// Optional provider product ID mapped to the built-in `"pro"` tier.
    #[env("SUBSCRIPTIONS_PRO_PRODUCT_ID")]
    pub pro_product_id: Option<String>,

    /// Pro tier monthly price in cents (default `1200`).
    #[env("SUBSCRIPTIONS_PRO_MONTHLY_CENTS", default = 1_200)]
    pub pro_monthly_cents: i64,

    /// Pro tier requests per minute (default `300`).
    #[env("SUBSCRIPTIONS_PRO_MINUTE_LIMIT", default = 300)]
    pub pro_minute_limit: i64,

    /// Pro tier requests per UTC day (default `50000`).
    #[env("SUBSCRIPTIONS_PRO_DAY_LIMIT", default = 50_000)]
    pub pro_day_limit: i64,

    /// Optional provider product ID mapped to the built-in `"enterprise"` tier.
    #[env("SUBSCRIPTIONS_ENTERPRISE_PRODUCT_ID")]
    pub enterprise_product_id: Option<String>,

    /// Enterprise tier monthly price in cents (default `9900`).
    #[env("SUBSCRIPTIONS_ENTERPRISE_MONTHLY_CENTS", default = 9_900)]
    pub enterprise_monthly_cents: i64,

    /// Enterprise tier requests per minute (default `1200`).
    #[env("SUBSCRIPTIONS_ENTERPRISE_MINUTE_LIMIT", default = 1_200)]
    pub enterprise_minute_limit: i64,

    /// Enterprise tier requests per UTC day (default `500000`).
    #[env("SUBSCRIPTIONS_ENTERPRISE_DAY_LIMIT", default = 500_000)]
    pub enterprise_day_limit: i64,
}

impl SubscriptionsConfig {
    /// Validates timing and quota bounds.
    pub fn validate(&self) -> Result<(), String> {
        let free = self.free_plan.trim();
        if free.is_empty()
            || free.len() > 64
            || !free
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return Err("SUBSCRIPTIONS_FREE_PLAN must be 1..=64 ASCII slug characters.".into());
        }
        if matches!(free, "pro" | "enterprise") {
            return Err(
                "SUBSCRIPTIONS_FREE_PLAN must not collide with built-in paid tiers ('pro', 'enterprise')."
                    .into(),
            );
        }
        if self.grace_period_secs < 0 {
            return Err("SUBSCRIPTIONS_GRACE_PERIOD_SECS must be >= 0.".into());
        }
        if self.sync_interval_secs <= 0 {
            return Err("SUBSCRIPTIONS_SYNC_INTERVAL_SECS must be > 0.".into());
        }
        if self.max_sync_backoff_secs < self.sync_interval_secs {
            return Err(
                "SUBSCRIPTIONS_MAX_SYNC_BACKOFF_SECS must be >= SUBSCRIPTIONS_SYNC_INTERVAL_SECS."
                    .into(),
            );
        }
        if self.stale_sync_secs <= 0 {
            return Err("SUBSCRIPTIONS_STALE_SYNC_SECS must be > 0.".into());
        }
        if self.checkout_reservation_ttl_secs <= 0 {
            return Err("SUBSCRIPTIONS_CHECKOUT_RESERVATION_TTL_SECS must be > 0.".into());
        }
        if self.checkout_stale_secs <= 0 {
            return Err("SUBSCRIPTIONS_CHECKOUT_STALE_SECS must be > 0.".into());
        }
        if self.billing_minute_limit <= 0
            || self.free_minute_limit <= 0
            || self.free_day_limit <= 0
            || self.pro_minute_limit <= 0
            || self.pro_day_limit <= 0
            || self.enterprise_minute_limit <= 0
            || self.enterprise_day_limit <= 0
        {
            return Err("All rate/quota limits must be > 0.".into());
        }
        let pro_id = self
            .pro_product_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty());
        let enterprise_id = self
            .enterprise_product_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty());
        if pro_id.is_some() && pro_id == enterprise_id {
            return Err(
                "SUBSCRIPTIONS_PRO_PRODUCT_ID and SUBSCRIPTIONS_ENTERPRISE_PRODUCT_ID must be distinct."
                    .into(),
            );
        }
        Ok(())
    }
}
