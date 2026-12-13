use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::config::{
    DEFAULT_CHECKOUT_RESERVATION_TTL_SECS, DEFAULT_CHECKOUT_STALE_SECS, DEFAULT_FREE_PLAN_SLUG,
    DEFAULT_GRACE_PERIOD_SECS, DEFAULT_MAX_SYNC_BACKOFF_SECS, DEFAULT_STALE_SYNC_SECS,
    DEFAULT_SYNC_INTERVAL_SECS, SubscriptionsConfig,
};

/// Quota and pricing metadata for a subscription tier (free or paid).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlanTier {
    /// Stable lowercase tier slug (e.g. `"free"`, `"pro"`, `"studio"`, `"enterprise"`).
    pub slug: String,
    /// Human-readable display label (e.g. `"Free"`, `"Pro"`, `"Enterprise"`).
    pub name: String,
    /// Ordering rank used to resolve overlapping subscriptions (higher rank wins).
    pub rank: u32,
    /// Optional provider product ID mapped to this paid tier (`None` for the free tier or unconfigured paid tier).
    pub product_id: Option<String>,
    /// Monthly price in minor currency units (cents).
    pub monthly_cents: i64,
    /// Account-wide per-minute hard request cap across all API keys.
    pub minute_limit: i64,
    /// Account-wide per-day hard request cap across all API keys.
    pub day_limit: i64,
}

impl PlanTier {
    #[must_use]
    pub fn new(
        slug: impl Into<String>,
        name: impl Into<String>,
        rank: u32,
        minute_limit: i64,
        day_limit: i64,
    ) -> Self {
        Self {
            slug: slug.into(),
            name: name.into(),
            rank,
            product_id: None,
            monthly_cents: 0,
            minute_limit,
            day_limit,
        }
    }

    #[must_use]
    pub fn with_product_id(mut self, product_id: impl Into<String>) -> Self {
        let trimmed = product_id.into();
        let trimmed = trimmed.trim().to_owned();
        self.product_id = (!trimmed.is_empty()).then_some(trimmed);
        self
    }

    #[must_use]
    pub fn with_monthly_cents(mut self, monthly_cents: i64) -> Self {
        self.monthly_cents = monthly_cents;
        self
    }
}

/// Catalog of free and paid subscription tiers, supporting generic tier slugs (`Free`/`Pro`/`Enterprise`,
/// `Free`/`Pro`/`Studio`/`Scale`, or any custom app-defined plans).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanCatalog {
    free_slug: String,
    tiers: BTreeMap<String, PlanTier>,
}

impl PlanCatalog {
    /// Builds a catalog with a single free tier. Add paid tiers via [`Self::with_tier`].
    #[must_use]
    pub fn new(free_tier: PlanTier) -> Self {
        let free_slug = free_tier.slug.clone();
        let mut tiers = BTreeMap::new();
        tiers.insert(free_slug.clone(), free_tier);
        Self { free_slug, tiers }
    }

    /// Builds the default `free` / `pro` / `enterprise` catalog from [`SubscriptionsConfig`].
    #[must_use]
    pub fn from_config(config: &SubscriptionsConfig) -> Self {
        let free_slug = config.free_plan.trim();
        let free_slug = if free_slug.is_empty() {
            DEFAULT_FREE_PLAN_SLUG
        } else {
            free_slug
        };

        let mut catalog = Self::new(PlanTier::new(
            free_slug,
            "Free",
            0,
            config.free_minute_limit,
            config.free_day_limit,
        ));

        if free_slug != "pro" {
            let mut pro = PlanTier::new(
                "pro",
                "Pro",
                10,
                config.pro_minute_limit,
                config.pro_day_limit,
            )
            .with_monthly_cents(config.pro_monthly_cents);
            if let Some(id) = &config.pro_product_id {
                pro = pro.with_product_id(id);
            }
            catalog = catalog.with_tier(pro);
        }

        if free_slug != "enterprise" {
            let mut enterprise = PlanTier::new(
                "enterprise",
                "Enterprise",
                20,
                config.enterprise_minute_limit,
                config.enterprise_day_limit,
            )
            .with_monthly_cents(config.enterprise_monthly_cents);
            if let Some(id) = &config.enterprise_product_id {
                enterprise = enterprise.with_product_id(id);
            }
            catalog = catalog.with_tier(enterprise);
        }
        catalog
    }

    /// Inserts or replaces a tier in the catalog.
    #[must_use]
    pub fn with_tier(mut self, tier: PlanTier) -> Self {
        self.tiers.insert(tier.slug.clone(), tier);
        self
    }

    /// Slug of the fallback unsubscribed tier (e.g. `"free"`).
    #[must_use]
    pub fn free_slug(&self) -> &str {
        &self.free_slug
    }

    /// Looks up a tier by slug.
    #[must_use]
    pub fn tier(&self, slug: &str) -> Option<&PlanTier> {
        self.tiers.get(slug)
    }

    /// Returns the free tier definition.
    #[must_use]
    pub fn free_tier(&self) -> &PlanTier {
        self.tiers
            .get(&self.free_slug)
            .expect("PlanCatalog always contains its free tier")
    }

    /// Returns whether `slug` is a known paid tier (distinct from the free tier).
    #[must_use]
    pub fn is_paid_tier(&self, slug: &str) -> bool {
        slug != self.free_slug && self.tiers.contains_key(slug)
    }

    /// Returns all paid tiers ordered from highest rank to lowest rank (tie-breaking by slug).
    #[must_use]
    pub fn paid_tiers_highest_first(&self) -> Vec<&PlanTier> {
        let mut paid: Vec<&PlanTier> = self
            .tiers
            .values()
            .filter(|tier| tier.slug != self.free_slug)
            .collect();
        paid.sort_by(|a, b| b.rank.cmp(&a.rank).then_with(|| b.slug.cmp(&a.slug)));
        paid
    }

    /// Maps a provider `product_id` to its configured paid tier, if any.
    #[must_use]
    pub fn tier_for_product(&self, product_id: &str) -> Option<&PlanTier> {
        self.paid_tiers_highest_first()
            .into_iter()
            .find(|tier| tier.product_id.as_deref() == Some(product_id))
    }

    /// Resolves `(minute_limit, day_limit)` for a plan slug, falling back to the free tier.
    #[must_use]
    pub fn limits_for(&self, slug: &str) -> (i64, i64) {
        let tier = self.tiers.get(slug).unwrap_or_else(|| self.free_tier());
        (tier.minute_limit, tier.day_limit)
    }

    /// Validates that no two paid tiers map to the same normalized provider product ID.
    pub fn validate(&self) -> Result<(), String> {
        let mut seen = std::collections::BTreeSet::new();
        for tier in self.tiers.values().filter(|t| t.slug != self.free_slug) {
            if let Some(pid) = tier.product_id.as_deref().map(str::trim).filter(|s| !s.is_empty())
                && !seen.insert(pid)
            {
                return Err(format!(
                    "Duplicate provider product_id '{pid}' mapped to multiple paid tiers."
                ));
            }
        }
        Ok(())
    }
}

/// Timings controlling grace periods, checkout reservation deadlines, and sync cadence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StateMachineTimings {
    pub grace_period_secs: i64,
    pub sync_interval_secs: i64,
    pub max_sync_backoff_secs: i64,
    pub stale_sync_secs: i64,
    pub checkout_reservation_ttl_secs: i64,
    pub checkout_stale_secs: i64,
}

impl Default for StateMachineTimings {
    fn default() -> Self {
        Self {
            grace_period_secs: DEFAULT_GRACE_PERIOD_SECS,
            sync_interval_secs: DEFAULT_SYNC_INTERVAL_SECS,
            max_sync_backoff_secs: DEFAULT_MAX_SYNC_BACKOFF_SECS,
            stale_sync_secs: DEFAULT_STALE_SYNC_SECS,
            checkout_reservation_ttl_secs: DEFAULT_CHECKOUT_RESERVATION_TTL_SECS,
            checkout_stale_secs: DEFAULT_CHECKOUT_STALE_SECS,
        }
    }
}

impl From<&SubscriptionsConfig> for StateMachineTimings {
    fn from(cfg: &SubscriptionsConfig) -> Self {
        Self {
            grace_period_secs: cfg.grace_period_secs,
            sync_interval_secs: cfg.sync_interval_secs,
            max_sync_backoff_secs: cfg.max_sync_backoff_secs,
            stale_sync_secs: cfg.stale_sync_secs,
            checkout_reservation_ttl_secs: cfg.checkout_reservation_ttl_secs,
            checkout_stale_secs: cfg.checkout_stale_secs,
        }
    }
}

/// Provider-agnostic subscription snapshot observed from Polar (or any billing backend).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlanSubscription {
    pub id: String,
    pub product_id: String,
    pub status: String,
    /// Unix epoch seconds for the end of the current billing period.
    pub current_period_end: i64,
    #[serde(default)]
    pub cancel_at_period_end: bool,
    #[serde(default)]
    pub ended_at: Option<i64>,
    #[serde(default)]
    pub ends_at: Option<i64>,
    #[serde(default)]
    pub amount: Option<i64>,
    #[serde(default)]
    pub currency: Option<String>,
}

/// Provider-agnostic checkout session snapshot observed during reconciliation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlanCheckout {
    pub id: String,
    pub url: String,
    pub status: String,
    /// Unix epoch seconds when the checkout expires.
    pub expires_at: i64,
    #[serde(default)]
    pub subscription_id: Option<String>,
}

/// Lookup result for the previously stored `subscription_id` when it is absent from `active`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrackedSubscription {
    /// No separate tracked subscription lookup was needed or performed.
    None,
    /// Provider returned 404 / not found for the tracked subscription ID.
    Missing,
    /// Provider returned the tracked subscription record.
    Found(PlanSubscription),
}

/// Complete provider observation of one account, read strictly outside any DB transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanObservation {
    /// Active/trialing subscriptions from customer state.
    pub active: Vec<PlanSubscription>,
    /// Stored or checkout-linked subscription when not present in `active`.
    pub tracked: TrackedSubscription,
    /// Open/recent checkout session if one was tracked or recovered.
    pub checkout: Option<PlanCheckout>,
}

impl PlanObservation {
    #[must_use]
    pub fn empty() -> Self {
        Self {
            active: Vec::new(),
            tracked: TrackedSubscription::None,
            checkout: None,
        }
    }
}

/// Local interpretation of a provider subscription status.
///
/// - `Entitled`: paid access until `paid_until`, then outage/dunning grace until `grace_until`.
/// - `Pending`: exists but never paid (`incomplete`); grants nothing and revokes nothing.
/// - `Ended`: authoritative cancellation/expiry; the only phase that downgrades access.
/// - `Unknown`: unrecognized provider status; preserves the last known state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionPhase {
    Entitled { paid_until: i64, grace_until: i64 },
    Pending,
    Ended,
    Unknown,
}

/// Maps a provider subscription record into an explicit [`SubscriptionPhase`].
#[must_use]
pub fn subscription_phase(
    subscription: &PlanSubscription,
    grace_period_secs: i64,
    now_secs: i64,
) -> SubscriptionPhase {
    let period_end = subscription.current_period_end;
    let with_grace = period_end.saturating_add(grace_period_secs.max(0));

    match subscription.status.trim() {
        "active" | "trialing" => SubscriptionPhase::Entitled {
            paid_until: period_end,
            // Renewal may land after current_period_end; cancel-at-period-end receives no grace.
            grace_until: if subscription.cancel_at_period_end {
                period_end
            } else {
                with_grace
            },
        },
        "past_due" => SubscriptionPhase::Entitled {
            paid_until: period_end,
            grace_until: if subscription.cancel_at_period_end {
                period_end
            } else {
                with_grace
            },
        },
        "canceled" => {
            let end = subscription
                .ended_at
                .or(subscription.ends_at)
                .unwrap_or(period_end);
            if end > now_secs {
                SubscriptionPhase::Entitled {
                    paid_until: end,
                    grace_until: end,
                }
            } else {
                SubscriptionPhase::Ended
            }
        }
        "incomplete" => SubscriptionPhase::Pending,
        "incomplete_expired" | "unpaid" => SubscriptionPhase::Ended,
        _ => SubscriptionPhase::Unknown,
    }
}

/// Highest entitled paid subscription chosen from observed provider subscriptions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedEntitlement {
    pub plan: String,
    pub paid_until: i64,
    pub grace_until: i64,
    pub paid_amount: Option<i64>,
    pub paid_currency: Option<String>,
    pub subscription_id: String,
}

/// Selects the highest-rank entitled tier among `subscriptions` whose `grace_until > now_secs`.
/// When multiple subscriptions match the same tier, chooses deterministically by greatest
/// `(paid_until, grace_until, subscription_id)` regardless of provider response order.
#[must_use]
pub fn resolve_plan_entitlement(
    subscriptions: &[PlanSubscription],
    catalog: &PlanCatalog,
    grace_period_secs: i64,
    now_secs: i64,
) -> Option<ResolvedEntitlement> {
    for tier in catalog.paid_tiers_highest_first() {
        let Some(expected_product_id) = tier.product_id.as_deref() else {
            continue;
        };
        let mut best: Option<ResolvedEntitlement> = None;
        for sub in subscriptions {
            if sub.product_id != expected_product_id {
                continue;
            }
            if let SubscriptionPhase::Entitled {
                paid_until,
                grace_until,
            } = subscription_phase(sub, grace_period_secs, now_secs)
                && grace_until > now_secs
            {
                let replace = match &best {
                    None => true,
                    Some(current) => {
                        (paid_until, grace_until, sub.id.as_str())
                            > (
                                current.paid_until,
                                current.grace_until,
                                current.subscription_id.as_str(),
                            )
                    }
                };
                if replace {
                    best = Some(ResolvedEntitlement {
                        plan: tier.slug.clone(),
                        paid_until,
                        grace_until,
                        paid_amount: sub.amount,
                        paid_currency: sub.currency.clone(),
                        subscription_id: sub.id.clone(),
                    });
                }
            }
        }
        if best.is_some() {
            return best;
        }
    }
    None
}

/// Checks whether a list of subscriptions contains an active, unexpired subscription for `product_id`
/// (ported from `usage-access.ts`).
#[must_use]
pub fn has_usage_subscription(
    subscriptions: &[PlanSubscription],
    product_id: Option<&str>,
    now_secs: i64,
) -> bool {
    let Some(product_id) = product_id.filter(|id| !id.trim().is_empty()) else {
        return false;
    };
    subscriptions.iter().any(|sub| {
        sub.product_id == product_id && sub.status == "active" && sub.current_period_end > now_secs
    })
}

/// Persisted entitlement row matching the `plan_entitlements` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlanEntitlementRecord {
    pub user_id: String,
    pub plan: String,
    pub paid_until: Option<i64>,
    pub grace_until: Option<i64>,
    pub paid_amount: Option<i64>,
    pub paid_currency: Option<String>,
    pub subscription_id: Option<String>,
    pub checkout_id: Option<String>,
    pub checkout_plan: Option<String>,
    pub checkout_url: Option<String>,
    pub checkout_expires_at: Option<i64>,
    pub checkout_pending_at: Option<i64>,
    pub synced_at: Option<i64>,
    pub sync_failures: i32,
    pub sync_failed_at: Option<i64>,
    pub sync_error: Option<String>,
    pub next_sync_at: Option<i64>,
}

impl PlanEntitlementRecord {
    #[must_use]
    pub fn free(user_id: impl Into<String>) -> Self {
        Self::with_plan(user_id, DEFAULT_FREE_PLAN_SLUG)
    }

    #[must_use]
    pub fn with_plan(user_id: impl Into<String>, plan: impl Into<String>) -> Self {
        Self {
            user_id: user_id.into(),
            plan: plan.into(),
            paid_until: None,
            grace_until: None,
            paid_amount: None,
            paid_currency: None,
            subscription_id: None,
            checkout_id: None,
            checkout_plan: None,
            checkout_url: None,
            checkout_expires_at: None,
            checkout_pending_at: None,
            synced_at: None,
            sync_failures: 0,
            sync_failed_at: None,
            sync_error: None,
            next_sync_at: None,
        }
    }

    /// Derives the current checkout lifecycle state (`None -> Reserved -> Open -> Verifying -> Active`).
    #[must_use]
    pub fn checkout_state(&self) -> CheckoutLifecycleState {
        if let Some(sub_id) = &self.subscription_id {
            if self.paid_until.is_some() {
                return CheckoutLifecycleState::Active {
                    subscription_id: sub_id.clone(),
                };
            }
            return CheckoutLifecycleState::Verifying {
                subscription_id: sub_id.clone(),
            };
        }
        if let Some(checkout_id) = &self.checkout_id {
            return CheckoutLifecycleState::Open {
                checkout_id: checkout_id.clone(),
                url: self.checkout_url.clone().unwrap_or_default(),
                plan: self.checkout_plan.clone(),
                expires_at: self.checkout_expires_at,
            };
        }
        if let Some(pending_at) = self.checkout_pending_at {
            return CheckoutLifecycleState::Reserved {
                pending_at,
                plan: self.checkout_plan.clone(),
            };
        }
        CheckoutLifecycleState::None
    }

    /// Applies an [`EntitlementPatch`] in-memory and returns the resulting record.
    #[must_use]
    pub fn apply_patch(&self, patch: &EntitlementPatch) -> Self {
        let mut next = self.clone();
        if let Some(plan) = &patch.plan {
            next.plan = plan.clone();
        }
        patch.paid_until.apply(&mut next.paid_until);
        patch.grace_until.apply(&mut next.grace_until);
        patch.paid_amount.apply(&mut next.paid_amount);
        patch.paid_currency.apply(&mut next.paid_currency);
        patch.subscription_id.apply(&mut next.subscription_id);
        patch.checkout_id.apply(&mut next.checkout_id);
        patch.checkout_plan.apply(&mut next.checkout_plan);
        patch.checkout_url.apply(&mut next.checkout_url);
        patch
            .checkout_expires_at
            .apply(&mut next.checkout_expires_at);
        patch
            .checkout_pending_at
            .apply(&mut next.checkout_pending_at);
        patch.synced_at.apply(&mut next.synced_at);
        if let Some(failures) = patch.sync_failures {
            next.sync_failures = failures;
        }
        patch.sync_failed_at.apply(&mut next.sync_failed_at);
        patch.sync_error.apply(&mut next.sync_error);
        patch.next_sync_at.apply(&mut next.next_sync_at);
        next
    }
}

/// Explicit checkout lifecycle state: `None -> Reserved -> Open -> Verifying -> Active`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum CheckoutLifecycleState {
    None,
    Reserved {
        pending_at: i64,
        plan: Option<String>,
    },
    Open {
        checkout_id: String,
        url: String,
        plan: Option<String>,
        expires_at: Option<i64>,
    },
    /// Checkout handed off a subscription ID that has not yet been confirmed as entitled.
    Verifying {
        subscription_id: String,
    },
    Active {
        subscription_id: String,
    },
}

/// Effective runtime access state for a user.
///
/// Sync freshness is deliberately NOT part of entitlement evaluation: a failing sync or
/// provider outage never downgrades a paying customer; only an authoritative end or grace
/// expiry transitions access back to free.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum EntitlementState {
    Free,
    Paid { plan: String, until: i64 },
    Grace { plan: String, until: i64 },
}

impl EntitlementState {
    #[must_use]
    pub fn is_paid_or_grace(&self) -> bool {
        !matches!(self, Self::Free)
    }

    #[must_use]
    pub fn plan_slug<'a>(&'a self, free_slug: &'a str) -> &'a str {
        match self {
            Self::Free => free_slug,
            Self::Paid { plan, .. } | Self::Grace { plan, .. } => plan.as_str(),
        }
    }
}

/// Computes the effective [`EntitlementState`] from stored access data.
#[must_use]
pub fn entitlement_state(
    access: Option<&PlanEntitlementRecord>,
    catalog: &PlanCatalog,
    now_secs: i64,
) -> EntitlementState {
    let Some(access) = access else {
        return EntitlementState::Free;
    };
    if !catalog.is_paid_tier(&access.plan) {
        return EntitlementState::Free;
    }
    let Some(paid_until) = access.paid_until else {
        return EntitlementState::Free;
    };
    if paid_until > now_secs {
        return EntitlementState::Paid {
            plan: access.plan.clone(),
            until: paid_until,
        };
    }
    if let Some(grace_until) = access.grace_until
        && grace_until > now_secs
    {
        return EntitlementState::Grace {
            plan: access.plan.clone(),
            until: grace_until,
        };
    }
    EntitlementState::Free
}

/// Convenience helper returning the active plan slug (`free` or the active paid tier slug).
#[must_use]
pub fn active_plan_slug(
    access: Option<&PlanEntitlementRecord>,
    catalog: &PlanCatalog,
    now_secs: i64,
) -> String {
    entitlement_state(access, catalog, now_secs)
        .plan_slug(catalog.free_slug())
        .to_owned()
}

/// Tri-state field update used in [`EntitlementPatch`] so untouched fields remain preserved.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum FieldPatch<T> {
    #[default]
    Keep,
    Set(T),
    Clear,
}

impl<T: Clone> FieldPatch<T> {
    #[must_use]
    pub fn from_option(value: Option<T>) -> Self {
        match value {
            Some(v) => Self::Set(v),
            None => Self::Clear,
        }
    }

    pub fn apply(&self, target: &mut Option<T>) {
        match self {
            Self::Keep => {}
            Self::Set(v) => *target = Some(v.clone()),
            Self::Clear => *target = None,
        }
    }
}

/// Atomic state transition patch emitted by [`next_entitlement_patch`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EntitlementPatch {
    pub plan: Option<String>,
    pub paid_until: FieldPatch<i64>,
    pub grace_until: FieldPatch<i64>,
    pub paid_amount: FieldPatch<i64>,
    pub paid_currency: FieldPatch<String>,
    pub subscription_id: FieldPatch<String>,
    pub checkout_id: FieldPatch<String>,
    pub checkout_plan: FieldPatch<String>,
    pub checkout_url: FieldPatch<String>,
    pub checkout_expires_at: FieldPatch<i64>,
    pub checkout_pending_at: FieldPatch<i64>,
    pub synced_at: FieldPatch<i64>,
    pub sync_failures: Option<i32>,
    pub sync_failed_at: FieldPatch<i64>,
    pub sync_error: FieldPatch<String>,
    pub next_sync_at: FieldPatch<i64>,
}

impl EntitlementPatch {
    fn clear_checkout(&mut self) {
        self.checkout_expires_at = FieldPatch::Clear;
        self.checkout_id = FieldPatch::Clear;
        self.checkout_pending_at = FieldPatch::Clear;
        self.checkout_plan = FieldPatch::Clear;
        self.checkout_url = FieldPatch::Clear;
    }

    fn set_free(&mut self, free_slug: &str) {
        self.plan = Some(free_slug.to_owned());
        self.paid_until = FieldPatch::Clear;
        self.grace_until = FieldPatch::Clear;
        self.paid_amount = FieldPatch::Clear;
        self.paid_currency = FieldPatch::Clear;
        self.subscription_id = FieldPatch::Clear;
    }
}

enum SubscriptionOutcome {
    Entitled(ResolvedEntitlement),
    Ended { warning: Option<String> },
    Keep { warning: Option<String> },
}

fn evaluate_subscription_outcome(
    previous: Option<&PlanEntitlementRecord>,
    observed: &PlanObservation,
    catalog: &PlanCatalog,
    timings: &StateMachineTimings,
    now_secs: i64,
) -> SubscriptionOutcome {
    let grace_period_secs = timings.grace_period_secs;
    match &observed.tracked {
        TrackedSubscription::Missing => {
            let warning = Some("Tracked subscription not found in billing provider".to_owned());
            if let Some(entitlement) =
                resolve_plan_entitlement(&observed.active, catalog, grace_period_secs, now_secs)
            {
                return SubscriptionOutcome::Entitled(entitlement);
            }
            // If the missing subscription ID came from a newly paid checkout (eventual consistency
            // 404 right after checkout confirmation), or is still within its bounded handoff
            // verification window across multiple refreshes, keep state so targeted recovery works.
            let newly_handed_off = previous
                .and_then(|p| p.subscription_id.as_deref())
                .is_none()
                && observed
                    .checkout
                    .as_ref()
                    .and_then(|c| c.subscription_id.as_deref())
                    .is_some();
            let verifying_handoff = previous.is_some_and(|p| {
                p.subscription_id.is_some()
                    && p.paid_until.is_none()
                    && p.checkout_pending_at.is_some_and(|ts| {
                        ts.saturating_add(timings.checkout_reservation_ttl_secs) > now_secs
                    })
            });
            if newly_handed_off || verifying_handoff {
                return SubscriptionOutcome::Keep { warning };
            }
            let expired = entitlement_state(previous, catalog, now_secs) == EntitlementState::Free;
            if expired {
                SubscriptionOutcome::Ended { warning }
            } else {
                SubscriptionOutcome::Keep { warning }
            }
        }
        TrackedSubscription::Found(tracked) => {
            let mut all = Vec::with_capacity(observed.active.len() + 1);
            all.extend(observed.active.iter().cloned());
            all.push(tracked.clone());
            if let Some(entitlement) =
                resolve_plan_entitlement(&all, catalog, grace_period_secs, now_secs)
            {
                return SubscriptionOutcome::Entitled(entitlement);
            }
            match subscription_phase(tracked, grace_period_secs, now_secs) {
                SubscriptionPhase::Ended => SubscriptionOutcome::Ended { warning: None },
                SubscriptionPhase::Unknown => SubscriptionOutcome::Keep {
                    warning: Some(format!("Unknown subscription status {}", tracked.status)),
                },
                SubscriptionPhase::Entitled { .. } | SubscriptionPhase::Pending => {
                    SubscriptionOutcome::Keep { warning: None }
                }
            }
        }
        TrackedSubscription::None => {
            if let Some(entitlement) =
                resolve_plan_entitlement(&observed.active, catalog, grace_period_secs, now_secs)
            {
                return SubscriptionOutcome::Entitled(entitlement);
            }
            SubscriptionOutcome::Keep { warning: None }
        }
    }
}

/// Computes the single authoritative transition for a `plan_entitlements` row after a successful
/// billing provider read.
///
/// - Paid state is replaced only by a newer entitlement or an authoritative end (subscription
///   ended, or missing from provider after paid+grace time ran out).
/// - Checkout lifecycle (`None -> Reserved -> Open -> Active | Cleared`) enforces both
///   `checkout_reservation_ttl_secs` (for reservations without a checkout) and
///   `checkout_stale_secs` (for open checkouts past expiry).
/// - Returns `None` when there was no previous row and no new entitlement to record.
#[must_use]
pub fn next_entitlement_patch(
    previous: Option<&PlanEntitlementRecord>,
    observed: &PlanObservation,
    catalog: &PlanCatalog,
    timings: &StateMachineTimings,
    now_secs: i64,
) -> Option<EntitlementPatch> {
    let outcome = evaluate_subscription_outcome(
        previous,
        observed,
        catalog,
        timings,
        now_secs,
    );

    if previous.is_none() && !matches!(outcome, SubscriptionOutcome::Entitled(_)) {
        return None;
    }

    let unresolved_warning = matches!(outcome, SubscriptionOutcome::Keep { warning: Some(_) });
    let sync_error = match &outcome {
        SubscriptionOutcome::Entitled(_) => FieldPatch::Clear,
        SubscriptionOutcome::Ended { warning } | SubscriptionOutcome::Keep { warning } => {
            FieldPatch::from_option(warning.clone())
        }
    };

    let mut patch = if unresolved_warning {
        // Keep the last clean `synced_at` timestamp when reconciliation remains unresolved
        // so `is_sync_stale()` surfaces prolonged missing/unknown observations, and back off retries.
        let next_failures = previous.map_or(1, |p| p.sync_failures.saturating_add(1));
        let delay = sync_backoff_secs(
            next_failures,
            timings.sync_interval_secs,
            timings.max_sync_backoff_secs,
        );
        EntitlementPatch {
            synced_at: FieldPatch::Keep,
            sync_failures: Some(next_failures),
            sync_failed_at: FieldPatch::Set(now_secs),
            sync_error,
            next_sync_at: FieldPatch::Set(now_secs.saturating_add(delay)),
            ..EntitlementPatch::default()
        }
    } else {
        EntitlementPatch {
            synced_at: FieldPatch::Set(now_secs),
            sync_failures: Some(0),
            sync_failed_at: FieldPatch::Clear,
            sync_error,
            next_sync_at: FieldPatch::Set(now_secs.saturating_add(timings.sync_interval_secs)),
            ..EntitlementPatch::default()
        }
    };

    let outcome_is_keep = matches!(outcome, SubscriptionOutcome::Keep { .. });
    match outcome {
        SubscriptionOutcome::Entitled(ent) => {
            patch.plan = Some(ent.plan);
            patch.paid_until = FieldPatch::Set(ent.paid_until);
            patch.grace_until = FieldPatch::Set(ent.grace_until);
            patch.paid_amount = FieldPatch::from_option(ent.paid_amount);
            patch.paid_currency = FieldPatch::from_option(ent.paid_currency);
            patch.subscription_id = FieldPatch::Set(ent.subscription_id);
        }
        SubscriptionOutcome::Ended { .. } => {
            patch.set_free(catalog.free_slug());
        }
        SubscriptionOutcome::Keep { .. } => {}
    }

    // Apply checkout transition.
    if !outcome_is_keep {
        patch.clear_checkout();
        return Some(patch);
    }

    match &observed.checkout {
        None => {
            if let Some(prev) = previous {
                if prev.checkout_id.is_some() {
                    // Missing/deleted open checkout: release once at or past its stored expiry + stale window
                    // so the user is never permanently locked out with CheckoutPendingVerification.
                    let ref_ts = prev.checkout_expires_at.or(prev.checkout_pending_at);
                    if let Some(ts) = ref_ts
                        && ts.saturating_add(timings.checkout_stale_secs) <= now_secs
                    {
                        patch.clear_checkout();
                    }
                } else if prev.subscription_id.is_none()
                    && let Some(pending_at) = prev.checkout_pending_at
                    && pending_at.saturating_add(timings.checkout_reservation_ttl_secs) <= now_secs
                {
                    patch.clear_checkout();
                }
            }
        }
        Some(checkout) => {
            if let Some(sub_id) = &checkout.subscription_id {
                // Paid checkout: hand off to the subscription even before it activates.
                // Retain a bounded handoff verification anchor in `checkout_pending_at` so
                // multiple transient provider 404s do not prematurely drop `subscription_id`.
                patch.clear_checkout();
                patch.subscription_id = FieldPatch::Set(sub_id.clone());
                patch.checkout_pending_at = FieldPatch::Set(now_secs);
            } else {
                let stale = checkout
                    .expires_at
                    .saturating_add(timings.checkout_stale_secs)
                    <= now_secs;
                let terminal = matches!(checkout.status.as_str(), "expired" | "failed");
                if stale || terminal {
                    patch.clear_checkout();
                } else {
                    patch.checkout_expires_at = FieldPatch::Set(checkout.expires_at);
                    patch.checkout_id = FieldPatch::Set(checkout.id.clone());
                    patch.checkout_url = FieldPatch::Set(checkout.url.clone());
                }
            }
        }
    }

    Some(patch)
}

/// Computes exponential sync retry backoff in seconds, clamped to `[base_interval_secs, max_backoff_secs]`.
///
/// - 1st failure → `base_interval_secs`
/// - 2nd failure → `2 * base_interval_secs`
/// - 3rd failure → `4 * base_interval_secs`
/// - Capped at `max_backoff_secs` (exponent clamped to `0..=10`).
#[must_use]
pub fn sync_backoff_secs(failures: i32, base_interval_secs: i64, max_backoff_secs: i64) -> i64 {
    let base = base_interval_secs.max(1);
    let max = max_backoff_secs.max(base);
    let exponent = failures.saturating_sub(1).clamp(0, 10) as u32;
    let multiplier = 1_i64 << exponent;
    base.saturating_mul(multiplier).min(max)
}

/// Returns `true` when an account with a subscription or active checkout has never been synced
/// or has not synced cleanly within `stale_after_secs`.
///
/// Useful for admin dashboards and alerting; does NOT revoke access.
#[must_use]
pub fn is_sync_stale(
    access: Option<&PlanEntitlementRecord>,
    now_secs: i64,
    stale_after_secs: i64,
) -> bool {
    let Some(access) = access else {
        return false;
    };
    let needs_sync = access.subscription_id.is_some()
        || access.checkout_id.is_some()
        || access.checkout_pending_at.is_some();
    if !needs_sync {
        return false;
    }
    match access.synced_at {
        None => true,
        Some(synced_at) => now_secs.saturating_sub(synced_at) > stale_after_secs.max(0),
    }
}
