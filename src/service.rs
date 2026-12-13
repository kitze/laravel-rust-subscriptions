use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use laravel::db::{self, Transaction};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::Instant;

use crate::config::SubscriptionsConfig;
use crate::entitlement::{
    EntitlementPatch, EntitlementState, FieldPatch, PlanCatalog, PlanCheckout,
    PlanEntitlementRecord, PlanObservation, PlanSubscription, StateMachineTimings,
    TrackedSubscription, active_plan_slug, entitlement_state, is_sync_stale,
    next_entitlement_patch, sync_backoff_secs,
};
use crate::error::SubscriptionsError;
use crate::limits::{
    AccountLimitOutcome, DAY_WINDOW_SECS, DailyUsageRecord, MINUTE_WINDOW_SECS, RequestBucket,
    WINDOW_KIND_BILLING_MINUTE, WINDOW_KIND_DAY, WINDOW_KIND_MINUTE, WindowLimitOutcome,
    consume_window_in_tx, consume_window_limit, unix_secs_to_utc_date, validate_owner_id,
    validate_utc_date,
};

const MAX_SYNC_ERROR_CHARS: usize = 300;
const MAX_OPTIMISTIC_RETRIES: usize = 3;

/// Provider abstraction for reading subscription and checkout state (e.g. backed by `PolarClient`).
pub trait PlanGateway: Send + Sync {
    /// Returns active/trialing subscriptions for `user_id`.
    fn active_subscriptions(
        &self,
        user_id: &str,
    ) -> impl Future<Output = Result<Vec<PlanSubscription>, String>> + Send;

    /// Fetches a specific subscription by ID; returns `Ok(None)` when the provider returns 404.
    fn subscription(
        &self,
        subscription_id: &str,
    ) -> impl Future<Output = Result<Option<PlanSubscription>, String>> + Send;

    /// Fetches a checkout session by ID; returns `Ok(None)` if not found.
    fn checkout(
        &self,
        checkout_id: &str,
    ) -> impl Future<Output = Result<Option<PlanCheckout>, String>> + Send;

    /// Attempts to recover an unrecorded checkout created after `pending_since_secs`.
    fn recover_checkout(
        &self,
        user_id: &str,
        pending_since_secs: i64,
    ) -> impl Future<Output = Result<Option<PlanCheckout>, String>> + Send;
}

/// Newly created provider checkout returned to [`SubscriptionService::reserve_checkout`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatedCheckout {
    pub id: String,
    pub url: String,
    /// Unix epoch seconds when the checkout expires.
    pub expires_at: i64,
}

/// Distinguishes authoritative provider rejections (safe to release reservation) from ambiguous
/// network/timeout errors (reservation MUST remain pending until reconciled).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckoutCreateError {
    /// Provider authoritatively rejected the checkout request (e.g. 4xx validation error);
    /// safe to release the pending reservation immediately.
    Rejected(String),
    /// Provider response was lost, timed out, or returned 5xx; a checkout may still have been
    /// created, so keep the reservation until sync recovers or TTL expires.
    Uncertain(String),
}

/// Returned by [`SubscriptionService::reserve_checkout`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckoutReservationResult {
    pub url: String,
    pub reused: bool,
}

/// Summary returned by [`SubscriptionService::refresh_due_plans`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RefreshReport {
    pub synced: usize,
    pub failed: usize,
    pub deferred: usize,
}

/// Per-user in-process async mutex registry so concurrent local sync/checkout races serialize
/// cleanly on both SQLite and PostgreSQL.
#[derive(Debug, Default)]
struct UserLocks {
    locks: Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
}

impl UserLocks {
    fn lock_for(&self, user_id: &str) -> Arc<AsyncMutex<()>> {
        let mut map = self.locks.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = map.get(user_id).and_then(Weak::upgrade) {
            return existing;
        }
        // Opportunistically prune dead entries when map grows.
        if map.len() > 256 {
            map.retain(|_, weak| weak.strong_count() > 0);
        }
        let fresh = Arc::new(AsyncMutex::new(()));
        map.insert(user_id.to_owned(), Arc::downgrade(&fresh));
        fresh
    }
}

/// DB-backed service orchestrating recurring SaaS entitlements, checkout reservations,
/// resilient provider syncs, daily usage metering, and atomic account-wide hard-cap limits.
#[derive(Debug, Clone)]
pub struct SubscriptionService {
    config: SubscriptionsConfig,
    catalog: PlanCatalog,
    timings: StateMachineTimings,
    user_locks: Arc<UserLocks>,
}

fn sanitize_error(msg: &str) -> String {
    msg.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(MAX_SYNC_ERROR_CHARS)
        .collect()
}

fn same_basis(a: Option<&PlanEntitlementRecord>, b: Option<&PlanEntitlementRecord>) -> bool {
    a == b
}

fn parse_entitlement_row(row: &db::Row) -> Result<PlanEntitlementRecord, SubscriptionsError> {
    Ok(PlanEntitlementRecord {
        user_id: row.try_get("user_id")?,
        plan: row.try_get("plan")?,
        paid_until: row.try_get("paid_until")?,
        grace_until: row.try_get("grace_until")?,
        paid_amount: row.try_get("paid_amount")?,
        paid_currency: row.try_get("paid_currency")?,
        subscription_id: row.try_get("subscription_id")?,
        checkout_id: row.try_get("checkout_id")?,
        checkout_plan: row.try_get("checkout_plan")?,
        checkout_url: row.try_get("checkout_url")?,
        checkout_expires_at: row.try_get("checkout_expires_at")?,
        checkout_pending_at: row.try_get("checkout_pending_at")?,
        synced_at: row.try_get("synced_at")?,
        sync_failures: row.try_get("sync_failures")?,
        sync_failed_at: row.try_get("sync_failed_at")?,
        sync_error: row.try_get("sync_error")?,
        next_sync_at: row.try_get("next_sync_at")?,
    })
}

async fn find_entitlement_in_tx(
    tx: &mut Transaction<'_>,
    user_id: &str,
) -> Result<Option<PlanEntitlementRecord>, SubscriptionsError> {
    let row = db::query!(
        tx,
        "SELECT user_id, plan, paid_until, grace_until, paid_amount, paid_currency,
                subscription_id, checkout_id, checkout_plan, checkout_url,
                checkout_expires_at, checkout_pending_at, synced_at, sync_failures,
                sync_failed_at, sync_error, next_sync_at
         FROM plan_entitlements
         WHERE user_id = {user_id}
         LIMIT 1"
    )
    .select_one()
    .await?;

    row.as_ref().map(parse_entitlement_row).transpose()
}

fn is_already_subscribed(
    existing: &PlanEntitlementRecord,
    catalog: &PlanCatalog,
    now_secs: i64,
) -> bool {
    existing.subscription_id.is_some()
        || entitlement_state(Some(existing), catalog, now_secs) != EntitlementState::Free
}

async fn lock_or_create_entitlement_row_in_tx(
    tx: &mut Transaction<'_>,
    user_id: &str,
    free_slug: &str,
) -> Result<(), SubscriptionsError> {
    let now_ts = laravel::now().timestamp();
    db::query!(
        tx,
        "INSERT INTO plan_entitlements (user_id, plan, sync_failures, created_at, updated_at)
         VALUES ({user_id}, {free_slug}, 0, {now_ts}, {now_ts})
         ON CONFLICT (user_id) DO NOTHING"
    )
    .insert()
    .await?;

    db::query!(
        tx,
        "UPDATE plan_entitlements SET updated_at = updated_at WHERE user_id = {user_id}"
    )
    .update()
    .await?;

    Ok(())
}

async fn insert_entitlement_if_absent_in_tx(
    tx: &mut Transaction<'_>,
    record: &PlanEntitlementRecord,
) -> Result<bool, SubscriptionsError> {
    let now_ts = laravel::now().timestamp();
    let user_id = record.user_id.as_str();
    let plan = record.plan.as_str();
    let paid_until = record.paid_until;
    let grace_until = record.grace_until;
    let paid_amount = record.paid_amount;
    let paid_currency = record.paid_currency.as_deref();
    let subscription_id = record.subscription_id.as_deref();
    let checkout_id = record.checkout_id.as_deref();
    let checkout_plan = record.checkout_plan.as_deref();
    let checkout_url = record.checkout_url.as_deref();
    let checkout_expires_at = record.checkout_expires_at;
    let checkout_pending_at = record.checkout_pending_at;
    let synced_at = record.synced_at;
    let sync_failures = record.sync_failures;
    let sync_failed_at = record.sync_failed_at;
    let sync_error = record.sync_error.as_deref();
    let next_sync_at = record.next_sync_at;

    let inserted = db::query!(
        tx,
        "INSERT INTO plan_entitlements (
            user_id, plan, paid_until, grace_until, paid_amount, paid_currency,
            subscription_id, checkout_id, checkout_plan, checkout_url,
            checkout_expires_at, checkout_pending_at, synced_at, sync_failures,
            sync_failed_at, sync_error, next_sync_at, created_at, updated_at
         ) VALUES (
            {user_id}, {plan}, {paid_until}, {grace_until}, {paid_amount}, {paid_currency},
            {subscription_id}, {checkout_id}, {checkout_plan}, {checkout_url},
            {checkout_expires_at}, {checkout_pending_at}, {synced_at}, {sync_failures},
            {sync_failed_at}, {sync_error}, {next_sync_at}, {now_ts}, {now_ts}
         )
         ON CONFLICT (user_id) DO NOTHING
         RETURNING user_id"
    )
    .select_one()
    .await?;

    Ok(inserted.is_some())
}

async fn upsert_entitlement_in_tx(
    tx: &mut Transaction<'_>,
    record: &PlanEntitlementRecord,
) -> Result<(), SubscriptionsError> {
    let now_ts = laravel::now().timestamp();
    let user_id = record.user_id.as_str();
    let plan = record.plan.as_str();
    let paid_until = record.paid_until;
    let grace_until = record.grace_until;
    let paid_amount = record.paid_amount;
    let paid_currency = record.paid_currency.as_deref();
    let subscription_id = record.subscription_id.as_deref();
    let checkout_id = record.checkout_id.as_deref();
    let checkout_plan = record.checkout_plan.as_deref();
    let checkout_url = record.checkout_url.as_deref();
    let checkout_expires_at = record.checkout_expires_at;
    let checkout_pending_at = record.checkout_pending_at;
    let synced_at = record.synced_at;
    let sync_failures = record.sync_failures;
    let sync_failed_at = record.sync_failed_at;
    let sync_error = record.sync_error.as_deref();
    let next_sync_at = record.next_sync_at;

    db::query!(
        tx,
        "INSERT INTO plan_entitlements (
            user_id, plan, paid_until, grace_until, paid_amount, paid_currency,
            subscription_id, checkout_id, checkout_plan, checkout_url,
            checkout_expires_at, checkout_pending_at, synced_at, sync_failures,
            sync_failed_at, sync_error, next_sync_at, created_at, updated_at
         ) VALUES (
            {user_id}, {plan}, {paid_until}, {grace_until}, {paid_amount}, {paid_currency},
            {subscription_id}, {checkout_id}, {checkout_plan}, {checkout_url},
            {checkout_expires_at}, {checkout_pending_at}, {synced_at}, {sync_failures},
            {sync_failed_at}, {sync_error}, {next_sync_at}, {now_ts}, {now_ts}
         )
         ON CONFLICT (user_id) DO UPDATE SET
            plan = {plan},
            paid_until = {paid_until},
            grace_until = {grace_until},
            paid_amount = {paid_amount},
            paid_currency = {paid_currency},
            subscription_id = {subscription_id},
            checkout_id = {checkout_id},
            checkout_plan = {checkout_plan},
            checkout_url = {checkout_url},
            checkout_expires_at = {checkout_expires_at},
            checkout_pending_at = {checkout_pending_at},
            synced_at = {synced_at},
            sync_failures = {sync_failures},
            sync_failed_at = {sync_failed_at},
            sync_error = {sync_error},
            next_sync_at = {next_sync_at},
            updated_at = {now_ts}"
    )
    .insert()
    .await?;

    Ok(())
}

impl SubscriptionService {
    /// Creates a new [`SubscriptionService`] using the default catalog derived from `config`.
    #[must_use]
    pub fn new(config: SubscriptionsConfig) -> Self {
        let catalog = PlanCatalog::from_config(&config);
        let timings = StateMachineTimings::from(&config);
        Self {
            config,
            catalog,
            timings,
            user_locks: Arc::new(UserLocks::default()),
        }
    }

    /// Validating constructor for [`SubscriptionService`], rejecting invalid config or
    /// duplicate product mappings at startup.
    pub fn try_new(config: SubscriptionsConfig) -> Result<Self, SubscriptionsError> {
        config.validate().map_err(SubscriptionsError::InvalidConfig)?;
        let catalog = PlanCatalog::from_config(&config);
        catalog.validate().map_err(SubscriptionsError::InvalidConfig)?;
        let timings = StateMachineTimings::from(&config);
        Ok(Self {
            config,
            catalog,
            timings,
            user_locks: Arc::new(UserLocks::default()),
        })
    }

    /// Creates a new [`SubscriptionService`] with a custom [`PlanCatalog`] (e.g. `free`/`pro`/`studio`/`scale`).
    #[must_use]
    pub fn with_catalog(config: SubscriptionsConfig, catalog: PlanCatalog) -> Self {
        let timings = StateMachineTimings::from(&config);
        Self {
            config,
            catalog,
            timings,
            user_locks: Arc::new(UserLocks::default()),
        }
    }

    /// Validating constructor for [`SubscriptionService`] with a custom [`PlanCatalog`].
    pub fn try_with_catalog(
        config: SubscriptionsConfig,
        catalog: PlanCatalog,
    ) -> Result<Self, SubscriptionsError> {
        config.validate().map_err(SubscriptionsError::InvalidConfig)?;
        catalog.validate().map_err(SubscriptionsError::InvalidConfig)?;
        let timings = StateMachineTimings::from(&config);
        Ok(Self {
            config,
            catalog,
            timings,
            user_locks: Arc::new(UserLocks::default()),
        })
    }

    #[must_use]
    pub fn config(&self) -> &SubscriptionsConfig {
        &self.config
    }

    #[must_use]
    pub fn catalog(&self) -> &PlanCatalog {
        &self.catalog
    }

    #[must_use]
    pub fn timings(&self) -> &StateMachineTimings {
        &self.timings
    }

    fn ensure_valid_config(&self) -> Result<(), SubscriptionsError> {
        self.config
            .validate()
            .map_err(SubscriptionsError::InvalidConfig)?;
        self.catalog
            .validate()
            .map_err(SubscriptionsError::InvalidConfig)
    }

    /// Fetches the persisted entitlement row for `user_id`, if any.
    pub async fn get_entitlement(
        &self,
        user_id: &str,
    ) -> Result<Option<PlanEntitlementRecord>, SubscriptionsError> {
        let user_id = validate_owner_id(user_id)?;
        let row = db::query!(
            "SELECT user_id, plan, paid_until, grace_until, paid_amount, paid_currency,
                    subscription_id, checkout_id, checkout_plan, checkout_url,
                    checkout_expires_at, checkout_pending_at, synced_at, sync_failures,
                    sync_failed_at, sync_error, next_sync_at
             FROM plan_entitlements
             WHERE user_id = {user_id}
             LIMIT 1"
        )
        .select_one()
        .await?;

        row.as_ref().map(parse_entitlement_row).transpose()
    }

    /// Resolves the user's current [`EntitlementState`] (`Free` / `Paid` / `Grace`) along with the
    /// stored row if present.
    pub async fn active_entitlement(
        &self,
        user_id: &str,
    ) -> Result<(EntitlementState, Option<PlanEntitlementRecord>), SubscriptionsError> {
        self.active_entitlement_at(user_id, laravel::now().timestamp().as_second())
            .await
    }

    /// Resolves the user's [`EntitlementState`] at an explicit unix timestamp (useful for testing).
    pub async fn active_entitlement_at(
        &self,
        user_id: &str,
        now_secs: i64,
    ) -> Result<(EntitlementState, Option<PlanEntitlementRecord>), SubscriptionsError> {
        let record = self.get_entitlement(user_id).await?;
        let state = entitlement_state(record.as_ref(), &self.catalog, now_secs);
        Ok((state, record))
    }

    /// Returns whether `user_id`'s stored subscription/checkout sync is stale at `now_secs`.
    pub async fn is_user_sync_stale(
        &self,
        user_id: &str,
        now_secs: i64,
    ) -> Result<bool, SubscriptionsError> {
        let record = self.get_entitlement(user_id).await?;
        Ok(is_sync_stale(
            record.as_ref(),
            now_secs,
            self.timings.stale_sync_secs,
        ))
    }

    /// Upserts an entitlement record directly (handy for backfills, admin overrides, or test fixtures).
    pub async fn upsert_entitlement(
        &self,
        record: &PlanEntitlementRecord,
    ) -> Result<(), SubscriptionsError> {
        let mut record = record.clone();
        record.user_id = validate_owner_id(&record.user_id)?;
        let tx_res: Result<(), laravel::Error> = db::transaction(async move |tx| {
            upsert_entitlement_in_tx(tx, &record)
                .await
                .map_err(laravel::Error::from)
        })
        .await;
        match tx_res {
            Ok(()) => Ok(()),
            Err(err) => {
                if let Some(domain_err) = err.downcast_ref::<SubscriptionsError>() {
                    return Err(clone_subscriptions_err(domain_err));
                }
                Err(err.into())
            }
        }
    }

    /// Records a failed provider sync with exponential backoff while leaving paid entitlements
    /// and checkout fields untouched.
    pub async fn record_sync_failure(
        &self,
        user_id: &str,
        message: &str,
        now_secs: i64,
    ) -> Result<(), SubscriptionsError> {
        self.record_sync_failure_inner(user_id, None, message, now_secs)
            .await
    }

    async fn record_sync_failure_if_basis(
        &self,
        user_id: &str,
        expected_basis: Option<&PlanEntitlementRecord>,
        message: &str,
        now_secs: i64,
    ) -> Result<(), SubscriptionsError> {
        self.record_sync_failure_inner(user_id, Some(expected_basis.cloned()), message, now_secs)
            .await
    }

    async fn record_sync_failure_inner(
        &self,
        user_id: &str,
        expected_basis: Option<Option<PlanEntitlementRecord>>,
        message: &str,
        now_secs: i64,
    ) -> Result<(), SubscriptionsError> {
        let user_id = validate_owner_id(user_id)?;
        let sanitized = sanitize_error(message);
        let base = self.timings.sync_interval_secs;
        let max_backoff = self.timings.max_sync_backoff_secs;
        let user_lock = self.user_locks.lock_for(&user_id);
        let _guard = user_lock.lock().await;

        let tx_res: Result<(), laravel::Error> = db::transaction(async move |tx| {
            let now_ts = laravel::now().timestamp();
            // Lock existing row before basis check or failure update.
            let locked = db::query!(
                tx,
                "UPDATE plan_entitlements SET updated_at = updated_at WHERE user_id = {user_id}"
            )
            .update()
            .await?;
            if locked == 0 {
                return Ok(());
            }

            if let Some(expected) = expected_basis {
                let current = find_entitlement_in_tx(tx, &user_id)
                    .await
                    .map_err(laravel::Error::from)?;
                if !same_basis(expected.as_ref(), current.as_ref()) {
                    // A newer sync or mutation already updated this row; ignore stale failure.
                    return Ok(());
                }
            }

            let row = db::query!(
                tx,
                "UPDATE plan_entitlements
                 SET sync_failures = CASE
                         WHEN sync_failures < 2147483647 THEN sync_failures + 1
                         ELSE sync_failures
                     END,
                     sync_failed_at = {now_secs},
                     sync_error = {sanitized},
                     updated_at = {now_ts}
                 WHERE user_id = {user_id}
                 RETURNING sync_failures"
            )
            .select_one()
            .await?;

            let Some(row) = row else {
                return Ok(());
            };
            let failures: i32 = row.try_get("sync_failures")?;
            let delay = sync_backoff_secs(failures, base, max_backoff);
            let next_sync_at = now_secs.saturating_add(delay);

            db::query!(
                tx,
                "UPDATE plan_entitlements
                 SET next_sync_at = {next_sync_at}
                 WHERE user_id = {user_id}"
            )
            .update()
            .await?;

            Ok(())
        })
        .await;

        match tx_res {
            Ok(()) => Ok(()),
            Err(err) => {
                if let Some(domain_err) = err.downcast_ref::<SubscriptionsError>() {
                    return Err(clone_subscriptions_err(domain_err));
                }
                Err(err.into())
            }
        }
    }

    /// Reads provider state outside any DB transaction, then applies [`next_entitlement_patch`]
    /// atomically if the row's basis (`subscription_id`, `checkout_id`, `checkout_pending_at`)
    /// has not changed underneath us.
    ///
    /// When the provider call fails, records exponential backoff via [`Self::record_sync_failure`]
    /// and returns `Err(SubscriptionsError::ProviderError(_))` without revoking paid access.
    pub async fn sync_plan<G: PlanGateway>(
        &self,
        user_id: &str,
        gateway: &G,
    ) -> Result<Option<PlanEntitlementRecord>, SubscriptionsError> {
        self.sync_plan_at(user_id, gateway, laravel::now().timestamp().as_second())
            .await
    }

    /// Deterministic-clock variant of [`Self::sync_plan`] for unit and integration testing.
    pub async fn sync_plan_at<G: PlanGateway>(
        &self,
        user_id: &str,
        gateway: &G,
        now_secs: i64,
    ) -> Result<Option<PlanEntitlementRecord>, SubscriptionsError> {
        self.ensure_valid_config()?;
        let user_id = validate_owner_id(user_id)?;

        for _attempt in 0..MAX_OPTIMISTIC_RETRIES {
            let previous = self.get_entitlement(&user_id).await?;
            let observed = match observe_gateway(gateway, &user_id, previous.as_ref()).await {
                Ok(obs) => obs,
                Err(err) => {
                    if let Err(record_err) = self
                        .record_sync_failure_if_basis(&user_id, previous.as_ref(), &err, now_secs)
                        .await
                    {
                        tracing::error!(
                            user_id = %user_id,
                            error = %record_err,
                            "failed to persist subscription sync failure"
                        );
                    }
                    return Err(SubscriptionsError::ProviderError(err));
                }
            };

            let user_lock = self.user_locks.lock_for(&user_id);
            let _guard = user_lock.lock().await;

            let user_for_tx = user_id.clone();
            let prev_for_tx = previous.clone();
            let catalog = self.catalog.clone();
            let timings = self.timings;

            let tx_res: Result<Option<Option<PlanEntitlementRecord>>, laravel::Error> =
                db::transaction(async move |tx| {
                    // Serialize multi-instance PostgreSQL writers on existing entitlement rows before
                    // reading so optimistic basis checks observe committed updates cleanly.
                    if prev_for_tx.is_some() {
                        db::query!(
                            tx,
                            "UPDATE plan_entitlements SET updated_at = updated_at WHERE user_id = {user_for_tx}"
                        )
                        .update()
                        .await?;
                    }
                    let current = find_entitlement_in_tx(tx, &user_for_tx)
                        .await
                        .map_err(laravel::Error::from)?;
                    if !same_basis(prev_for_tx.as_ref(), current.as_ref()) {
                        return Ok(None);
                    }
                    let Some(patch) = next_entitlement_patch(
                        current.as_ref(),
                        &observed,
                        &catalog,
                        &timings,
                        now_secs,
                    ) else {
                        return Ok(Some(current));
                    };
                    let was_absent = current.is_none();
                    let base = current.unwrap_or_else(|| {
                        PlanEntitlementRecord::with_plan(&user_for_tx, catalog.free_slug())
                    });
                    let updated = base.apply_patch(&patch);
                    if was_absent {
                        let inserted = insert_entitlement_if_absent_in_tx(tx, &updated)
                            .await
                            .map_err(laravel::Error::from)?;
                        if !inserted {
                            // Another writer created the row concurrently; retry against fresh basis.
                            return Ok(None);
                        }
                    } else {
                        upsert_entitlement_in_tx(tx, &updated)
                            .await
                            .map_err(laravel::Error::from)?;
                    }
                    Ok(Some(Some(updated)))
                })
                .await;

            let applied = match tx_res {
                Ok(value) => value,
                Err(err) => {
                    if let Some(domain_err) = err.downcast_ref::<SubscriptionsError>() {
                        return Err(clone_subscriptions_err(domain_err));
                    }
                    return Err(err.into());
                }
            };

            if let Some(final_record) = applied {
                return Ok(final_record);
            }
        }

        // Row kept changing under concurrent updates across all retries; do not report success.
        Err(SubscriptionsError::SyncConflict)
    }

    /// Background reconciliation queue for accounts with a subscription or in-flight checkout
    /// whose `next_sync_at` is null or `<= now_secs`.
    ///
    /// Each user is synced independently: a provider error on one user records exponential backoff
    /// and never blocks reconciling the rest of the batch.
    pub async fn refresh_due_plans<G: PlanGateway>(
        &self,
        gateway: &G,
        limit: usize,
        concurrency: usize,
        budget: Duration,
    ) -> Result<RefreshReport, SubscriptionsError> {
        self.refresh_due_plans_at(
            gateway,
            limit,
            concurrency,
            budget,
            laravel::now().timestamp().as_second(),
        )
        .await
    }

    /// Deterministic-clock variant of [`Self::refresh_due_plans`].
    pub async fn refresh_due_plans_at<G: PlanGateway>(
        &self,
        gateway: &G,
        limit: usize,
        concurrency: usize,
        budget: Duration,
        now_secs: i64,
    ) -> Result<RefreshReport, SubscriptionsError> {
        self.ensure_valid_config()?;
        let deadline = Instant::now() + budget;
        let take = i64::try_from(limit.clamp(1, 1000)).unwrap_or(100);
        let worker_count = concurrency.clamp(1, 32);

        // Atomically claim due accounts in a short DB transaction by advancing `next_sync_at`
        // to an expiring lease timestamp so concurrent refresh jobs across instances do not
        // duplicate provider requests for the same accounts.
        let lease_secs = i64::try_from(budget.as_secs().max(30)).unwrap_or(60);
        let claim_until = now_secs.saturating_add(lease_secs);

        let claimed_users: Vec<String> = match tokio::time::timeout_at(
            deadline,
            db::transaction(async move |tx| {
                let rows = db::query!(
                    tx,
                    "SELECT user_id FROM plan_entitlements
                     WHERE (subscription_id IS NOT NULL OR checkout_pending_at IS NOT NULL OR checkout_id IS NOT NULL)
                       AND (next_sync_at IS NULL OR next_sync_at <= {now_secs})
                     ORDER BY
                       CASE WHEN next_sync_at IS NULL THEN 0 ELSE 1 END ASC,
                       next_sync_at ASC,
                       CASE WHEN synced_at IS NULL THEN 0 ELSE 1 END ASC,
                       synced_at ASC
                     LIMIT {take}"
                )
                .select()
                .await?;

                let mut claimed = Vec::with_capacity(rows.len());
                for row in rows {
                    let uid: String = row.try_get("user_id")?;
                    let affected = db::query!(
                        tx,
                        "UPDATE plan_entitlements
                         SET next_sync_at = {claim_until}
                         WHERE user_id = {uid}
                           AND (next_sync_at IS NULL OR next_sync_at <= {now_secs})"
                    )
                    .update()
                    .await?;
                    if affected == 1 {
                        claimed.push(uid);
                    }
                }
                Ok(claimed)
            }),
        )
        .await
        {
            Ok(Ok(users)) => users,
            Ok(Err(err)) => return Err(err.into()),
            Err(_) => return Ok(RefreshReport::default()),
        };

        if claimed_users.is_empty() {
            return Ok(RefreshReport::default());
        }

        let total = claimed_users.len();
        let queue = Arc::new(AsyncMutex::new(claimed_users.into_iter()));
        let synced = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let failed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let conflict_deferred = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let mut futures = Vec::with_capacity(worker_count);
        for _ in 0..worker_count {
            let queue = Arc::clone(&queue);
            let synced = Arc::clone(&synced);
            let failed = Arc::clone(&failed);
            let conflict_deferred = Arc::clone(&conflict_deferred);
            futures.push(async move {
                loop {
                    if Instant::now() >= deadline {
                        break;
                    }
                    let next_user = {
                        let mut guard = queue.lock().await;
                        guard.next()
                    };
                    let Some(user_id) = next_user else {
                        break;
                    };
                    match tokio::time::timeout_at(
                        deadline,
                        self.sync_plan_at(&user_id, gateway, now_secs),
                    )
                    .await
                    {
                        Ok(Ok(_)) => {
                            synced.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        Ok(Err(SubscriptionsError::SyncConflict)) => {
                            conflict_deferred.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            let _ = db::query!(
                                "UPDATE plan_entitlements
                                 SET next_sync_at = {now_secs}
                                 WHERE user_id = {user_id} AND next_sync_at = {claim_until}"
                            )
                            .update()
                            .await;
                        }
                        Ok(Err(err)) => {
                            failed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            tracing::warn!(
                                user_id = %user_id,
                                error = %err,
                                "background plan sync failed"
                            );
                        }
                        Err(_) => {
                            failed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            tracing::warn!(
                                user_id = %user_id,
                                "background plan sync exceeded refresh budget"
                            );
                            let _ = tokio::time::timeout(
                                Duration::from_secs(2),
                                self.record_sync_failure(
                                    &user_id,
                                    "plan sync exceeded refresh budget",
                                    now_secs,
                                ),
                            )
                            .await;
                            break;
                        }
                    }
                }
            });
        }

        // Drive all workers concurrently on the current task without requiring `'static` on `gateway`.
        join_all_bounded(futures).await;

        // Release claim leases for any users left unprocessed in the queue so the next tick
        // picks them up immediately instead of waiting for lease expiry.
        let remaining: Vec<String> = {
            let mut guard = queue.lock().await;
            guard.by_ref().collect()
        };
        for uid in remaining {
            let _ = db::query!(
                "UPDATE plan_entitlements
                 SET next_sync_at = {now_secs}
                 WHERE user_id = {uid} AND next_sync_at = {claim_until}"
            )
            .update()
            .await;
        }

        let synced_count = synced.load(std::sync::atomic::Ordering::Relaxed);
        let failed_count = failed.load(std::sync::atomic::Ordering::Relaxed);
        let conflict_count = conflict_deferred.load(std::sync::atomic::Ordering::Relaxed);
        let deferred = total
            .saturating_sub(synced_count + failed_count)
            .max(conflict_count);

        Ok(RefreshReport {
            synced: synced_count,
            failed: failed_count,
            deferred,
        })
    }

    /// Atomically reserves a checkout (`None -> Reserved -> Open`) before invoking the external
    /// billing provider so concurrent requests can never create duplicate subscriptions.
    ///
    /// - Rejects if the user already has a `subscription_id` or an active paid/grace entitlement.
    /// - Reuses an open unexpired checkout if it is for the same `plan_slug`.
    /// - Rejects with [`SubscriptionsError::CheckoutPlanConflict`] if another plan has an open checkout.
    /// - Rejects with [`SubscriptionsError::CheckoutPendingVerification`] if a prior reservation
    ///   is still awaiting confirmation.
    /// - Releases the reservation ONLY when `create` returns `Err(CheckoutCreateError::Rejected(_))`;
    ///   ambiguous network errors (`Uncertain`) keep the reservation so sync can recover it.
    pub async fn reserve_checkout<F, Fut>(
        &self,
        user_id: &str,
        plan_slug: &str,
        create: F,
    ) -> Result<CheckoutReservationResult, SubscriptionsError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<CreatedCheckout, CheckoutCreateError>>,
    {
        self.reserve_checkout_at(
            user_id,
            plan_slug,
            laravel::now().timestamp().as_second(),
            create,
        )
        .await
    }

    /// Deterministic-clock variant of [`Self::reserve_checkout`].
    pub async fn reserve_checkout_at<F, Fut>(
        &self,
        user_id: &str,
        plan_slug: &str,
        now_secs: i64,
        create: F,
    ) -> Result<CheckoutReservationResult, SubscriptionsError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<CreatedCheckout, CheckoutCreateError>>,
    {
        self.reserve_checkout_idempotent_at(
            user_id,
            plan_slug,
            now_secs,
            None,
            move |_idempotency_key| create(),
        )
        .await
    }

    /// Checkout reservation variant that provides a stable per-reservation idempotency key
    /// (`chk:<user_id>:<plan_slug>:<pending_at>`) and optional provider timeout (mapping timeouts
    /// to [`SubscriptionsError::CheckoutUncertain`] while preserving the reservation for recovery).
    pub async fn reserve_checkout_idempotent_at<F, Fut>(
        &self,
        user_id: &str,
        plan_slug: &str,
        now_secs: i64,
        create_timeout: Option<Duration>,
        create: F,
    ) -> Result<CheckoutReservationResult, SubscriptionsError>
    where
        F: FnOnce(String) -> Fut,
        Fut: Future<Output = Result<CreatedCheckout, CheckoutCreateError>>,
    {
        self.ensure_valid_config()?;
        let user_id = validate_owner_id(user_id)?;
        let plan_slug = plan_slug.trim();
        if !self.catalog.is_paid_tier(plan_slug) {
            return Err(SubscriptionsError::PlanNotConfigured(plan_slug.to_owned()));
        }

        // Phase 1: Atomically lock the user's entitlement row at the DB level (preventing
        // multi-instance double-checkout races on PostgreSQL READ COMMITTED) and persist
        // `Reserved` before calling the external provider.
        let existing_url = {
            let user_lock = self.user_locks.lock_for(&user_id);
            let _guard = user_lock.lock().await;

            let user_for_tx = user_id.clone();
            let plan_for_tx = plan_slug.to_owned();
            let catalog = self.catalog.clone();

            let tx_res: Result<Option<String>, laravel::Error> = db::transaction(async move |tx| {
                let now_ts = laravel::now().timestamp();
                let free_slug = catalog.free_slug();

                lock_or_create_entitlement_row_in_tx(tx, &user_for_tx, free_slug)
                    .await
                    .map_err(laravel::Error::from)?;

                let access = find_entitlement_in_tx(tx, &user_for_tx)
                    .await
                    .map_err(laravel::Error::from)?;

                if let Some(ref existing) = access {
                    if is_already_subscribed(existing, &catalog, now_secs) {
                        return Err(SubscriptionsError::AlreadySubscribed.into());
                    }
                    if let (Some(url), Some(expires_at)) =
                        (&existing.checkout_url, existing.checkout_expires_at)
                        && expires_at > now_secs
                    {
                        if existing.checkout_plan.as_deref() != Some(plan_for_tx.as_str()) {
                            return Err(SubscriptionsError::CheckoutPlanConflict.into());
                        }
                        return Ok(Some(url.clone()));
                    }
                    if existing.checkout_pending_at.is_some() {
                        return Err(SubscriptionsError::CheckoutPendingVerification.into());
                    }
                }

                // Schedule immediate reconciliation (`next_sync_at = now_secs`) so the new
                // reservation never inherits unrelated prior backoff from free-tier syncs.
                let reserved = db::query!(
                    tx,
                    "UPDATE plan_entitlements
                     SET checkout_pending_at = {now_secs},
                         checkout_plan = {plan_for_tx},
                         checkout_id = NULL,
                         checkout_url = NULL,
                         checkout_expires_at = NULL,
                         next_sync_at = {now_secs},
                         updated_at = {now_ts}
                     WHERE user_id = {user_for_tx}
                       AND subscription_id IS NULL
                       AND checkout_pending_at IS NULL"
                )
                .update()
                .await?;

                if reserved != 1 {
                    return Err(SubscriptionsError::CheckoutPendingVerification.into());
                }
                Ok(None)
            })
            .await;

            match tx_res {
                Ok(url) => url,
                Err(err) => {
                    if let Some(domain_err) = err.downcast_ref::<SubscriptionsError>() {
                        return Err(clone_subscriptions_err(domain_err));
                    }
                    return Err(err.into());
                }
            }
        };

        if let Some(url) = existing_url {
            return Ok(CheckoutReservationResult { url, reused: true });
        }

        let idempotency_key = format!("chk:{user_id}:{plan_slug}:{now_secs}");

        // Phase 2: Invoke external billing provider outside any DB transaction/lock.
        let create_result = match create_timeout {
            Some(timeout) => match tokio::time::timeout(timeout, create(idempotency_key)).await {
                Ok(res) => res,
                Err(_) => Err(CheckoutCreateError::Uncertain(
                    "provider checkout creation timed out".into(),
                )),
            },
            None => create(idempotency_key).await,
        };

        let created = match create_result {
            Ok(co) => co,
            Err(CheckoutCreateError::Rejected(reason)) => {
                // Safe to clear ONLY our own reservation (`checkout_pending_at == now_secs`,
                // `checkout_plan == plan_slug`, no checkout/subscription attached yet).
                let user_lock = self.user_locks.lock_for(&user_id);
                let _guard = user_lock.lock().await;
                let user_for_tx = user_id.clone();
                let plan_for_tx = plan_slug.to_owned();
                let rollback_res = db::transaction(async move |tx| {
                    let now_ts = laravel::now().timestamp();
                    db::query!(
                        tx,
                        "UPDATE plan_entitlements
                         SET checkout_pending_at = NULL,
                             checkout_plan = NULL,
                             updated_at = {now_ts}
                         WHERE user_id = {user_for_tx}
                           AND subscription_id IS NULL
                           AND checkout_id IS NULL
                           AND checkout_pending_at = {now_secs}
                           AND checkout_plan = {plan_for_tx}"
                    )
                    .update()
                    .await?;
                    Ok(())
                })
                .await;

                if let Err(db_err) = rollback_res {
                    tracing::error!(
                        user_id = %user_id,
                        error = %db_err,
                        "failed to release checkout reservation after provider rejection"
                    );
                    return Err(SubscriptionsError::CheckoutUncertain(format!(
                        "checkout rejected ({reason}), but failed to release reservation"
                    )));
                }
                return Err(SubscriptionsError::CheckoutRejected(reason));
            }
            Err(CheckoutCreateError::Uncertain(reason)) => {
                // Keep `checkout_pending_at` so sync recovery can locate any created checkout.
                return Err(SubscriptionsError::CheckoutUncertain(reason));
            }
        };

        // Phase 3: Lock row, recheck full Phase-1 eligibility (including paid/grace entitlements
        // without a subscription_id), and transition ONLY our own `Reserved -> Open` row.
        let finalized = {
            let user_lock = self.user_locks.lock_for(&user_id);
            let _guard = user_lock.lock().await;
            let user_for_tx = user_id.clone();
            let plan_for_tx = plan_slug.to_owned();
            let catalog = self.catalog.clone();
            let checkout_id = created.id.clone();
            let checkout_url = created.url.clone();
            let expires_at = created.expires_at;

            let tx_res: Result<CheckoutReservationResult, laravel::Error> =
                db::transaction(async move |tx| {
                    let now_ts = laravel::now().timestamp();
                    db::query!(
                        tx,
                        "UPDATE plan_entitlements SET updated_at = updated_at WHERE user_id = {user_for_tx}"
                    )
                    .update()
                    .await?;

                    let current = find_entitlement_in_tx(tx, &user_for_tx)
                        .await
                        .map_err(laravel::Error::from)?;
                    let Some(existing) = current else {
                        return Err(SubscriptionsError::CheckoutPendingVerification.into());
                    };

                    if is_already_subscribed(&existing, &catalog, now_secs) {
                        return Err(SubscriptionsError::AlreadySubscribed.into());
                    }

                    // If reconciliation already recovered the exact same checkout while `create()`
                    // was awaiting the response, treat it as an idempotent success.
                    if existing.checkout_id.as_deref() == Some(checkout_id.as_str())
                        && existing.checkout_plan.as_deref() == Some(plan_for_tx.as_str())
                        && existing
                            .checkout_expires_at
                            .is_some_and(|stored_exp| stored_exp > now_secs)
                    {
                        return Ok(CheckoutReservationResult {
                            url: existing.checkout_url.unwrap_or(checkout_url),
                            reused: true,
                        });
                    }

                    if existing.checkout_id.is_some()
                        || existing.checkout_pending_at != Some(now_secs)
                        || existing.checkout_plan.as_deref() != Some(plan_for_tx.as_str())
                    {
                        return Err(SubscriptionsError::CheckoutPendingVerification.into());
                    }

                    let updated = db::query!(
                        tx,
                        "UPDATE plan_entitlements
                         SET checkout_id = {checkout_id},
                             checkout_url = {checkout_url},
                             checkout_expires_at = {expires_at},
                             updated_at = {now_ts}
                         WHERE user_id = {user_for_tx}
                           AND subscription_id IS NULL
                           AND checkout_id IS NULL
                           AND checkout_pending_at = {now_secs}
                           AND checkout_plan = {plan_for_tx}"
                    )
                    .update()
                    .await?;

                    if updated != 1 {
                        return Err(SubscriptionsError::CheckoutPendingVerification.into());
                    }

                    Ok(CheckoutReservationResult {
                        url: checkout_url,
                        reused: false,
                    })
                })
                .await;

            match tx_res {
                Ok(res) => res,
                Err(err) => {
                    if let Some(domain_err) = err.downcast_ref::<SubscriptionsError>() {
                        return Err(clone_subscriptions_err(domain_err));
                    }
                    return Err(err.into());
                }
            }
        };

        Ok(finalized)
    }

    /// Consumes account-wide hard-cap request quotas for `owner_id` across all API keys.
    ///
    /// - [`RequestBucket::Data`] reads the user's active plan (`Free` / `Pro` / `Enterprise` / custom)
    ///   and atomically enforces BOTH the `minute` and `day` hard caps in one transaction so a
    ///   rejected `day` cap does not falsely burn the `minute` counter.
    /// - [`RequestBucket::Billing`] enforces a dedicated `billing-minute` cap so users can always
    ///   reach billing and usage endpoints even after exhausting their data quota.
    pub async fn consume_request_limit(
        &self,
        owner_id: &str,
        bucket: RequestBucket,
    ) -> Result<AccountLimitOutcome, SubscriptionsError> {
        self.consume_request_limit_at(owner_id, bucket, laravel::now().timestamp().as_second())
            .await
    }

    /// Deterministic-clock variant of [`Self::consume_request_limit`].
    pub async fn consume_request_limit_at(
        &self,
        owner_id: &str,
        bucket: RequestBucket,
        now_secs: i64,
    ) -> Result<AccountLimitOutcome, SubscriptionsError> {
        self.ensure_valid_config()?;
        let owner_id = validate_owner_id(owner_id)?;

        match bucket {
            RequestBucket::Billing => {
                let outcome = consume_window_limit(
                    &owner_id,
                    WINDOW_KIND_BILLING_MINUTE,
                    MINUTE_WINDOW_SECS,
                    self.config.billing_minute_limit,
                    now_secs,
                )
                .await?;
                Ok(AccountLimitOutcome {
                    plan: "billing".to_owned(),
                    windows: vec![outcome],
                })
            }
            RequestBucket::Custom {
                window_kind,
                duration_secs,
                max_requests,
            } => {
                let outcome = consume_window_limit(
                    &owner_id,
                    &window_kind,
                    duration_secs,
                    max_requests,
                    now_secs,
                )
                .await?;
                Ok(AccountLimitOutcome {
                    plan: "custom".to_owned(),
                    windows: vec![outcome],
                })
            }
            RequestBucket::Data => {
                let catalog = self.catalog.clone();
                let owner_for_tx = owner_id.clone();

                let tx_res: Result<AccountLimitOutcome, laravel::Error> =
                    db::transaction(async move |tx| {
                        let access = find_entitlement_in_tx(tx, &owner_for_tx)
                            .await
                            .map_err(laravel::Error::from)?;
                        let plan = active_plan_slug(access.as_ref(), &catalog, now_secs);
                        let (minute_max, day_max) = catalog.limits_for(&plan);

                        let minute = consume_window_in_tx(
                            tx,
                            &owner_for_tx,
                            WINDOW_KIND_MINUTE,
                            MINUTE_WINDOW_SECS,
                            minute_max,
                            now_secs,
                        )
                        .await
                        .map_err(laravel::Error::from)?;

                        let day = consume_window_in_tx(
                            tx,
                            &owner_for_tx,
                            WINDOW_KIND_DAY,
                            DAY_WINDOW_SECS,
                            day_max,
                            now_secs,
                        )
                        .await
                        .map_err(laravel::Error::from)?;

                        Ok(AccountLimitOutcome {
                            plan,
                            windows: vec![minute, day],
                        })
                    })
                    .await;

                match tx_res {
                    Ok(outcome) => Ok(outcome),
                    Err(err) => {
                        if let Some(domain_err) = err.downcast_ref::<SubscriptionsError>() {
                            return Err(clone_subscriptions_err(domain_err));
                        }
                        Err(err.into())
                    }
                }
            }
        }
    }

    /// Consumes one unit from a single named fixed window directly.
    pub async fn consume_window(
        &self,
        owner_id: &str,
        window_kind: &str,
        duration_secs: i64,
        max_requests: i64,
        now_secs: i64,
    ) -> Result<WindowLimitOutcome, SubscriptionsError> {
        consume_window_limit(owner_id, window_kind, duration_secs, max_requests, now_secs).await
    }

    /// Atomically increments daily UTC usage counters in `plan_usage_daily`.
    pub async fn record_daily_usage(
        &self,
        owner_id: &str,
        requests_delta: i64,
        units_delta: i64,
    ) -> Result<DailyUsageRecord, SubscriptionsError> {
        let now_secs = laravel::now().timestamp().as_second();
        let utc_date = unix_secs_to_utc_date(now_secs);
        self.record_daily_usage_for_date(owner_id, &utc_date, requests_delta, units_delta)
            .await
    }

    /// Atomically increments daily usage for an explicit `YYYY-MM-DD` UTC date.
    pub async fn record_daily_usage_for_date(
        &self,
        owner_id: &str,
        utc_date: &str,
        requests_delta: i64,
        units_delta: i64,
    ) -> Result<DailyUsageRecord, SubscriptionsError> {
        let owner_id = validate_owner_id(owner_id)?;
        let utc_date = validate_utc_date(utc_date)?;
        if requests_delta < 0 || units_delta < 0 {
            return Err(SubscriptionsError::InvalidInput(
                "usage deltas must be >= 0".into(),
            ));
        }

        let max_requests = i64::MAX - requests_delta;
        let max_units = i64::MAX - units_delta;
        let now_ts = laravel::now().timestamp();
        let row = db::query!(
            "INSERT INTO plan_usage_daily (owner_id, utc_date, requests, units, created_at, updated_at)
             VALUES ({owner_id}, {utc_date}, {requests_delta}, {units_delta}, {now_ts}, {now_ts})
             ON CONFLICT (owner_id, utc_date) DO UPDATE SET
                 requests = plan_usage_daily.requests + {requests_delta},
                 units = plan_usage_daily.units + {units_delta},
                 updated_at = {now_ts}
             WHERE plan_usage_daily.requests <= {max_requests}
               AND plan_usage_daily.units <= {max_units}
             RETURNING requests, units"
        )
        .select_one()
        .await?
        .ok_or_else(|| SubscriptionsError::InvalidInput("daily usage counter overflow".into()))?;

        Ok(DailyUsageRecord {
            owner_id,
            utc_date,
            requests: row.try_get("requests")?,
            units: row.try_get("units")?,
        })
    }

    /// Reads daily UTC usage for `owner_id` on `utc_date` (`YYYY-MM-DD`), returning zeros if absent.
    pub async fn get_daily_usage(
        &self,
        owner_id: &str,
        utc_date: &str,
    ) -> Result<DailyUsageRecord, SubscriptionsError> {
        let owner_id = validate_owner_id(owner_id)?;
        let utc_date = validate_utc_date(utc_date)?;

        let row = db::query!(
            "SELECT requests, units FROM plan_usage_daily
             WHERE owner_id = {owner_id} AND utc_date = {utc_date}
             LIMIT 1"
        )
        .select_one()
        .await?;

        match row {
            Some(row) => Ok(DailyUsageRecord {
                owner_id,
                utc_date,
                requests: row.try_get("requests")?,
                units: row.try_get("units")?,
            }),
            None => Ok(DailyUsageRecord {
                owner_id,
                utc_date,
                requests: 0,
                units: 0,
            }),
        }
    }

    /// Applies an [`EntitlementPatch`] directly inside a row-locked transaction (handy for webhook
    /// handlers that already observed authoritative provider state).
    pub async fn apply_patch(
        &self,
        user_id: &str,
        patch: &EntitlementPatch,
    ) -> Result<PlanEntitlementRecord, SubscriptionsError> {
        let user_id = validate_owner_id(user_id)?;
        let user_lock = self.user_locks.lock_for(&user_id);
        let _guard = user_lock.lock().await;

        let patch = patch.clone();
        let free_slug = self.catalog.free_slug().to_owned();

        let tx_res: Result<PlanEntitlementRecord, laravel::Error> =
            db::transaction(async move |tx| {
                // Serialize multi-instance PostgreSQL writers before reading the row.
                lock_or_create_entitlement_row_in_tx(tx, &user_id, &free_slug)
                    .await
                    .map_err(laravel::Error::from)?;
                let current = find_entitlement_in_tx(tx, &user_id)
                    .await
                    .map_err(laravel::Error::from)?;
                let base = current
                    .unwrap_or_else(|| PlanEntitlementRecord::with_plan(&user_id, &free_slug));
                let updated = base.apply_patch(&patch);
                upsert_entitlement_in_tx(tx, &updated)
                    .await
                    .map_err(laravel::Error::from)?;
                Ok(updated)
            })
            .await;

        match tx_res {
            Ok(updated) => Ok(updated),
            Err(err) => {
                if let Some(domain_err) = err.downcast_ref::<SubscriptionsError>() {
                    return Err(clone_subscriptions_err(domain_err));
                }
                Err(err.into())
            }
        }
    }
}

async fn observe_gateway<G: PlanGateway>(
    gateway: &G,
    user_id: &str,
    previous: Option<&PlanEntitlementRecord>,
) -> Result<PlanObservation, String> {
    let active = gateway.active_subscriptions(user_id).await?;
    let checkout = if let Some(checkout_id) = previous.and_then(|p| p.checkout_id.as_deref()) {
        gateway.checkout(checkout_id).await?
    } else if let Some(pending_at) = previous.and_then(|p| p.checkout_pending_at) {
        gateway.recover_checkout(user_id, pending_at).await?
    } else {
        None
    };

    let tracked_id = previous
        .and_then(|p| p.subscription_id.as_deref())
        .or_else(|| checkout.as_ref().and_then(|c| c.subscription_id.as_deref()));

    let tracked = if let Some(id) = tracked_id
        && !active.iter().any(|sub| sub.id == id)
    {
        match gateway.subscription(id).await? {
            Some(sub) => TrackedSubscription::Found(sub),
            None => TrackedSubscription::Missing,
        }
    } else {
        TrackedSubscription::None
    };

    Ok(PlanObservation {
        active,
        tracked,
        checkout,
    })
}

pub(crate) fn clone_subscriptions_err(err: &SubscriptionsError) -> SubscriptionsError {
    match err {
        SubscriptionsError::AlreadySubscribed => SubscriptionsError::AlreadySubscribed,
        SubscriptionsError::CheckoutPlanConflict => SubscriptionsError::CheckoutPlanConflict,
        SubscriptionsError::CheckoutPendingVerification => {
            SubscriptionsError::CheckoutPendingVerification
        }
        SubscriptionsError::CheckoutRejected(msg) => {
            SubscriptionsError::CheckoutRejected(msg.clone())
        }
        SubscriptionsError::CheckoutUncertain(msg) => {
            SubscriptionsError::CheckoutUncertain(msg.clone())
        }
        SubscriptionsError::PlanNotConfigured(plan) => {
            SubscriptionsError::PlanNotConfigured(plan.clone())
        }
        SubscriptionsError::RateLimitExceeded {
            window,
            limit,
            reset_at,
        } => SubscriptionsError::RateLimitExceeded {
            window: window.clone(),
            limit: *limit,
            reset_at: *reset_at,
        },
        SubscriptionsError::ProviderError(msg) => SubscriptionsError::ProviderError(msg.clone()),
        SubscriptionsError::SyncConflict => SubscriptionsError::SyncConflict,
        SubscriptionsError::InvalidInput(msg) => SubscriptionsError::InvalidInput(msg.clone()),
        SubscriptionsError::InvalidConfig(msg) => SubscriptionsError::InvalidConfig(msg.clone()),
        SubscriptionsError::Database => SubscriptionsError::Database,
    }
}

/// Runs a small Vec of non-`'static` futures concurrently on the current task.
async fn join_all_bounded<Fut>(futures: Vec<Fut>)
where
    Fut: Future<Output = ()>,
{
    use std::pin::Pin;
    use std::task::{Context, Poll};

    struct JoinVec<F>(Vec<Option<Pin<Box<F>>>>);

    impl<F: Future<Output = ()>> Future for JoinVec<F> {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            let mut all_done = true;
            for slot in &mut self.0 {
                if let Some(fut) = slot.as_mut() {
                    if fut.as_mut().poll(cx).is_ready() {
                        *slot = None;
                    } else {
                        all_done = false;
                    }
                }
            }
            if all_done {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }
    }

    let boxed = futures.into_iter().map(|f| Some(Box::pin(f))).collect();
    JoinVec(boxed).await;
}

/// Helper to build a quick [`EntitlementPatch`] clearing sync error state (used in tests/admin ops).
#[must_use]
pub fn clear_sync_error_patch(now_secs: i64) -> EntitlementPatch {
    EntitlementPatch {
        sync_failures: Some(0),
        sync_failed_at: FieldPatch::Clear,
        sync_error: FieldPatch::Clear,
        next_sync_at: FieldPatch::Set(now_secs),
        ..EntitlementPatch::default()
    }
}
