#![forbid(unsafe_code)]
//! Resilient recurring SaaS subscriptions, checkout reservation TTLs, outage grace periods,
//! shared-organization customer sync, and atomic multi-window account quotas for Laravel for Rust.
//!
//! Register [`SubscriptionsServiceProvider`] in `src/app.rs` to run the `plan_entitlements`,
//! `plan_usage_daily`, and `account_request_limits` migrations and inject [`SubscriptionService`].

pub mod config;
pub mod customer_sync;
pub mod entitlement;
pub mod error;
pub mod limits;
pub mod service;

use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;

pub use crate::config::{
    DEFAULT_BILLING_MINUTE_LIMIT, DEFAULT_CHECKOUT_RESERVATION_TTL_SECS,
    DEFAULT_CHECKOUT_STALE_SECS, DEFAULT_FREE_PLAN_SLUG, DEFAULT_GRACE_PERIOD_SECS,
    DEFAULT_MAX_SYNC_BACKOFF_SECS, DEFAULT_STALE_SYNC_SECS, DEFAULT_SYNC_INTERVAL_SECS,
    SubscriptionsConfig,
};
pub use crate::customer_sync::{
    CustomerSyncGateway, CustomerSyncOutcome, CustomerSyncUser, ProviderCustomer,
    sync_shared_org_customer,
};
pub use crate::entitlement::{
    CheckoutLifecycleState, EntitlementPatch, EntitlementState, FieldPatch, PlanCatalog,
    PlanCheckout, PlanEntitlementRecord, PlanObservation, PlanSubscription, PlanTier,
    ResolvedEntitlement, StateMachineTimings, SubscriptionPhase, TrackedSubscription,
    active_plan_slug, entitlement_state, has_usage_subscription, is_sync_stale,
    next_entitlement_patch, resolve_plan_entitlement, subscription_phase, sync_backoff_secs,
};
pub use crate::error::SubscriptionsError;
pub use crate::limits::{
    AccountLimitOutcome, DAY_WINDOW_SECS, DailyUsageRecord, MINUTE_WINDOW_SECS, RequestBucket,
    WINDOW_KIND_BILLING_MINUTE, WINDOW_KIND_DAY, WINDOW_KIND_MINUTE, WindowLimitOutcome,
    align_window, consume_window_limit, unix_secs_to_utc_date,
};
pub use crate::service::{
    CheckoutCreateError, CheckoutReservationResult, CreatedCheckout, PlanGateway, RefreshReport,
    SubscriptionService, clear_sync_error_patch,
};

laravel::db::migrations!(fn migrations = "database/migrations");

/// Registers database migrations and the [`SubscriptionService`] singleton.
pub struct SubscriptionsServiceProvider;

impl ServiceProvider for SubscriptionsServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        app.migrations().add(migrations());

        app.singleton(async |app| {
            let config = app.config().section::<SubscriptionsConfig>().clone();
            if let Err(err) = config.validate() {
                tracing::error!(error = %err, "Invalid SUBSCRIPTIONS_* configuration");
            }
            Ok(SubscriptionService::new(config))
        });
    }
}
