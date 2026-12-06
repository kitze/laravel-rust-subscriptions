use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use laravel::prelude::*;
use laravel_rust_subscriptions::{
    CheckoutCreateError, CheckoutLifecycleState, CreatedCheckout, CustomerSyncGateway,
    CustomerSyncOutcome, CustomerSyncUser, EntitlementState, PlanCatalog, PlanCheckout,
    PlanEntitlementRecord, PlanGateway, PlanObservation, PlanSubscription, PlanTier,
    ProviderCustomer, RequestBucket, StateMachineTimings, SubscriptionPhase, SubscriptionService,
    SubscriptionsConfig, SubscriptionsError, SubscriptionsServiceProvider, TrackedSubscription,
    active_plan_slug, align_window, entitlement_state, has_usage_subscription, is_sync_stale,
    next_entitlement_patch, resolve_plan_entitlement, subscription_phase, sync_backoff_secs,
    sync_shared_org_customer, unix_secs_to_utc_date,
};
use tokio::sync::Mutex;

const DAY: i64 = 86_400;
const NOW: i64 = 1_790_000_000;

fn create() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("DB_CONNECTION", "sqlite"),
            ("DATABASE_URL", "sqlite::memory:"),
            ("SUBSCRIPTIONS_PRO_PRODUCT_ID", "prod_pro"),
            ("SUBSCRIPTIONS_ENTERPRISE_PRODUCT_ID", "prod_ent"),
            ("SUBSCRIPTIONS_FREE_MINUTE_LIMIT", "3"),
            ("SUBSCRIPTIONS_FREE_DAY_LIMIT", "5"),
            ("SUBSCRIPTIONS_PRO_MINUTE_LIMIT", "10"),
            ("SUBSCRIPTIONS_PRO_DAY_LIMIT", "50"),
            ("SUBSCRIPTIONS_BILLING_MINUTE_LIMIT", "2"),
        ])
        .with_providers(|providers| {
            providers.add(SubscriptionsServiceProvider);
        })
        .refresh_database()
        .create()
}

fn sample_catalog() -> PlanCatalog {
    PlanCatalog::new(PlanTier::new("free", "Free", 0, 120, 20_000))
        .with_tier(
            PlanTier::new("pro", "Pro", 10, 300, 50_000)
                .with_product_id("pro-product")
                .with_monthly_cents(1_200),
        )
        .with_tier(
            PlanTier::new("studio", "Studio", 20, 600, 150_000)
                .with_product_id("studio-product")
                .with_monthly_cents(3_900),
        )
        .with_tier(
            PlanTier::new("scale", "Scale", 30, 1_200, 500_000)
                .with_product_id("scale-product")
                .with_monthly_cents(9_900),
        )
}

fn sub(id: &str, product_id: &str, status: &str, period_end: i64) -> PlanSubscription {
    PlanSubscription {
        id: id.into(),
        product_id: product_id.into(),
        status: status.into(),
        current_period_end: period_end,
        cancel_at_period_end: false,
        ended_at: None,
        ends_at: None,
        amount: Some(1_200),
        currency: Some("usd".into()),
    }
}

#[test]
fn entitlement_phases_highest_tier_and_grace_windows() {
    let catalog = sample_catalog();
    let grace = 7 * DAY;
    let future = NOW + 30 * DAY;

    // Picks highest rank tier and ignores unknown product IDs.
    let resolved = resolve_plan_entitlement(
        &[
            sub("s1", "pro-product", "active", future),
            sub("s2", "studio-product", "active", future),
            sub("s3", "scale-product", "active", future),
            sub("s4", "sponsor-product", "active", future),
        ],
        &catalog,
        grace,
        NOW,
    )
    .expect("should resolve scale");
    assert_eq!(resolved.plan, "scale");
    assert_eq!(resolved.subscription_id, "s3");

    // Unrelated / incomplete / ended subscriptions grant nothing.
    assert!(
        resolve_plan_entitlement(
            &[sub("s4", "sponsor-product", "active", future)],
            &catalog,
            grace,
            NOW
        )
        .is_none()
    );
    assert!(
        resolve_plan_entitlement(
            &[sub("s1", "pro-product", "incomplete", future)],
            &catalog,
            grace,
            NOW
        )
        .is_none()
    );
    assert!(
        resolve_plan_entitlement(
            &[sub("s1", "pro-product", "canceled", NOW)],
            &catalog,
            grace,
            NOW
        )
        .is_none()
    );

    // Renewing or past_due stays entitled through grace period past period end.
    let renewing = sub("s1", "pro-product", "active", NOW - 60);
    let in_grace = resolve_plan_entitlement(std::slice::from_ref(&renewing), &catalog, grace, NOW)
        .expect("renewing sub gets grace");
    assert_eq!(in_grace.grace_until, renewing.current_period_end + grace);

    let past_due = PlanSubscription {
        status: "past_due".into(),
        ..renewing.clone()
    };
    assert!(matches!(
        subscription_phase(&past_due, grace, NOW),
        SubscriptionPhase::Entitled { .. }
    ));

    // cancel_at_period_end receives ZERO grace past current_period_end.
    let canceling = PlanSubscription {
        cancel_at_period_end: true,
        ..renewing
    };
    assert!(resolve_plan_entitlement(&[canceling], &catalog, grace, NOW).is_none());

    // Explicit phase mapping.
    assert_eq!(
        subscription_phase(&sub("a", "pro-product", "canceled", NOW - 1), grace, NOW),
        SubscriptionPhase::Ended
    );
    assert_eq!(
        subscription_phase(&sub("a", "pro-product", "unpaid", NOW - 1), grace, NOW),
        SubscriptionPhase::Ended
    );
    assert_eq!(
        subscription_phase(
            &sub("a", "pro-product", "incomplete_expired", NOW - 1),
            grace,
            NOW
        ),
        SubscriptionPhase::Ended
    );
    assert_eq!(
        subscription_phase(&sub("a", "pro-product", "incomplete", future), grace, NOW),
        SubscriptionPhase::Pending
    );
    assert_eq!(
        subscription_phase(
            &sub("a", "pro-product", "paused_future_status", future),
            grace,
            NOW
        ),
        SubscriptionPhase::Unknown
    );
    // Canceled with future ends_at remains entitled until ends_at.
    let mut canceled_future = sub("a", "pro-product", "canceled", NOW - 1);
    canceled_future.ends_at = Some(future);
    assert_eq!(
        subscription_phase(&canceled_future, grace, NOW),
        SubscriptionPhase::Entitled {
            paid_until: future,
            grace_until: future,
        }
    );

    // Sync age never downgrades a paying customer.
    let mut paid = PlanEntitlementRecord::with_plan("u1", "pro");
    paid.paid_until = Some(future);
    paid.synced_at = Some(NOW - 30 * DAY);
    assert_eq!(
        entitlement_state(Some(&paid), &catalog, NOW),
        EntitlementState::Paid {
            plan: "pro".into(),
            until: future,
        }
    );
    assert_eq!(active_plan_slug(Some(&paid), &catalog, NOW), "pro");

    // Grace boundary checks.
    paid.paid_until = Some(NOW - DAY);
    paid.grace_until = Some(NOW + DAY);
    assert_eq!(
        entitlement_state(Some(&paid), &catalog, NOW),
        EntitlementState::Grace {
            plan: "pro".into(),
            until: NOW + DAY,
        }
    );
    paid.grace_until = Some(NOW - 1);
    assert_eq!(
        entitlement_state(Some(&paid), &catalog, NOW),
        EntitlementState::Free
    );

    // Usage subscription helper.
    assert!(has_usage_subscription(
        &[sub("u", "usage-prod", "active", future)],
        Some("usage-prod"),
        NOW
    ));
    assert!(!has_usage_subscription(
        &[sub("u", "usage-prod", "active", NOW)],
        Some("usage-prod"),
        NOW
    ));
}

#[test]
fn pure_transition_checkout_lifecycle_backoff_and_staleness() {
    let catalog = sample_catalog();
    let timings = StateMachineTimings::default();

    // Abandoned checkout reservation past TTL is cleared; fresh reservation is preserved.
    let mut stuck = PlanEntitlementRecord::free("u1");
    stuck.checkout_pending_at = Some(NOW - timings.checkout_reservation_ttl_secs - 1);
    stuck.checkout_plan = Some("pro".into());
    assert!(matches!(
        stuck.checkout_state(),
        CheckoutLifecycleState::Reserved { .. }
    ));
    let patch = next_entitlement_patch(
        Some(&stuck),
        &PlanObservation::empty(),
        &catalog,
        &timings,
        NOW,
    )
    .expect("patch produced");
    let after = stuck.apply_patch(&patch);
    assert_eq!(after.checkout_state(), CheckoutLifecycleState::None);
    assert_eq!(after.checkout_plan, None);

    let mut fresh = PlanEntitlementRecord::free("u1");
    fresh.checkout_pending_at = Some(NOW - 60);
    fresh.checkout_plan = Some("pro".into());
    let patch_fresh = next_entitlement_patch(
        Some(&fresh),
        &PlanObservation::empty(),
        &catalog,
        &timings,
        NOW,
    )
    .expect("patch produced");
    let after_fresh = fresh.apply_patch(&patch_fresh);
    assert_eq!(after_fresh.checkout_pending_at, Some(NOW - 60));

    // Paid checkout hands off to subscription even while subscription is still `incomplete`.
    let mut open = PlanEntitlementRecord::free("u1");
    open.checkout_id = Some("co_1".into());
    open.checkout_pending_at = Some(NOW - 60);
    let observed_paid_co = PlanObservation {
        active: vec![],
        tracked: TrackedSubscription::Found(sub("sub_new", "pro-product", "incomplete", NOW + DAY)),
        checkout: Some(PlanCheckout {
            id: "co_1".into(),
            url: "https://polar.sh/checkout/co_1".into(),
            status: "succeeded".into(),
            expires_at: NOW + 600,
            subscription_id: Some("sub_new".into()),
        }),
    };
    let handoff = next_entitlement_patch(Some(&open), &observed_paid_co, &catalog, &timings, NOW)
        .expect("handoff patch");
    let handed = open.apply_patch(&handoff);
    assert_eq!(handed.checkout_id, None);
    assert_eq!(handed.checkout_pending_at, None);
    assert_eq!(handed.subscription_id.as_deref(), Some("sub_new"));
    assert!(matches!(
        handed.checkout_state(),
        CheckoutLifecycleState::Active { .. }
    ));

    // Exponential backoff caps cleanly at max_backoff_secs.
    assert_eq!(sync_backoff_secs(1, 300, 3_600), 300);
    assert_eq!(sync_backoff_secs(2, 300, 3_600), 600);
    assert_eq!(sync_backoff_secs(3, 300, 3_600), 1_200);
    assert_eq!(sync_backoff_secs(4, 300, 3_600), 2_400);
    assert_eq!(sync_backoff_secs(5, 300, 3_600), 3_600);
    assert_eq!(sync_backoff_secs(50, 300, 3_600), 3_600);

    // Staleness detection.
    let free = PlanEntitlementRecord::free("u1");
    assert!(!is_sync_stale(Some(&free), NOW, DAY));
    assert!(is_sync_stale(Some(&handed), NOW + DAY + 1, DAY));
    assert!(!is_sync_stale(Some(&handed), NOW + DAY - 10, DAY));

    // Utility checks.
    assert_eq!(align_window(125, 60), (120, 180));
    assert_eq!(unix_secs_to_utc_date(0), "1970-01-01");
    assert_eq!(unix_secs_to_utc_date(1_796_342_400), "2026-12-04");
    assert_eq!(
        RequestBucket::classify_path("/api/billing/checkout"),
        RequestBucket::Billing
    );
    assert_eq!(
        RequestBucket::classify_path("billing.portal"),
        RequestBucket::Billing
    );
    assert_eq!(
        RequestBucket::classify_path("/api/gifs"),
        RequestBucket::Data
    );
}

#[derive(Default)]
struct FakeCustomerGateway {
    existing: Mutex<Option<ProviderCustomer>>,
    fail_lookup: bool,
    created: AtomicUsize,
    linked: AtomicUsize,
}

impl CustomerSyncGateway for FakeCustomerGateway {
    async fn find_customer_by_email(
        &self,
        _email: &str,
    ) -> Result<Option<ProviderCustomer>, String> {
        if self.fail_lookup {
            return Err("Polar 503".into());
        }
        Ok(self.existing.lock().await.clone())
    }

    async fn create_customer(
        &self,
        email: &str,
        external_id: &str,
        _name: Option<&str>,
    ) -> Result<ProviderCustomer, String> {
        self.created.fetch_add(1, Ordering::SeqCst);
        Ok(ProviderCustomer {
            id: "cust_new".into(),
            email: email.into(),
            external_id: Some(external_id.into()),
        })
    }

    async fn link_external_id(&self, _customer_id: &str, _external_id: &str) -> Result<(), String> {
        self.linked.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn shared_org_customer_sync_never_overwrites_foreign_external_id_or_blocks_signup() {
    let user = CustomerSyncUser::new("flavors_user_1", "kitze@example.com").with_name("Kitze");

    // 1. Disabled -> SkippedDisabled.
    let gw = FakeCustomerGateway::default();
    assert_eq!(
        sync_shared_org_customer(&gw, false, &user).await,
        CustomerSyncOutcome::SkippedDisabled
    );
    assert_eq!(gw.created.load(Ordering::SeqCst), 0);

    // 2. Missing customer -> creates with external_id.
    assert_eq!(
        sync_shared_org_customer(&gw, true, &user).await,
        CustomerSyncOutcome::Created {
            customer_id: "cust_new".into()
        }
    );
    assert_eq!(gw.created.load(Ordering::SeqCst), 1);

    // 3. Existing customer belongs to ANOTHER app on shared Polar org -> MUST NOT overwrite!
    *gw.existing.lock().await = Some(ProviderCustomer {
        id: "cust_shared".into(),
        email: "kitze@example.com".into(),
        external_id: Some("gifs_user_99".into()),
    });
    assert_eq!(
        sync_shared_org_customer(&gw, true, &user).await,
        CustomerSyncOutcome::SkippedForeignExternalId {
            customer_id: "cust_shared".into(),
            existing_external_id: "gifs_user_99".into(),
        }
    );
    assert_eq!(gw.linked.load(Ordering::SeqCst), 0);

    // 4. Existing unlinked customer -> links external_id.
    *gw.existing.lock().await = Some(ProviderCustomer {
        id: "cust_unlinked".into(),
        email: "kitze@example.com".into(),
        external_id: None,
    });
    assert_eq!(
        sync_shared_org_customer(&gw, true, &user).await,
        CustomerSyncOutcome::LinkedExisting {
            customer_id: "cust_unlinked".into(),
        }
    );
    assert_eq!(gw.linked.load(Ordering::SeqCst), 1);

    // 5. Existing customer already linked to same user -> AlreadyLinked (no write).
    *gw.existing.lock().await = Some(ProviderCustomer {
        id: "cust_same".into(),
        email: "kitze@example.com".into(),
        external_id: Some("flavors_user_1".into()),
    });
    assert_eq!(
        sync_shared_org_customer(&gw, true, &user).await,
        CustomerSyncOutcome::AlreadyLinked {
            customer_id: "cust_same".into(),
        }
    );
    assert_eq!(gw.linked.load(Ordering::SeqCst), 1);

    // 6. Provider outage -> FailedIgnored (non-fatal so signup completes!).
    let broken = FakeCustomerGateway {
        fail_lookup: true,
        ..Default::default()
    };
    assert!(matches!(
        sync_shared_org_customer(&broken, true, &user).await,
        CustomerSyncOutcome::FailedIgnored(_)
    ));
}

#[derive(Default)]
struct FakePlanGateway {
    fail_users: HashSet<String>,
    active: HashMap<String, Vec<PlanSubscription>>,
    subscriptions: HashMap<String, PlanSubscription>,
    checkouts: HashMap<String, PlanCheckout>,
    recovered: HashMap<String, PlanCheckout>,
}

impl PlanGateway for FakePlanGateway {
    async fn active_subscriptions(&self, user_id: &str) -> Result<Vec<PlanSubscription>, String> {
        if self.fail_users.contains(user_id) {
            return Err("Polar 503".into());
        }
        Ok(self.active.get(user_id).cloned().unwrap_or_default())
    }

    async fn subscription(
        &self,
        subscription_id: &str,
    ) -> Result<Option<PlanSubscription>, String> {
        Ok(self.subscriptions.get(subscription_id).cloned())
    }

    async fn checkout(&self, checkout_id: &str) -> Result<Option<PlanCheckout>, String> {
        Ok(self.checkouts.get(checkout_id).cloned())
    }

    async fn recover_checkout(
        &self,
        user_id: &str,
        _pending_since_secs: i64,
    ) -> Result<Option<PlanCheckout>, String> {
        Ok(self.recovered.get(user_id).cloned())
    }
}

#[laravel::test(app = create)]
async fn db_checkout_reservation_prevents_duplicates_and_recovers_uncertain_failures(
    app: Application,
) -> laravel::Result<()> {
    let svc = app.resolve::<SubscriptionService>().await;

    // 1. Concurrent checkout race invokes external provider EXACTLY ONCE and reuses the open URL.
    let calls = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for _ in 0..3 {
        let svc = svc.clone();
        let calls = Arc::clone(&calls);
        handles.push(laravel::task::spawn(async move {
            svc.reserve_checkout_at("user_race", "pro", NOW, move || async move {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(20)).await;
                Ok(CreatedCheckout {
                    id: "co_race".into(),
                    url: "https://polar.sh/checkout/co_race".into(),
                    expires_at: NOW + 3_600,
                })
            })
            .await
        }));
    }
    let mut ok_count = 0;
    for h in handles {
        if h.await.unwrap().is_ok() {
            ok_count += 1;
        }
    }
    assert!(ok_count >= 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Calling again for same plan reuses the open checkout without calling provider.
    let reused = svc
        .reserve_checkout_at("user_race", "pro", NOW + 10, || async {
            panic!("must not call provider for open checkout")
        })
        .await
        .expect("reused checkout");
    assert!(reused.reused);
    assert_eq!(reused.url, "https://polar.sh/checkout/co_race");

    // Trying a different plan while open checkout exists fails with CheckoutPlanConflict.
    let conflict = svc
        .reserve_checkout_at("user_race", "enterprise", NOW + 10, || async {
            panic!("must not call provider")
        })
        .await
        .unwrap_err();
    assert!(matches!(conflict, SubscriptionsError::CheckoutPlanConflict));

    // 2. Authoritative rejection releases reservation immediately so user can retry.
    let rejected = svc
        .reserve_checkout_at("user_rej", "pro", NOW, || async {
            Err(CheckoutCreateError::Rejected("invalid currency".into()))
        })
        .await
        .unwrap_err();
    assert!(matches!(rejected, SubscriptionsError::CheckoutRejected(_)));
    let row = svc.get_entitlement("user_rej").await.unwrap().unwrap();
    assert_eq!(row.checkout_pending_at, None);

    // 3. Ambiguous network failure leaves reservation in `Reserved` until sync recovers it.
    let uncertain = svc
        .reserve_checkout_at("user_unc", "pro", NOW, || async {
            Err(CheckoutCreateError::Uncertain("connection reset".into()))
        })
        .await
        .unwrap_err();
    assert!(matches!(
        uncertain,
        SubscriptionsError::CheckoutUncertain(_)
    ));

    let blocked = svc
        .reserve_checkout_at("user_unc", "pro", NOW + 5, || async {
            panic!("must not call provider while pending verification")
        })
        .await
        .unwrap_err();
    assert!(matches!(
        blocked,
        SubscriptionsError::CheckoutPendingVerification
    ));

    // Sync recovers the checkout via `recover_checkout` -> transitions to `Open`!
    let mut gw = FakePlanGateway::default();
    gw.recovered.insert(
        "user_unc".into(),
        PlanCheckout {
            id: "co_recovered".into(),
            url: "https://polar.sh/checkout/co_recovered".into(),
            status: "open".into(),
            expires_at: NOW + 3_600,
            subscription_id: None,
        },
    );
    let synced = svc
        .sync_plan_at("user_unc", &gw, NOW + 60)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(synced.checkout_id.as_deref(), Some("co_recovered"));

    // 4. Existing subscription rejects new checkout with AlreadySubscribed.
    let mut existing = PlanEntitlementRecord::with_plan("user_sub", "pro");
    existing.subscription_id = Some("sub_123".into());
    existing.paid_until = Some(NOW + 30 * DAY);
    svc.upsert_entitlement(&existing).await.unwrap();
    let already = svc
        .reserve_checkout_at("user_sub", "pro", NOW, || async {
            panic!("must not call provider")
        })
        .await
        .unwrap_err();
    assert!(matches!(already, SubscriptionsError::AlreadySubscribed));

    Ok(())
}

#[laravel::test(app = create)]
async fn db_sync_outage_resilience_backoff_and_authoritative_downgrades(
    app: Application,
) -> laravel::Result<()> {
    let svc = app.resolve::<SubscriptionService>().await;

    let seed_paid = |uid: &str, sub_id: &str, synced_at: i64| {
        let mut r = PlanEntitlementRecord::with_plan(uid, "pro");
        r.subscription_id = Some(sub_id.into());
        r.paid_until = Some(NOW + 30 * DAY);
        r.grace_until = Some(NOW + 37 * DAY);
        r.synced_at = Some(synced_at);
        r
    };

    svc.upsert_entitlement(&seed_paid("broken", "sub_broken", NOW - 2 * DAY))
        .await
        .unwrap();
    svc.upsert_entitlement(&seed_paid("healthy", "sub_healthy", NOW - DAY))
        .await
        .unwrap();
    svc.upsert_entitlement(&seed_paid("lapsing", "sub_lapsing", NOW - DAY))
        .await
        .unwrap();
    svc.upsert_entitlement(&seed_paid("ended", "sub_ended", NOW - DAY))
        .await
        .unwrap();
    svc.upsert_entitlement(&seed_paid("vanished", "sub_vanished", NOW - DAY))
        .await
        .unwrap();

    let mut gw = FakePlanGateway::default();
    gw.fail_users.insert("broken".into());
    gw.active.insert(
        "healthy".into(),
        vec![sub("sub_healthy", "prod_pro", "active", NOW + 30 * DAY)],
    );
    gw.subscriptions.insert(
        "sub_lapsing".into(),
        sub("sub_lapsing", "prod_pro", "past_due", NOW - DAY),
    );
    let mut ended_sub = sub("sub_ended", "prod_pro", "canceled", NOW - DAY);
    ended_sub.ended_at = Some(NOW - DAY);
    gw.subscriptions.insert("sub_ended".into(), ended_sub);

    let report = svc
        .refresh_due_plans_at(&gw, 50, 4, Duration::from_secs(10), NOW)
        .await
        .unwrap();
    assert_eq!(report.synced, 4);
    assert_eq!(report.failed, 1);
    assert_eq!(report.deferred, 0);

    // Broken user stays paid and is backed off for future sync.
    let (broken_state, broken_row) = svc.active_entitlement_at("broken", NOW).await.unwrap();
    assert!(matches!(broken_state, EntitlementState::Paid { ref plan, .. } if plan == "pro"));
    let broken_row = broken_row.unwrap();
    assert_eq!(broken_row.sync_failures, 1);
    assert_eq!(broken_row.sync_error.as_deref(), Some("Polar 503"));
    assert!(broken_row.next_sync_at.unwrap() > NOW);

    // Running refresh again immediately does not hammer backed-off or recently synced rows.
    let second = svc
        .refresh_due_plans_at(&gw, 50, 4, Duration::from_secs(10), NOW + 10)
        .await
        .unwrap();
    assert_eq!(second.synced, 0);
    assert_eq!(second.failed, 0);

    // Past-due lapsing user remains entitled in grace.
    let (lapsing_state, _) = svc.active_entitlement_at("lapsing", NOW).await.unwrap();
    assert!(matches!(lapsing_state, EntitlementState::Grace { ref plan, .. } if plan == "pro"));

    // Authoritatively ended subscription downgrades to free.
    let (ended_state, ended_row) = svc.active_entitlement_at("ended", NOW).await.unwrap();
    assert_eq!(ended_state, EntitlementState::Free);
    let ended_row = ended_row.unwrap();
    assert_eq!(ended_row.plan, "free");
    assert_eq!(ended_row.subscription_id, None);
    assert_eq!(ended_row.paid_until, None);

    // Vanished (404) subscription keeps serving while inside paid window and flags sync_error.
    let (vanished_state, vanished_row) = svc.active_entitlement_at("vanished", NOW).await.unwrap();
    assert!(matches!(vanished_state, EntitlementState::Paid { ref plan, .. } if plan == "pro"));
    let vanished_row = vanished_row.unwrap();
    assert!(
        vanished_row
            .sync_error
            .as_deref()
            .unwrap()
            .contains("not found")
    );

    Ok(())
}

#[laravel::test(app = create)]
async fn db_atomic_account_limits_multi_window_billing_bucket_and_daily_usage(
    app: Application,
) -> laravel::Result<()> {
    let svc = app.resolve::<SubscriptionService>().await;

    // Free tier in test env: 3/minute, 5/day. Billing bucket: 2/minute.
    let t0 = 1_796_342_400; // aligned start of UTC day 2026-12-04T00:00:00Z.

    for i in 1..=3 {
        let out = svc
            .consume_request_limit_at("acct_1", RequestBucket::Data, t0 + 1)
            .await
            .expect("within minute & day limit");
        assert_eq!(out.plan, "free");
        assert_eq!(out.windows[0].count, i);
        assert_eq!(out.windows[1].count, i);
    }

    // 4th request in same minute hits minute cap (429).
    let err = svc
        .consume_request_limit_at("acct_1", RequestBucket::Data, t0 + 2)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        SubscriptionsError::RateLimitExceeded { ref window, limit: 3, .. } if window == "minute"
    ));

    // Next minute allows 2 more (reaching day cap of 5).
    svc.consume_request_limit_at("acct_1", RequestBucket::Data, t0 + 61)
        .await
        .unwrap();
    svc.consume_request_limit_at("acct_1", RequestBucket::Data, t0 + 62)
        .await
        .unwrap();

    // 6th request in same day hits day cap (429) — and rolls back the minute counter!
    let day_err = svc
        .consume_request_limit_at("acct_1", RequestBucket::Data, t0 + 63)
        .await
        .unwrap_err();
    assert!(matches!(
        day_err,
        SubscriptionsError::RateLimitExceeded { ref window, limit: 5, .. } if window == "day"
    ));

    // Billing bucket STILL works even though Data day quota is 100% exhausted!
    let b1 = svc
        .consume_request_limit_at("acct_1", RequestBucket::Billing, t0 + 64)
        .await
        .expect("billing stays available");
    assert_eq!(b1.windows[0].count, 1);
    let b2 = svc
        .consume_request_limit_at("acct_1", RequestBucket::Billing, t0 + 64)
        .await
        .expect("billing second call ok");
    assert_eq!(b2.windows[0].count, 2);
    let b3 = svc
        .consume_request_limit_at("acct_1", RequestBucket::Billing, t0 + 64)
        .await
        .unwrap_err();
    assert!(matches!(
        b3,
        SubscriptionsError::RateLimitExceeded { ref window, limit: 2, .. } if window == "billing-minute"
    ));

    // Upgrading acct_1 to Pro immediately unlocks Pro quota (10/min, 50/day)!
    let mut pro = PlanEntitlementRecord::with_plan("acct_1", "pro");
    pro.subscription_id = Some("sub_pro".into());
    pro.paid_until = Some(t0 + 30 * DAY);
    svc.upsert_entitlement(&pro).await.unwrap();

    let upgraded = svc
        .consume_request_limit_at("acct_1", RequestBucket::Data, t0 + 65)
        .await
        .expect("upgraded pro account passes immediately");
    assert_eq!(upgraded.plan, "pro");
    // Minute counter was rolled back when day cap rejected, so count is 3 (not 4)!
    assert_eq!(upgraded.windows[0].count, 3);
    assert_eq!(upgraded.windows[1].count, 6);

    // Atomic daily usage metering.
    let u1 = svc
        .record_daily_usage_for_date("acct_1", "2026-12-04", 1, 25)
        .await
        .unwrap();
    assert_eq!((u1.requests, u1.units), (1, 25));
    let u2 = svc
        .record_daily_usage_for_date("acct_1", "2026-12-04", 2, 75)
        .await
        .unwrap();
    assert_eq!((u2.requests, u2.units), (3, 100));
    let fetched = svc.get_daily_usage("acct_1", "2026-12-04").await.unwrap();
    assert_eq!(fetched, u2);
    let empty = svc.get_daily_usage("acct_1", "2026-12-05").await.unwrap();
    assert_eq!((empty.requests, empty.units), (0, 0));

    // Verify invalid config rejected.
    let mut bad = SubscriptionsConfig::default();
    bad.sync_interval_secs = 0;
    assert!(bad.validate().is_err());

    Ok(())
}

#[laravel::test(app = create)]
async fn db_concurrent_request_burst_respects_hard_cap(app: Application) -> laravel::Result<()> {
    let svc = app.resolve::<SubscriptionService>().await;
    let t0 = 1_796_400_000;

    // 10 concurrent tasks competing for free tier's 3/minute cap across multiple API keys.
    let mut handles = Vec::new();
    for _ in 0..10 {
        let svc = svc.clone();
        handles.push(laravel::task::spawn(async move {
            svc.consume_request_limit_at("acct_burst", RequestBucket::Data, t0 + 1)
                .await
        }));
    }

    let mut allowed = 0;
    let mut rejected = 0;
    for h in handles {
        match h.await.unwrap() {
            Ok(_) => allowed += 1,
            Err(SubscriptionsError::RateLimitExceeded { .. }) => rejected += 1,
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }
    assert_eq!(allowed, 3);
    assert_eq!(rejected, 7);

    Ok(())
}

#[test]
fn security_regressions_catalog_collision_past_due_cancel_missing_checkout_and_handoff() {
    // 1. Free plan colliding with built-in paid slugs is rejected by validate() AND cannot
    //    overwrite free limits in PlanCatalog::from_config().
    let mut bad_cfg = SubscriptionsConfig::default();
    bad_cfg.free_plan = "enterprise".into();
    assert!(bad_cfg.validate().is_err());
    let catalog = PlanCatalog::from_config(&bad_cfg);
    assert_eq!(
        catalog.limits_for("enterprise"),
        (bad_cfg.free_minute_limit, bad_cfg.free_day_limit)
    );

    // 2. past_due + cancel_at_period_end receives ZERO grace past current_period_end.
    let mut past_due_canceling = sub("s_pd", "pro-product", "past_due", NOW - 1);
    past_due_canceling.cancel_at_period_end = true;
    assert_eq!(
        subscription_phase(&past_due_canceling, 7 * DAY, NOW),
        SubscriptionPhase::Entitled {
            paid_until: NOW - 1,
            grace_until: NOW - 1,
        }
    );
    assert!(resolve_plan_entitlement(&[past_due_canceling], &sample_catalog(), 7 * DAY, NOW).is_none());

    // 3. Missing open checkout (provider 404) is cleared once past checkout_expires_at + stale_secs.
    let timings = StateMachineTimings::default();
    let mut stuck_open = PlanEntitlementRecord::free("u_stuck");
    stuck_open.checkout_id = Some("co_gone".into());
    stuck_open.checkout_url = Some("https://polar.sh/checkout/co_gone".into());
    stuck_open.checkout_plan = Some("pro".into());
    stuck_open.checkout_pending_at = Some(NOW - 3 * DAY);
    stuck_open.checkout_expires_at = Some(NOW - timings.checkout_stale_secs - 10);

    let clear_patch = next_entitlement_patch(
        Some(&stuck_open),
        &PlanObservation::empty(),
        &sample_catalog(),
        &timings,
        NOW,
    )
    .expect("patch produced");
    let cleared = stuck_open.apply_patch(&clear_patch);
    assert_eq!(cleared.checkout_id, None);
    assert_eq!(cleared.checkout_pending_at, None);
    assert_eq!(cleared.checkout_state(), CheckoutLifecycleState::None);

    // 4. Eventual-consistency 404 on a newly created checkout subscription_id hands off cleanly
    //    instead of dropping the checkout.
    let mut open = PlanEntitlementRecord::free("u_ec");
    open.checkout_id = Some("co_paid".into());
    open.checkout_pending_at = Some(NOW - 10);
    let obs = PlanObservation {
        active: vec![],
        tracked: TrackedSubscription::Missing,
        checkout: Some(PlanCheckout {
            id: "co_paid".into(),
            url: "https://polar.sh/checkout/co_paid".into(),
            status: "succeeded".into(),
            expires_at: NOW + 600,
            subscription_id: Some("sub_eventual".into()),
        }),
    };
    let handoff_patch =
        next_entitlement_patch(Some(&open), &obs, &sample_catalog(), &timings, NOW)
            .expect("handoff patch");
    let handed = open.apply_patch(&handoff_patch);
    assert_eq!(handed.subscription_id.as_deref(), Some("sub_eventual"));
    assert_eq!(handed.checkout_id, None);
}

#[laravel::test(app = create)]
async fn db_security_regressions_out_of_order_limits_overflow_dates_and_late_checkout_callbacks(
    app: Application,
) -> laravel::Result<()> {
    let svc = app.resolve::<SubscriptionService>().await;

    // 1. Out-of-order timestamps NEVER move window_start backwards or reset rate-limit counters.
    svc.consume_window("u_skew", "skew", 60, 2, 120).await.unwrap();
    svc.consume_window("u_skew", "skew", 60, 2, 119).await.unwrap();
    let err = svc
        .consume_window("u_skew", "skew", 60, 2, 120)
        .await
        .expect_err("3rd request must be rejected despite interleaved older timestamp");
    assert!(matches!(err, SubscriptionsError::RateLimitExceeded { limit: 2, .. }));

    // 2. Invalid calendar dates are rejected; valid leap day succeeds; i64 overflow is rejected.
    assert!(matches!(
        svc.record_daily_usage_for_date("u_date", "2026-02-30", 1, 1)
            .await
            .unwrap_err(),
        SubscriptionsError::InvalidInput(_)
    ));
    assert!(matches!(
        svc.record_daily_usage_for_date("u_date", "2026-99-99", 1, 1)
            .await
            .unwrap_err(),
        SubscriptionsError::InvalidInput(_)
    ));
    let leap = svc
        .record_daily_usage_for_date("u_date", "2024-02-29", i64::MAX, 0)
        .await
        .unwrap();
    assert_eq!(leap.requests, i64::MAX);
    assert!(matches!(
        svc.record_daily_usage_for_date("u_date", "2024-02-29", 1, 0)
            .await
            .unwrap_err(),
        SubscriptionsError::InvalidInput(_)
    ));

    // 3. Late Phase-3 callback cannot attach a stale checkout onto an already-subscribed account.
    let svc_for_cb = svc.clone();
    let late_res = svc
        .reserve_checkout_at("u_late_sub", "pro", NOW, move || async move {
            // Simulate a webhook activating a subscription while checkout creation was in flight.
            let mut active = PlanEntitlementRecord::with_plan("u_late_sub", "enterprise");
            active.subscription_id = Some("sub_webhook_won".into());
            active.paid_until = Some(NOW + 30 * DAY);
            svc_for_cb.upsert_entitlement(&active).await.unwrap();
            Ok(CreatedCheckout {
                id: "co_stale".into(),
                url: "https://polar.sh/checkout/co_stale".into(),
                expires_at: NOW + 3_600,
            })
        })
        .await
        .expect_err("late checkout must not overwrite active subscription");
    assert!(matches!(late_res, SubscriptionsError::AlreadySubscribed));
    let row = svc.get_entitlement("u_late_sub").await.unwrap().unwrap();
    assert_eq!(row.subscription_id.as_deref(), Some("sub_webhook_won"));
    assert_eq!(row.checkout_id, None);

    // 4. Late Rejected callback cannot clear a newer replacement reservation!
    let svc_for_rej = svc.clone();
    let rej_res = svc
        .reserve_checkout_at("u_late_rej", "pro", NOW, move || async move {
            // Simulate reservation A expiring and replacement reservation B claiming at NOW + 100.
            let mut replacement = PlanEntitlementRecord::free("u_late_rej");
            replacement.checkout_pending_at = Some(NOW + 100);
            replacement.checkout_plan = Some("pro".into());
            svc_for_rej.upsert_entitlement(&replacement).await.unwrap();
            Err(CheckoutCreateError::Rejected("bad coupon".into()))
        })
        .await
        .expect_err("rejected checkout returns CheckoutRejected");
    assert!(matches!(rej_res, SubscriptionsError::CheckoutRejected(_)));
    let after_rej = svc.get_entitlement("u_late_rej").await.unwrap().unwrap();
    assert_eq!(after_rej.checkout_pending_at, Some(NOW + 100));

    Ok(())
}
