use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("plan_entitlements", |table| {
            table.id();
            table.string("user_id").length(128).unique();
            table.string("plan").length(64).default("free");
            table.big_integer("paid_until").nullable();
            table.big_integer("grace_until").nullable();
            table.big_integer("paid_amount").nullable();
            table.string("paid_currency").length(16).nullable();
            table.string("subscription_id").length(191).nullable().index();
            table.string("checkout_id").length(191).nullable();
            table.string("checkout_plan").length(64).nullable();
            table.text("checkout_url").nullable();
            table.big_integer("checkout_expires_at").nullable();
            table.big_integer("checkout_pending_at").nullable();
            table.big_integer("synced_at").nullable();
            table.integer("sync_failures").default(0);
            table.big_integer("sync_failed_at").nullable();
            table.text("sync_error").nullable();
            table.big_integer("next_sync_at").nullable();
            table.timestamps();

            table
                .index(["next_sync_at", "synced_at"])
                .name("plan_entitlements_sync_queue_idx");
        })
        .await?;

    tx.schema()
        .create("plan_usage_daily", |table| {
            table.id();
            table.string("owner_id").length(128).index();
            table.string("utc_date").length(10);
            table.big_integer("requests").default(0);
            table.big_integer("units").default(0);
            table.timestamps();

            table
                .unique(["owner_id", "utc_date"])
                .name("plan_usage_daily_owner_date_unique");
        })
        .await?;

    tx.schema()
        .create("account_request_limits", |table| {
            table.id();
            table.string("bucket_key").length(255).unique();
            table.string("owner_id").length(128).index();
            table.string("window_kind").length(64);
            table.big_integer("window_start");
            table.big_integer("count").default(0);
            table.big_integer("updated_at");

            table
                .index(["owner_id", "window_kind"])
                .name("account_request_limits_owner_kind_idx");
        })
        .await
}
