use laravel::errors::Status;

/// Domain and HTTP-mapped errors returned by `laravel-rust-subscriptions`.
#[derive(Debug, thiserror::Error, Status)]
#[non_exhaustive]
pub enum SubscriptionsError {
    #[error("You already have an active subscription. Change or cancel it in Manage billing.")]
    #[status(409)]
    AlreadySubscribed,

    #[error(
        "Another plan has an open checkout. Finish it or wait for it to expire before selecting a different plan."
    )]
    #[status(409)]
    CheckoutPlanConflict,

    #[error("Payment status is being verified. Refresh billing before trying again.")]
    #[status(409)]
    CheckoutPendingVerification,

    #[error("Checkout was rejected: {0}")]
    #[status(422)]
    CheckoutRejected(String),

    #[error("Payment status is uncertain. Refresh billing to recover your checkout: {0}")]
    #[status(502)]
    CheckoutUncertain(String),

    #[error("Plan `{0}` is not configured.")]
    #[status(422)]
    PlanNotConfigured(String),

    #[error(
        "Account limit reached: {limit} requests per {window}. Resets at unix timestamp {reset_at}."
    )]
    #[status(429)]
    RateLimitExceeded {
        window: String,
        limit: i64,
        reset_at: i64,
    },

    #[error("Subscription provider request failed: {0}")]
    #[status(502)]
    ProviderError(String),

    #[error("Entitlement row changed concurrently during synchronization; retry shortly.")]
    #[status(409)]
    SyncConflict,

    #[error("Invalid subscriptions input: {0}")]
    #[status(422)]
    InvalidInput(String),

    #[error("Invalid subscriptions configuration: {0}")]
    #[status(500)]
    InvalidConfig(String),

    #[error("An internal database error occurred.")]
    #[status(500)]
    Database,
}

impl From<laravel::Error> for SubscriptionsError {
    fn from(err: laravel::Error) -> Self {
        tracing::error!(error = %err, "laravel-rust-subscriptions database error");
        Self::Database
    }
}
