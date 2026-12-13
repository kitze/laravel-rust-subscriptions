use std::future::Future;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Default upper bound for non-blocking sign-up customer synchronization.
pub const DEFAULT_CUSTOMER_SYNC_TIMEOUT: Duration = Duration::from_secs(5);

/// Minimal user identity required for multi-app shared-org billing customer sync.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomerSyncUser {
    pub id: String,
    pub email: String,
    pub name: Option<String>,
}

impl CustomerSyncUser {
    #[must_use]
    pub fn new(id: impl Into<String>, email: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            email: email.into(),
            name: None,
        }
    }

    #[must_use]
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        let name = name.into();
        let trimmed = name.trim();
        self.name = (!trimmed.is_empty()).then(|| trimmed.to_owned());
        self
    }
}

/// Customer summary returned by a billing provider (e.g. Polar).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderCustomer {
    pub id: String,
    pub email: String,
    pub external_id: Option<String>,
}

/// Outcome of [`sync_shared_org_customer`].
///
/// Every variant is non-fatal so sign-up / OAuth callbacks are never blocked by billing outages
/// or shared-organization `external_id` collisions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CustomerSyncOutcome {
    /// Sync was disabled by configuration.
    SkippedDisabled,
    /// User input had blank id or email; skipped safely.
    SkippedInvalidInput,
    /// Created a new customer linked to `user.id`.
    Created { customer_id: String },
    /// Existing customer already pointed at `user.id`.
    AlreadyLinked { customer_id: String },
    /// Existing unlinked customer (`external_id = None`) was linked to `user.id`.
    LinkedExisting { customer_id: String },
    /// Existing customer belonged to another app's `external_id`; left untouched!
    SkippedForeignExternalId {
        customer_id: String,
        existing_external_id: String,
    },
    /// Provider call failed; logged and swallowed so sign-up continues uninterrupted.
    FailedIgnored(String),
}

/// Provider abstraction for shared-organization customer syncing (easily backed by `PolarClient`).
pub trait CustomerSyncGateway: Send + Sync {
    fn find_customer_by_email(
        &self,
        email: &str,
    ) -> impl Future<Output = Result<Option<ProviderCustomer>, String>> + Send;

    fn create_customer(
        &self,
        email: &str,
        external_id: &str,
        name: Option<&str>,
    ) -> impl Future<Output = Result<ProviderCustomer, String>> + Send;

    fn link_external_id(
        &self,
        customer_id: &str,
        external_id: &str,
    ) -> impl Future<Output = Result<(), String>> + Send;
}

/// Links a freshly signed-up user to a billing provider customer (e.g. Polar) without ever:
///
/// 1. Blocking sign-up when the billing provider is degraded or unreachable.
/// 2. Overwriting an existing `external_id` belonging to another app sharing the same Polar org.
///
/// Grounded in the production `flavors` / `zts` pattern:
/// - If no customer matches `user.email`: create one with `external_id = user.id`.
/// - If a customer exists with `external_id == Some(other)` where `other != user.id`: log a
///   warning and leave it completely untouched (checkout passes `external_customer_id` later).
/// - If a customer exists with `external_id == None`: link `external_id = user.id`.
/// - If a customer already has `external_id == Some(user.id)`: no-op.
pub async fn sync_shared_org_customer<G: CustomerSyncGateway>(
    gateway: &G,
    enabled: bool,
    user: &CustomerSyncUser,
) -> CustomerSyncOutcome {
    sync_shared_org_customer_with_timeout(gateway, enabled, user, DEFAULT_CUSTOMER_SYNC_TIMEOUT)
        .await
}

/// Timeout-bounded variant of [`sync_shared_org_customer`] ensuring a hung billing provider
/// future never blocks registration indefinitely.
pub async fn sync_shared_org_customer_with_timeout<G: CustomerSyncGateway>(
    gateway: &G,
    enabled: bool,
    user: &CustomerSyncUser,
    timeout: Duration,
) -> CustomerSyncOutcome {
    if !enabled {
        return CustomerSyncOutcome::SkippedDisabled;
    }

    let user_id = user.id.trim();
    let email = user.email.trim();
    if user_id.is_empty() || email.is_empty() {
        return CustomerSyncOutcome::SkippedInvalidInput;
    }

    match tokio::time::timeout(timeout, sync_shared_org_customer_inner(gateway, user_id, email, user.name.as_deref())).await {
        Ok(outcome) => outcome,
        Err(_) => {
            tracing::error!(
                email = %email,
                timeout_ms = timeout.as_millis(),
                "shared-org customer sync timed out; sign-up continues"
            );
            CustomerSyncOutcome::FailedIgnored("shared-org customer sync timed out".into())
        }
    }
}

async fn sync_shared_org_customer_inner<G: CustomerSyncGateway>(
    gateway: &G,
    user_id: &str,
    email: &str,
    name: Option<&str>,
) -> CustomerSyncOutcome {
    let existing = match gateway.find_customer_by_email(email).await {
        Ok(existing) => existing,
        Err(err) => {
            tracing::error!(
                email = %email,
                error = %err,
                "shared-org customer lookup failed; sign-up continues"
            );
            return CustomerSyncOutcome::FailedIgnored(err);
        }
    };

    let Some(existing) = existing else {
        return match gateway.create_customer(email, user_id, name).await {
            Ok(created) => CustomerSyncOutcome::Created {
                customer_id: created.id,
            },
            Err(err) => {
                tracing::error!(
                    email = %email,
                    error = %err,
                    "shared-org customer create failed; sign-up continues"
                );
                CustomerSyncOutcome::FailedIgnored(err)
            }
        };
    };

    match existing.external_id.as_deref().map(str::trim) {
        Some(existing_ext) if !existing_ext.is_empty() && existing_ext == user_id => {
            CustomerSyncOutcome::AlreadyLinked {
                customer_id: existing.id,
            }
        }
        Some(existing_ext) if !existing_ext.is_empty() => {
            tracing::warn!(
                customer_id = %existing.id,
                existing_external_id = %existing_ext,
                requested_external_id = %user_id,
                "billing customer already belongs to another app's external_id; skipping relink"
            );
            CustomerSyncOutcome::SkippedForeignExternalId {
                customer_id: existing.id,
                existing_external_id: existing_ext.to_owned(),
            }
        }
        _ => match gateway.link_external_id(&existing.id, user_id).await {
            Ok(()) => CustomerSyncOutcome::LinkedExisting {
                customer_id: existing.id,
            },
            Err(err) => {
                tracing::error!(
                    customer_id = %existing.id,
                    error = %err,
                    "shared-org customer link failed; sign-up continues"
                );
                CustomerSyncOutcome::FailedIgnored(err)
            }
        },
    }
}
