use crate::daemon::DaemonClient;
use crate::error::MonitorError;
use crate::guard::MonitorGuard;
use crate::identity;
use crate::proto::{AcquireRequest, MonitorId};

pub struct DistributedResource {
    monitor_id: MonitorId,
    client: DaemonClient,
}

impl DistributedResource {
    pub async fn new(namespace: &str, name: &str) -> Result<Self, MonitorError> {
        let client = DaemonClient::connect().await?;
        Ok(Self {
            monitor_id: MonitorId {
                namespace: namespace.to_string(),
                name: name.to_string(),
            },
            client,
        })
    }

    pub async fn acquire(&self) -> Result<MonitorGuard, MonitorError> {
        self.acquire_with_timeout(5000).await
    }

    pub async fn acquire_with_timeout(&self, timeout_ms: u32) -> Result<MonitorGuard, MonitorError> {
        let request = AcquireRequest {
            monitor: Some(self.monitor_id.clone()),
            context: Some(identity::build_context()),
            timeout_ms,
            idempotency_key: identity::idempotency_key(),
        };

        let response = self
            .client
            .clone()
            .stub()
            .acquire_lock(request)
            .await?
            .into_inner();

        Ok(MonitorGuard::new(
            response.lease_id,
            response.ttl_ms,
            response.reentrancy_depth,
            self.monitor_id.clone(),
            self.client.clone(),
        ))
    }
}
