use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tokio::task::AbortHandle;
use tokio_stream::StreamExt;

use crate::daemon::DaemonClient;
use crate::identity;
use crate::proto::{HeartbeatRequest, MonitorId, ReleaseRequest, SignalRequest, WaitRequest};

pub struct MonitorGuard {
    lease_id: u64,
    ttl_ms: u32,
    reentrancy_depth: u32,
    monitor_id: MonitorId,
    client: DaemonClient,
    released: bool,
    heartbeat_handle: AbortHandle,
    invalidated: Arc<AtomicBool>,
}

impl MonitorGuard {
    pub(crate) fn new(
        lease_id: u64,
        ttl_ms: u32,
        reentrancy_depth: u32,
        monitor_id: MonitorId,
        client: DaemonClient,
    ) -> Self {
        let invalidated = Arc::new(AtomicBool::new(false));
        let heartbeat_handle = Self::spawn_heartbeat(
            monitor_id.clone(),
            lease_id,
            ttl_ms,
            client.clone(),
            invalidated.clone(),
        );

        Self {
            lease_id,
            ttl_ms,
            reentrancy_depth,
            monitor_id,
            client,
            released: false,
            heartbeat_handle,
            invalidated,
        }
    }

    pub fn fencing_token(&self) -> u64 {
        self.lease_id
    }

    pub fn ttl_ms(&self) -> u32 {
        self.ttl_ms
    }

    pub fn reentrancy_depth(&self) -> u32 {
        self.reentrancy_depth
    }

    /// Returns `false` if the server has revoked this lease (e.g. due to a missed heartbeat).
    pub fn is_valid(&self) -> bool {
        !self.invalidated.load(Ordering::Acquire)
    }

    /// Explicitly release the lock and await confirmation from the daemon.
    pub async fn release(mut self) -> Result<(), crate::error::MonitorError> {
        self.released = true;
        self.heartbeat_handle.abort();
        let mut client = self.client.clone();
        let request = self.build_release_request();
        client.stub().release_lock(request).await?;
        Ok(())
    }

    /// Atomically release the lock and wait on a condition variable.
    ///
    /// This blocks until another thread signals the condition AND the server
    /// has re-acquired the lock for this context. On return, the guard holds
    /// a fresh lease with a new fencing token (Mesa semantics).
    pub async fn wait(&mut self, condition_name: &str) -> Result<(), crate::error::MonitorError> {
        // Stop heartbeat — we're releasing the lock
        self.heartbeat_handle.abort();

        let request = WaitRequest {
            monitor: Some(self.monitor_id.clone()),
            context: Some(identity::build_context()),
            condition_name: condition_name.to_string(),
            lease_id: self.lease_id,
        };

        let mut response_stream = self
            .client
            .clone()
            .stub()
            .wait_condition(request)
            .await?
            .into_inner();

        match response_stream.next().await {
            Some(Ok(wakeup)) => {
                self.lease_id = wakeup.new_lease_id;
                self.ttl_ms = wakeup.new_ttl_ms;
                self.reentrancy_depth = 1;

                // Restart heartbeat with the new lease
                self.invalidated.store(false, Ordering::Release);
                self.heartbeat_handle = Self::spawn_heartbeat(
                    self.monitor_id.clone(),
                    self.lease_id,
                    self.ttl_ms,
                    self.client.clone(),
                    self.invalidated.clone(),
                );

                Ok(())
            }
            Some(Err(status)) => Err(crate::error::MonitorError::from(status)),
            None => Err(crate::error::MonitorError::RpcFailed(
                "wait stream closed unexpectedly".to_string(),
            )),
        }
    }

    /// Signal one thread waiting on a condition variable.
    ///
    /// The caller retains the lock (Mesa: signal-and-continue).
    /// Returns the number of threads woken (0 or 1).
    pub async fn signal(&self, condition_name: &str) -> Result<u32, crate::error::MonitorError> {
        self.signal_inner(condition_name, false).await
    }

    /// Signal all threads waiting on a condition variable.
    ///
    /// The caller retains the lock (Mesa: signal-and-continue).
    /// Returns the number of threads woken.
    pub async fn signal_all(
        &self,
        condition_name: &str,
    ) -> Result<u32, crate::error::MonitorError> {
        self.signal_inner(condition_name, true).await
    }

    async fn signal_inner(
        &self,
        condition_name: &str,
        signal_all: bool,
    ) -> Result<u32, crate::error::MonitorError> {
        let request = SignalRequest {
            monitor: Some(self.monitor_id.clone()),
            condition_name: condition_name.to_string(),
            signal_all,
            lease_id: self.lease_id,
            idempotency_key: identity::idempotency_key(),
        };

        let response = self
            .client
            .clone()
            .stub()
            .signal_condition(request)
            .await?
            .into_inner();

        Ok(response.threads_woken)
    }

    fn build_release_request(&self) -> ReleaseRequest {
        ReleaseRequest {
            monitor: Some(self.monitor_id.clone()),
            context: Some(identity::build_context()),
            lease_id: self.lease_id,
            idempotency_key: identity::idempotency_key(),
        }
    }

    fn spawn_heartbeat(
        monitor_id: MonitorId,
        lease_id: u64,
        ttl_ms: u32,
        mut client: DaemonClient,
        invalidated: Arc<AtomicBool>,
    ) -> AbortHandle {
        let interval = std::time::Duration::from_millis((ttl_ms / 3).max(1) as u64);

        let task = tokio::spawn(async move {
            // Open bidirectional stream
            let request_stream = async_stream::stream! {
                let mut tick = tokio::time::interval(interval);
                loop {
                    tick.tick().await;
                    yield HeartbeatRequest {
                        monitor: Some(monitor_id.clone()),
                        lease_id,
                    };
                }
            };

            let response = client.stub().maintain_lease(request_stream).await;
            let mut response_stream = match response {
                Ok(r) => r.into_inner(),
                Err(_) => {
                    invalidated.store(true, Ordering::Release);
                    return;
                }
            };

            while let Some(result) = response_stream.next().await {
                match result {
                    Ok(resp) if !resp.is_valid => {
                        invalidated.store(true, Ordering::Release);
                        return;
                    }
                    Err(_) => {
                        invalidated.store(true, Ordering::Release);
                        return;
                    }
                    _ => {}
                }
            }
        });

        task.abort_handle()
    }
}

impl Drop for MonitorGuard {
    fn drop(&mut self) {
        self.heartbeat_handle.abort();

        if self.released {
            return;
        }

        // Fire-and-forget: best-effort release via the current tokio runtime.
        // If the runtime is shutting down, the server-side TTL lease mechanism
        // will evict the stale lock automatically.
        let mut client = self.client.clone();
        let request = self.build_release_request();
        tokio::spawn(async move {
            let _ = client.stub().release_lock(request).await;
        });
    }
}
