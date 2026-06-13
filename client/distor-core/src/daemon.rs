use crate::error::MonitorError;
use crate::proto::local_monitor_daemon_client::LocalMonitorDaemonClient;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

const DEFAULT_SOCKET_PATH: &str = "/tmp/distor.sock";

#[derive(Clone)]
pub(crate) struct DaemonClient {
    inner: LocalMonitorDaemonClient<Channel>,
}

impl DaemonClient {
    pub async fn connect() -> Result<Self, MonitorError> {
        Self::connect_to(DEFAULT_SOCKET_PATH).await
    }

    pub async fn connect_to(socket_path: &str) -> Result<Self, MonitorError> {
        let path = socket_path.to_owned();

        let channel = Endpoint::from_static("http://[::]:50051")
            .connect_with_connector(service_fn(move |_: Uri| {
                let path = path.clone();
                async move {
                    let stream = tokio::net::UnixStream::connect(path).await?;
                    Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(stream))
                }
            }))
            .await?;

        Ok(Self {
            inner: LocalMonitorDaemonClient::new(channel),
        })
    }

    pub fn stub(&mut self) -> &mut LocalMonitorDaemonClient<Channel> {
        &mut self.inner
    }
}
