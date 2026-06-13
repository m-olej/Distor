use std::fmt;

#[derive(Debug)]
pub enum MonitorError {
    ConnectionFailed(String),
    RpcFailed(String),
    LockNotHeld,
}

impl fmt::Display for MonitorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MonitorError::ConnectionFailed(msg) => write!(f, "connection failed: {msg}"),
            MonitorError::RpcFailed(msg) => write!(f, "rpc failed: {msg}"),
            MonitorError::LockNotHeld => write!(f, "lock not held"),
        }
    }
}

impl std::error::Error for MonitorError {}

impl From<tonic::transport::Error> for MonitorError {
    fn from(e: tonic::transport::Error) -> Self {
        MonitorError::ConnectionFailed(e.to_string())
    }
}

impl From<tonic::Status> for MonitorError {
    fn from(e: tonic::Status) -> Self {
        MonitorError::RpcFailed(e.to_string())
    }
}
