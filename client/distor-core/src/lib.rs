mod daemon;
mod error;
mod guard;
mod identity;
mod resource;

pub use error::MonitorError;
pub use guard::MonitorGuard;
pub use resource::DistributedResource;

pub(crate) mod proto {
    tonic::include_proto!("distributed_monitor.v1");
}
