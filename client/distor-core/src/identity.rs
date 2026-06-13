use crate::proto::ExecutionContext;

pub(crate) fn build_context() -> ExecutionContext {
    ExecutionContext {
        host_id: hostname(),
        process_id: std::process::id(),
        thread_id: thread_id(),
    }
}

fn hostname() -> String {
    std::fs::read_to_string("/etc/hostname")
        .unwrap_or_else(|_| "unknown".into())
        .trim()
        .to_string()
}

fn thread_id() -> u64 {
    let id = format!("{:?}", std::thread::current().id());
    id.trim_start_matches("ThreadId(")
        .trim_end_matches(')')
        .parse()
        .unwrap_or(0)
}

pub(crate) fn idempotency_key() -> String {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    RandomState::new().build_hasher().finish().to_string()
}
