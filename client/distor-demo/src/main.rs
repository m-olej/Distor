use std::io::Write;
use std::time::Instant;

use clap::Parser;
use distor_core::DistributedResource;

/// Distributed monitor demo — run as part of a scenario script.
#[derive(Parser, Clone)]
struct Args {
    /// Scenario to run
    #[arg(long)]
    scenario: String,

    /// Worker ID (determines color)
    #[arg(long, default_value_t = 0)]
    worker_id: u32,

    /// Total number of workers (for scenarios that need to coordinate)
    #[arg(long, default_value_t = 1)]
    workers: u32,

    /// Number of iterations for lock-contention cycles
    #[arg(long, default_value_t = 3)]
    iterations: u32,

    /// Simulated work duration in milliseconds while holding the lock
    #[arg(long, default_value_t = 200)]
    hold_ms: u64,

    /// If set, the worker will be killed after this many ms (zombie scenario)
    #[arg(long)]
    die_after_ms: Option<u64>,

    #[arg(skip)]
    thread_id: u32,
}

static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();

/// ANSI colors indexed by worker_id
const COLORS: &[&str] = &[
    "\x1b[36m", // cyan
    "\x1b[35m", // magenta
    "\x1b[33m", // yellow
    "\x1b[32m", // green
    "\x1b[34m", // blue
    "\x1b[91m", // bright red
    "\x1b[93m", // bright yellow
    "\x1b[95m", // bright magenta
];
const RESET: &str = "\x1b[0m";

fn log(worker_id: u32, thread_id: u32, action: &str, msg: &str) {
    let start = START.get_or_init(Instant::now);
    let elapsed = start.elapsed();
    let secs = elapsed.as_secs();
    let millis = elapsed.subsec_millis();
    let color = COLORS[worker_id as usize % COLORS.len()];
    let pid = std::process::id();
    let line = format!(
        "{secs:>3}.{millis:03} | {color}[WORKER_{worker_id}:{thread_id}]{RESET} PID {pid:<6} | {action:<5} -> {msg}\n"
    );
    let _ = std::io::stdout().lock().write_all(line.as_bytes());
}

type ScenarioFn = fn(Args) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    START.get_or_init(Instant::now);
    let args = Args::parse();
    let mut threads = Vec::new();

    let scenario_fn: ScenarioFn = match args.scenario.as_str() {
        "contention" => scenario_contention,
        "reentrancy" => scenario_reentrancy,
        "condvar" => scenario_condvar,
        "zombie" => scenario_zombie,
        _ => return Err("Unknown scenario".into())
    };
     
    for thread_id in 0..args.workers {
        let mut args_clone = args.clone();
        args_clone.thread_id = thread_id;

        threads.push(std::thread::spawn(move || {
            log(args_clone.worker_id, args_clone.thread_id, "SPAWN ", &format!("Starting thread"));
            scenario_fn(args_clone)
        }));
    } 

    for thread in threads {
        thread.join().unwrap()?;
    }

    Ok(())
}

/// Multiple workers compete for the same lock in a tight loop.
fn scenario_contention(args: Args) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let id = args.worker_id;
        let resource = DistributedResource::new("demo", "contention-lock").await?;

        for i in 0..args.iterations {
            log(id, args.thread_id, "REQ  ", &format!("iteration {}/{}", i + 1, args.iterations));
            let guard = resource.acquire().await?;
            log(
                id,
                args.thread_id,
                "GRANT",
                &format!(
                    "fencing_token={} ttl={}ms depth={}",
                    guard.fencing_token(),
                    guard.ttl_ms(),
                    guard.reentrancy_depth()
                ),
            );

            // Simulate critical section work
            tokio::time::sleep(std::time::Duration::from_millis(args.hold_ms)).await;
            log(id, args.thread_id, "WORK ", &format!("held lock for {}ms", args.hold_ms));

            guard.release().await?;
            log(id, args.thread_id, "FREE ", "released lock");
        }

        log(id, args.thread_id, "DONE ", "scenario complete");
        Ok(())
    })
}

/// Single worker demonstrates recursive lock acquisition.
fn scenario_reentrancy(args: Args) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let id = args.worker_id;
        let resource = DistributedResource::new("demo", "reentrant-lock").await?;

        log(id, args.thread_id, "REQ  ", "outer acquire");
        let guard1 = resource.acquire().await?;
        log(
            id,
            args.thread_id,
            "GRANT",
            &format!("fencing_token={} depth={}", guard1.fencing_token(), guard1.reentrancy_depth()),
        );

        log(id, args.thread_id, "REQ  ", "inner acquire (reentrant)");
        let guard2 = resource.acquire().await?;
        log(
            id,
            args.thread_id,
            "GRANT",
            &format!("fencing_token={} depth={}", guard2.fencing_token(), guard2.reentrancy_depth()),
        );

        log(id, args.thread_id, "REQ  ", "innermost acquire (reentrant)");
        let guard3 = resource.acquire().await?;
        log(
            id,
            args.thread_id,
            "GRANT",
            &format!("fencing_token={} depth={}", guard3.fencing_token(), guard3.reentrancy_depth()),
        );

        tokio::time::sleep(std::time::Duration::from_millis(args.hold_ms)).await;

        log(id, args.thread_id, "FREE ", "release depth 3 -> 2");
        guard3.release().await?;
        log(id, args.thread_id, "FREE ", "release depth 2 -> 1");
        guard2.release().await?;
        log(id, args.thread_id, "FREE ", "release depth 1 -> 0 (fully released)");
        guard1.release().await?;

        log(id, args.thread_id, "DONE ", "reentrancy scenario complete");
        Ok(())
    })
}

/// Producer-consumer pattern using condition variables.
/// worker_id=0 is the producer, all others are consumers.
fn scenario_condvar(args: Args) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {

        let id = args.worker_id;
        let resource = DistributedResource::new("demo", "condvar-lock").await?;

        if id == 0 {
            // Producer: acquire lock, wait a bit for consumers to enqueue, then signal
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;

            log(id, args.thread_id, "REQ  ", "producer acquiring lock");
            let guard = resource.acquire().await?;
            log(
                id,
                args.thread_id,
                "GRANT",
                &format!("fencing_token={}", guard.fencing_token()),
            );

            log(id, args.thread_id, "WORK ", "producing data...");
            tokio::time::sleep(std::time::Duration::from_millis(args.hold_ms)).await;

            let woken = guard.signal_all("data-ready").await?;
            log(id, args.thread_id, "SIG  ", &format!("broadcast data-ready, woke {woken} consumers"));

            guard.release().await?;
            log(id, args.thread_id, "FREE ", "producer released lock");
            log(id, args.thread_id, "DONE ", "producer complete");
        } else {
            // Consumer: acquire lock, wait on condition, then process
            log(id, args.thread_id, "REQ  ", "consumer acquiring lock");
            let mut guard = resource.acquire().await?;
            log(
                id,
                args.thread_id,
                "GRANT",
                &format!("fencing_token={}", guard.fencing_token()),
            );

            log(id, args.thread_id, "WAIT ", "waiting on data-ready condition");
            guard.wait("data-ready").await?;
            log(
                id,
                args.thread_id,
                "WAKE ",
                &format!(
                    "woken! new fencing_token={} ttl={}ms",
                    guard.fencing_token(),
                    guard.ttl_ms()
                ),
            );

            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            log(id, args.thread_id, "WORK ", "consuming data...");

            guard.release().await?;
            log(id, args.thread_id, "FREE ", "consumer released lock");
            log(id, args.thread_id, "DONE ", "consumer complete");
        }

        Ok(())
    })
}

/// Worker acquires the lock and then gets killed, demonstrating TTL eviction.
fn scenario_zombie(args: Args) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {

        let id = args.worker_id;
        let resource = DistributedResource::new("demo", "zombie-lock").await?;

        if let Some(die_after) = args.die_after_ms {
            // This worker will be killed — acquire and hold forever
            log(id, args.thread_id, "REQ  ", "zombie acquiring lock");
            let guard = resource.acquire().await?;
            log(
                id,
                args.thread_id,
                "GRANT",
                &format!("fencing_token={} (will die in {}ms)", guard.fencing_token(), die_after),
            );

            // Hold lock until killed
            log(id, args.thread_id, "HOLD ", &format!("holding lock... kill -9 expected in {die_after}ms"));
            tokio::time::sleep(std::time::Duration::from_millis(die_after + 60000)).await;

            // Should never reach here
            guard.release().await?;
        } else {
            // Normal worker — wait for the zombie to die, then acquire
            log(id, args.thread_id, "REQ  ", "waiting to acquire lock (zombie holds it)");
            let guard = resource.acquire().await?;
            log(
                id,
                args.thread_id,
                "GRANT",
                &format!(
                    "fencing_token={} (acquired after TTL eviction!)",
                    guard.fencing_token()
                ),
            );

            tokio::time::sleep(std::time::Duration::from_millis(args.hold_ms)).await;
            guard.release().await?;
            log(id, args.thread_id, "FREE ", "released lock");
            log(id, args.thread_id, "DONE ", "survivor complete");
        }

        Ok(())
    })
}
