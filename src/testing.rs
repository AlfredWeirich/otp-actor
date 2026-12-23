//! # Testing Utilities (`--features testing`)
//!
//! Helpers that make supervision-tree tests short and deterministic:
//!
//! - [`TestSupervisor`]: a root supervisor with ergonomic child-service creation and shutdown.
//! - Status waiters ([`wait_for_status`], [`wait_running`], [`wait_restarted`], [`wait_stopped`],
//!   [`wait_failed`]) that block on the supervisor's reactive slot channel (no sleep polling) and
//!   fail with a descriptive [`TestingError::Timeout`] instead of hanging the test.
//! - [`DownRecorder`]: records every [`DownEvent`] of an actor so tests can
//!   assert exact restart counts (`recorder.wait_for_count(2, ..)`, `recorder.restarts()`).
//! - Virtual-time helpers ([`settle`], [`advance`]) for `#[tokio::test(start_paused = true)]`
//!   tests, so restart backoff, TTLs, and timers run instantly and deterministically.
//!
//! Combine with the `chaos_test` feature (`ActorClient::simulate_crash`, ...) to inject failures.
//!
//! ```rust
//! use std::time::Duration;
//! use otp_actor::testing::{DownRecorder, TestSupervisor, wait_restarted};
//! use otp_actor::{ActorContext, StatefulActor, StatefulActorBuilder};
//!
//! #[derive(Default)]
//! struct Noop;
//! impl StatefulActor for Noop {
//!     type Message = ();
//!     type Response = ();
//!     type Error = String;
//!     async fn handle(&mut self, _: (), _: &mut ActorContext<Self>) -> Result<(), String> { Ok(()) }
//! }
//!
//! # #[tokio::main(flavor = "current_thread", start_paused = true)]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let sup = TestSupervisor::new();
//! let service = sup.service("svc").await?;
//! let client = StatefulActorBuilder::from_default::<Noop>("noop")
//!     .restart_type(otp_actor::RestartType::Permanent)
//!     .spawn(&service)
//!     .await?;
//!
//! let recorder = DownRecorder::new(&client);
//! client.simulate_crash().await?;
//! wait_restarted(&service, "noop", 1, Duration::from_secs(5)).await?;
//! assert_eq!(recorder.wait_for_count(1, Duration::from_secs(5)).await?, 1);
//! sup.shutdown().await?;
//! # Ok(())
//! # }
//! ```

use std::ops::Deref;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use thiserror::Error;
use tokio::sync::watch;
use tokio::task::AbortHandle;

use crate::actor::{
    ChildStatus, DownEvent, DownReason, Monitorable, Supervisor, SupervisorError, SupervisorHandle,
};

/// Errors returned by the testing helpers.
#[non_exhaustive]
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum TestingError {
    /// The awaited condition was not reached within `timeout`.
    #[error("Timed out after {timeout:?} waiting for {what}")]
    Timeout {
        /// Human-readable description of the awaited condition.
        what: String,
        /// Timeout that elapsed.
        timeout: Duration,
    },
    /// The underlying supervisor operation failed.
    #[error(transparent)]
    Supervisor(#[from] SupervisorError),
}

/// Root supervisor wrapper for tests; dereferences to [`SupervisorHandle`].
#[derive(Debug, Clone)]
pub struct TestSupervisor {
    root: SupervisorHandle,
}

impl Default for TestSupervisor {
    fn default() -> Self {
        Self::new()
    }
}

impl TestSupervisor {
    /// Creates a fresh root supervisor named `test-root`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            root: Supervisor::new("test-root"),
        }
    }

    /// Spawns a child service supervisor under the root.
    pub async fn service(&self, name: impl Into<String>) -> Result<SupervisorHandle, SupervisorError> {
        Supervisor::spawn_child(name, &self.root).await
    }

    /// Gracefully shuts down the whole tree.
    pub async fn shutdown(&self) -> Result<(), SupervisorError> {
        self.root.shutdown().await
    }
}

impl Deref for TestSupervisor {
    type Target = SupervisorHandle;

    fn deref(&self) -> &SupervisorHandle {
        &self.root
    }
}

/// Waits until `child` of `sup` satisfies `predicate`, or fails with [`TestingError::Timeout`].
pub async fn wait_for_status<F>(
    sup: &SupervisorHandle,
    child: &str,
    timeout: Duration,
    predicate: F,
) -> Result<ChildStatus, TestingError>
where
    F: FnMut(&ChildStatus) -> bool,
{
    let mut watcher = sup.watch_child_status(child).await?;
    match tokio::time::timeout(timeout, watcher.wait_for(predicate)).await {
        Ok(res) => Ok(res?),
        Err(_) => Err(TestingError::Timeout {
            what: format!("status of child '{child}'"),
            timeout,
        }),
    }
}

/// Waits until `child` is [`ChildStatus::Running`] and returns its instance id.
pub async fn wait_running(
    sup: &SupervisorHandle,
    child: &str,
    timeout: Duration,
) -> Result<usize, TestingError> {
    let status = wait_for_status(sup, child, timeout, ChildStatus::is_running).await?;
    Ok(status.instance_id().unwrap_or_default())
}

/// Waits until `child` runs with an instance id greater than `previous_instance_id`
/// (i.e. it was restarted at least once since you observed `previous_instance_id`).
pub async fn wait_restarted(
    sup: &SupervisorHandle,
    child: &str,
    previous_instance_id: usize,
    timeout: Duration,
) -> Result<usize, TestingError> {
    let status = wait_for_status(sup, child, timeout, |s| {
        s.is_running() && s.instance_id().is_some_and(|id| id > previous_instance_id)
    })
    .await?;
    Ok(status.instance_id().unwrap_or_default())
}

/// Waits until `child` is [`ChildStatus::Stopped`].
pub async fn wait_stopped(
    sup: &SupervisorHandle,
    child: &str,
    timeout: Duration,
) -> Result<(), TestingError> {
    wait_for_status(sup, child, timeout, ChildStatus::is_stopped)
        .await
        .map(|_| ())
}

/// Waits until `child` is permanently [`ChildStatus::Failed`] and returns the error.
pub async fn wait_failed(
    sup: &SupervisorHandle,
    child: &str,
    timeout: Duration,
) -> Result<SupervisorError, TestingError> {
    let status = wait_for_status(sup, child, timeout, ChildStatus::is_failed).await?;
    Ok(status
        .failure_error()
        .cloned()
        .unwrap_or(SupervisorError::SupervisorUnavailable))
}

/// Records every [`DownEvent`] of an actor in the background for later assertions.
#[derive(Debug)]
pub struct DownRecorder {
    events: Arc<Mutex<Vec<DownEvent>>>,
    count_rx: watch::Receiver<usize>,
    task: AbortHandle,
}

impl DownRecorder {
    /// Starts recording down events of `target` (the recording task stops on drop).
    pub fn new<M: Monitorable>(target: &M) -> Self {
        let mut monitor = target.monitor();
        let events = Arc::new(Mutex::new(Vec::new()));
        let (count_tx, count_rx) = watch::channel(0usize);
        let sink = Arc::clone(&events);
        let task = tokio::spawn(async move {
            while let Some(event) = monitor.next_down().await {
                let len = {
                    let mut guard = sink.lock().unwrap_or_else(PoisonError::into_inner);
                    guard.push(event);
                    guard.len()
                };
                let _ = count_tx.send(len);
            }
        })
        .abort_handle();
        Self {
            events,
            count_rx,
            task,
        }
    }

    /// Returns all events recorded so far.
    #[must_use]
    pub fn events(&self) -> Vec<DownEvent> {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Returns the number of recorded events.
    #[must_use]
    pub fn count(&self) -> usize {
        *self.count_rx.borrow()
    }

    /// Returns the number of non-terminal ([`DownReason::Restarting`]) events recorded so far.
    #[must_use]
    pub fn restarts(&self) -> usize {
        self.events()
            .iter()
            .filter(|e| e.reason == DownReason::Restarting)
            .count()
    }

    /// Waits until at least `n` events were recorded; returns the current count.
    pub async fn wait_for_count(&self, n: usize, timeout: Duration) -> Result<usize, TestingError> {
        let mut rx = self.count_rx.clone();
        match tokio::time::timeout(timeout, rx.wait_for(|&c| c >= n)).await {
            Ok(Ok(count)) => Ok(*count),
            _ => Err(TestingError::Timeout {
                what: format!("{n} down event(s) (got {})", self.count()),
                timeout,
            }),
        }
    }
}

impl Drop for DownRecorder {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Yields to the scheduler several times so spawned tasks and watch notifications can run.
pub async fn settle() {
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
}

/// Advances Tokio's virtual clock by `duration` and lets triggered tasks run.
///
/// Requires a paused clock (`#[tokio::test(start_paused = true)]`).
pub async fn advance(duration: Duration) {
    tokio::time::advance(duration).await;
    settle().await;
}
