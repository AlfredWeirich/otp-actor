//! # Actor Monitors (Erlang-style `monitor/2` and `DOWN` notifications)
//!
//! An [`ActorMonitor`] observes the lifecycle of **any** supervised actor — regardless of which
//! supervisor owns it — and reports every time a running instance goes *down*
//! (crash, restart wave, clean stop, or permanent failure) as a [`DownEvent`].
//!
//! Monitors are purely passive: they subscribe to the reactive per-child slot channel that
//! supervisors already publish, so they add **zero** overhead to the data plane and never
//! influence supervision decisions (unlike links, a monitored actor's death does not take the
//! monitoring actor down).
//!
//! There are two ways to consume monitor events:
//!
//! - **Pull**: `client.monitor()` returns an [`ActorMonitor`]; call [`ActorMonitor::next_down`]
//!   in a loop (e.g. from a plain `tokio::spawn` task or a test).
//! - **Push**: inside a [`StatefulActor`](super::stateful_actor::StatefulActor), call
//!   [`ActorContext::monitor`](super::stateful_actor::ActorContext::monitor) to have `DOWN`
//!   notifications delivered as ordinary messages into the actor's own mailbox. The forwarding
//!   task is bound to the actor instance and is cancelled automatically when it stops.
//!
//! ## Semantics
//!
//! - One [`DownEvent`] is emitted **per observed instance** that leaves the `Running` state.
//! - [`DownReason::Restarting`] is *non-terminal*: a replacement instance is (or may be) coming
//!   and the monitor keeps watching it. [`DownReason::Stopped`] and [`DownReason::Failed`] are
//!   *terminal*: after delivering them, [`ActorMonitor::next_down`] returns `None`.
//! - Monitoring an actor that is already terminal yields the terminal event immediately
//!   (like monitoring a dead process in Erlang).
//! - Because the underlying channel is a `watch`, very fast restart cycles may be coalesced; the
//!   monitor still reports a down event whenever it observes that the instance id changed.

use std::sync::Arc;

use tokio::sync::watch;

use super::model::SupervisorError;
use super::supervisor::{ChildStatus, SlotState, SupervisorHandle};

/// Why a monitored actor instance went down.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DownReason {
    /// The instance terminated (crash, panic, or restart wave of its supervisor) and the
    /// supervisor is restarting it or waiting in backoff. This event is **non-terminal**.
    Restarting,
    /// The actor stopped cleanly and will not be restarted (terminal).
    Stopped,
    /// The actor failed permanently (restart budget exhausted) or its supervisor is gone
    /// (`SupervisorError::SupervisorUnavailable`) (terminal).
    Failed(SupervisorError),
}

impl DownReason {
    /// Returns `true` if no further events will follow for this monitor.
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        !matches!(self, Self::Restarting)
    }
}

/// `DOWN` notification emitted by an [`ActorMonitor`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownEvent {
    /// Registered name of the monitored actor.
    pub name: String,
    /// Instance id that went down, or `None` if the actor was never observed running
    /// (e.g. monitoring an already failed actor).
    pub instance_id: Option<usize>,
    /// Reason the instance went down.
    pub reason: DownReason,
}

/// Something an [`ActorMonitor`] can be created for (implemented by
/// [`ActorClient`](super::stateful_actor::ActorClient) and
/// [`ResourceClient`](super::generic_actor::ResourceClient)).
pub trait Monitorable {
    /// Creates a new independent [`ActorMonitor`] observing the current state of this actor.
    fn monitor(&self) -> ActorMonitor;
}

impl<A: super::stateful_actor::StatefulActor> Monitorable for super::stateful_actor::ActorClient<A> {
    fn monitor(&self) -> ActorMonitor {
        Self::monitor(self)
    }
}

impl<T, E> Monitorable for super::generic_actor::ResourceClient<T, E>
where
    T: Clone + Send + Sync + 'static,
    E: Clone + Send + Sync + 'static,
{
    fn monitor(&self) -> ActorMonitor {
        Self::monitor(self)
    }
}

/// Passive observer of a supervised actor's lifecycle. See the [module docs](self).
#[derive(Debug)]
pub struct ActorMonitor {
    name: Arc<str>,
    rx: watch::Receiver<SlotState>,
    supervisor: SupervisorHandle,
    /// Instance currently being watched while in the `Running` state.
    current: Option<usize>,
    finished: bool,
}

impl ActorMonitor {
    pub(crate) fn new(
        name: Arc<str>,
        rx: watch::Receiver<SlotState>,
        supervisor: SupervisorHandle,
    ) -> Self {
        // Capture the instance that is running right now so a restart that completes before the
        // first poll is still reported against the correct instance.
        let current = match &*rx.borrow() {
            SlotState::Running { instance_id, .. } => Some(*instance_id),
            _ => None,
        };
        Self {
            name,
            rx,
            supervisor,
            current,
            finished: false,
        }
    }

    /// Returns the name of the monitored actor.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns `true` once a terminal [`DownEvent`] has been delivered.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.finished
    }

    fn event(&self, instance_id: Option<usize>, reason: DownReason) -> DownEvent {
        DownEvent {
            name: self.name.to_string(),
            instance_id,
            reason,
        }
    }

    /// Waits for the next instance of the monitored actor to go down.
    ///
    /// Returns `None` after a terminal event ([`DownReason::Stopped`] / [`DownReason::Failed`])
    /// has been delivered. Cancel-safe: dropping the future loses no events.
    pub async fn next_down(&mut self) -> Option<DownEvent> {
        loop {
            if self.finished {
                return None;
            }

            let status = ChildStatus::from(&*self.rx.borrow_and_update());
            match status {
                ChildStatus::Running { instance_id } => match self.current {
                    None => self.current = Some(instance_id),
                    Some(prev) if prev != instance_id => {
                        // A restart cycle completed between two observations.
                        self.current = Some(instance_id);
                        return Some(self.event(Some(prev), DownReason::Restarting));
                    }
                    Some(_) => {}
                },
                ChildStatus::Restarting { .. } => {
                    if let Some(prev) = self.current.take() {
                        return Some(self.event(Some(prev), DownReason::Restarting));
                    }
                }
                ChildStatus::Stopped => {
                    self.finished = true;
                    let prev = self.current.take();
                    return Some(self.event(prev, DownReason::Stopped));
                }
                ChildStatus::Failed(err) => {
                    self.finished = true;
                    let prev = self.current.take();
                    return Some(self.event(prev, DownReason::Failed(err)));
                }
            }

            if self.rx.changed().await.is_err() {
                // The slot sender was dropped (e.g. the parent supervisor restarted): re-resolve.
                match self.supervisor.resolve_child_slot(&self.name).await {
                    Ok(new_rx) => {
                        self.rx = new_rx;
                        if let Some(prev) = self.current.take() {
                            return Some(self.event(Some(prev), DownReason::Restarting));
                        }
                    }
                    Err(err) => {
                        self.finished = true;
                        let prev = self.current.take();
                        return Some(self.event(prev, DownReason::Failed(err)));
                    }
                }
            }
        }
    }
}
