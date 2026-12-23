//! # Local Process Registry (`register` / `whereis`)
//!
//! A [`Registry`] maps unique names to actor clients ([`ActorClient`](super::stateful_actor::ActorClient),
//! [`ResourceClient`](super::generic_actor::ResourceClient)) so that independent parts of an
//! application can find each other without threading handles through every constructor
//! (Erlang `register/2` + `whereis/1`).
//!
//! ## Key properties
//!
//! - **Restart-transparent**: clients self-heal across crashes, so a registered name stays valid
//!   when the actor restarts — no re-registration needed.
//! - **Auto-cleanup**: when the actor stops cleanly or fails permanently, its entry is removed
//!   automatically (via an internal [`ActorMonitor`](super::monitor::ActorMonitor)). Re-registered names are never removed by a
//!   stale watcher.
//! - **Type-safe lookup**: [`Registry::whereis`] downcasts to the requested client type and
//!   returns [`RegistryError::TypeMismatch`] instead of panicking.
//! - **Explicit scope**: a registry is a cheap, cloneable handle (`Arc` inside) — create one per
//!   application, subsystem, or test; there is no hidden global state.
//!
//! Registration spawns a small watcher task, so [`Registry::register`] must be called from within
//! a Tokio runtime.

use std::any::{Any, TypeId, type_name};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

use thiserror::Error;
use tokio::task::AbortHandle;

use super::monitor::Monitorable;

/// Errors returned by [`Registry`] operations.
#[non_exhaustive]
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RegistryError {
    /// The name is already registered.
    #[error("Name '{0}' is already registered")]
    NameTaken(String),
    /// No actor is registered under this name.
    #[error("No actor registered under name '{0}'")]
    NotFound(String),
    /// An actor is registered under this name, but with a different client type.
    #[error("Name '{name}' is registered as {registered}, requested {expected}")]
    TypeMismatch {
        /// Looked-up name.
        name: String,
        /// Client type requested by the caller.
        expected: &'static str,
        /// Client type that was registered.
        registered: &'static str,
    },
}

struct Entry {
    token: u64,
    type_id: TypeId,
    type_name: &'static str,
    client: Box<dyn Any + Send + Sync>,
    watcher: AbortHandle,
}

#[derive(Default)]
struct Inner {
    entries: RwLock<HashMap<String, Entry>>,
    next_token: AtomicU64,
}

impl Drop for Inner {
    fn drop(&mut self) {
        let entries = self
            .entries
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        for entry in entries.values() {
            entry.watcher.abort();
        }
    }
}

/// Cloneable name registry for actor clients. See the [module docs](self).
///
/// ```rust
/// use otp_actor::{ActorContext, Registry, StatefulActor, StatefulActorBuilder, Supervisor, ActorClient};
///
/// #[derive(Default)]
/// struct Echo;
/// impl StatefulActor for Echo {
///     type Message = String;
///     type Response = String;
///     type Error = String;
///     async fn handle(&mut self, msg: String, _ctx: &mut ActorContext<Self>) -> Result<String, String> {
///         Ok(msg)
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let root = Supervisor::new_root();
/// let client = StatefulActorBuilder::from_default::<Echo>("echo").spawn(&root).await?;
///
/// let registry = Registry::new();
/// registry.register("echo", &client)?;
///
/// let found: ActorClient<Echo> = registry.whereis("echo")?;
/// assert_eq!(found.call("hi".into()).await?, "hi");
/// # root.shutdown().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Default)]
pub struct Registry {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registry")
            .field("names", &self.names())
            .finish()
    }
}

impl Registry {
    /// Creates an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a clone of `client` under `name`.
    ///
    /// Returns [`RegistryError::NameTaken`] if the name is in use. The entry is removed
    /// automatically once the actor stops cleanly or fails permanently.
    ///
    /// # Panics
    ///
    /// Panics if called outside of a Tokio runtime (a watcher task is spawned).
    pub fn register<C>(&self, name: impl Into<String>, client: &C) -> Result<(), RegistryError>
    where
        C: Monitorable + Clone + Send + Sync + 'static,
    {
        let name = name.into();
        let mut monitor = client.monitor();
        let mut entries = self
            .inner
            .entries
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if entries.contains_key(&name) {
            return Err(RegistryError::NameTaken(name));
        }

        let token = self.inner.next_token.fetch_add(1, Ordering::Relaxed);
        let weak = Arc::downgrade(&self.inner);
        let key = name.clone();
        let watcher = tokio::spawn(async move {
            // Restarts are transparent; the loop ends after a terminal event.
            while monitor.next_down().await.is_some() {}
            if let Some(inner) = weak.upgrade() {
                let mut entries = inner.entries.write().unwrap_or_else(PoisonError::into_inner);
                if entries.get(&key).is_some_and(|e| e.token == token) {
                    entries.remove(&key);
                }
            }
        })
        .abort_handle();

        entries.insert(
            name,
            Entry {
                token,
                type_id: TypeId::of::<C>(),
                type_name: type_name::<C>(),
                client: Box::new(client.clone()),
                watcher,
            },
        );
        Ok(())
    }

    /// Looks up the client registered under `name` as type `C`.
    pub fn whereis<C>(&self, name: &str) -> Result<C, RegistryError>
    where
        C: Clone + 'static,
    {
        let entries = self
            .inner
            .entries
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let entry = entries
            .get(name)
            .ok_or_else(|| RegistryError::NotFound(name.to_string()))?;
        if entry.type_id != TypeId::of::<C>() {
            return Err(RegistryError::TypeMismatch {
                name: name.to_string(),
                expected: type_name::<C>(),
                registered: entry.type_name,
            });
        }
        entry
            .client
            .downcast_ref::<C>()
            .cloned()
            .ok_or_else(|| RegistryError::NotFound(name.to_string()))
    }

    /// Removes `name` from the registry. Returns `true` if it was registered.
    pub fn unregister(&self, name: &str) -> bool {
        let removed = self
            .inner
            .entries
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(name);
        removed.is_some_and(|entry| {
            entry.watcher.abort();
            true
        })
    }

    /// Returns `true` if `name` is currently registered.
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.inner
            .entries
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(name)
    }

    /// Returns all registered names in sorted order.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .inner
            .entries
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .cloned()
            .collect();
        names.sort();
        names
    }

    /// Returns the number of registered names.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner
            .entries
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Returns `true` if no names are registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
