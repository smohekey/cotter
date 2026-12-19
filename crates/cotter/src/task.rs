//! Work tracking for the daemon's lifetime rule.

use std::{
	collections::HashMap,
	future::Future,
	sync::{
		Arc, Mutex,
		atomic::{AtomicU64, Ordering},
	},
	time::Duration,
};

use tokio::{
	runtime::Handle,
	sync::watch,
	task::{AbortHandle, JoinHandle},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LifecycleState {
	/// Open connections plus tasks spawned through `ServerContext::spawn`.
	pub work: usize,
	/// Whether at least one connection has completed the handshake.
	pub served: bool,
}

/// Tracks open connections and application-spawned work, and owns the abort handles for forced
/// shutdown after the graceful deadline.
pub(crate) struct Tracker {
	state: Mutex<LifecycleState>,
	watch: watch::Sender<LifecycleState>,
	aborts: Mutex<HashMap<u64, AbortHandle>>,
	next_task: AtomicU64,
	handle: Handle,
}

impl Tracker {
	pub(crate) fn new() -> Arc<Self> {
		let (watch, _) = watch::channel(LifecycleState {
			work: 0,
			served: false,
		});
		Arc::new(Self {
			state: Mutex::new(LifecycleState {
				work: 0,
				served: false,
			}),
			watch,
			aborts: Mutex::new(HashMap::new()),
			next_task: AtomicU64::new(0),
			handle: Handle::current(),
		})
	}

	pub(crate) fn has_served(&self) -> bool {
		self.state.lock().unwrap().served
	}

	fn update(&self, change: impl FnOnce(&mut LifecycleState)) {
		let mut state = self.state.lock().unwrap();
		change(&mut state);
		self.watch.send_replace(*state);
	}

	pub(crate) fn mark_served(&self) {
		self.update(|state| state.served = true);
	}

	/// Counts pending work until the returned guard is dropped.
	///
	/// Used for an accepted connection while its handshake is being classified. The task can drop
	/// the guard to stop counting once it has either spawned tracked application work or decided
	/// the connection is a control connection and therefore untracked.
	pub(crate) fn begin_work(self: &Arc<Self>) -> WorkGuard {
		self.update(|state| state.work += 1);
		WorkGuard {
			tracker: self.clone(),
			active: true,
		}
	}

	/// Spawns a task that counts as work until it finishes, crashes, or is aborted.
	pub(crate) fn spawn<F>(self: &Arc<Self>, future: F) -> JoinHandle<F::Output>
	where
		F: Future + Send + 'static,
		F::Output: Send + 'static,
	{
		let id = self.next_task.fetch_add(1, Ordering::Relaxed);
		let guard = TaskGuard {
			tracker: self.clone(),
			id,
		};
		self.update(|state| state.work += 1);

		// Hold the abort table while spawning and inserting, so a task that finishes immediately
		// cannot remove its entry before it is inserted.
		let mut aborts = self.aborts.lock().unwrap();
		let handle = self.handle.spawn(async move {
			let _guard = guard;
			future.await
		});
		aborts.insert(id, handle.abort_handle());
		handle
	}

	/// Aborts every tracked task, used only after the graceful shutdown deadline expires.
	pub(crate) fn abort_all(&self) {
		let handles: Vec<_> = {
			let mut aborts = self.aborts.lock().unwrap();
			aborts.drain().map(|(_, handle)| handle).collect()
		};
		for handle in handles {
			handle.abort();
		}
	}

	/// Waits until at least one connection has been served and no work remains.
	pub(crate) async fn wait_done(&self) {
		let mut watch = self.watch.subscribe();
		loop {
			let state = *watch.borrow_and_update();
			if state.served && state.work == 0 {
				return;
			}
			if watch.changed().await.is_err() {
				return;
			}
		}
	}

	/// Waits until no connections or tracked tasks remain, served or not.
	pub(crate) async fn wait_empty(&self) {
		let mut watch = self.watch.subscribe();
		loop {
			if watch.borrow_and_update().work == 0 {
				return;
			}
			if watch.changed().await.is_err() {
				return;
			}
		}
	}

	/// Resolves after `grace` only if no connection has completed its handshake.
	///
	/// Once a connection has been served this future stays pending forever, so it can be used as
	/// an unguarded `select!` branch without the branch becoming ready later.
	pub(crate) async fn wait_never_served(&self, grace: Duration) {
		let mut watch = self.watch.subscribe();
		if watch.borrow_and_update().served || self.has_served() {
			std::future::pending::<()>().await;
		}
		let sleep = tokio::time::sleep(grace);
		tokio::pin!(sleep);
		loop {
			tokio::select! {
				biased;
				_ = &mut sleep => {
					if self.has_served() {
						std::future::pending::<()>().await;
					}
					return;
				}
				changed = watch.changed() => {
					if changed.is_err() {
						std::future::pending::<()>().await;
					}
					if watch.borrow_and_update().served {
						std::future::pending::<()>().await;
					}
				}
			}
		}
	}
}

pub(crate) struct WorkGuard {
	tracker: Arc<Tracker>,
	active: bool,
}

impl Drop for WorkGuard {
	fn drop(&mut self) {
		if self.active {
			self.active = false;
			self.tracker.update(|state| state.work = state.work.saturating_sub(1));
		}
	}
}

struct TaskGuard {
	tracker: Arc<Tracker>,
	id: u64,
}

impl Drop for TaskGuard {
	fn drop(&mut self) {
		self.tracker.aborts.lock().unwrap().remove(&self.id);
		self.tracker.update(|state| state.work = state.work.saturating_sub(1));
	}
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use super::Tracker;

	#[tokio::test]
	async fn spawning_from_a_plain_thread_uses_the_stored_handle() {
		let tracker = Tracker::new();
		let thread_tracker = tracker.clone();
		let handle = std::thread::spawn(move || {
			thread_tracker.spawn(async {
				tokio::task::yield_now().await;
				7u32
			})
		})
		.join()
		.expect("thread");
		assert_eq!(handle.await.expect("tracked task"), 7);
		assert!(!tracker.has_served());
	}

	#[tokio::test(start_paused = true)]
	async fn the_grace_resolves_after_the_deadline_when_never_served() {
		let tracker = Tracker::new();
		let started = tokio::time::Instant::now();
		tracker.wait_never_served(Duration::from_secs(5)).await;
		assert_eq!(started.elapsed(), Duration::from_secs(5));
	}

	#[tokio::test(start_paused = true)]
	async fn the_grace_stays_pending_after_a_connection_is_served() {
		let tracker = Tracker::new();
		let served = tracker.clone();
		tokio::spawn(async move {
			tokio::time::sleep(Duration::from_secs(2)).await;
			served.mark_served();
		});
		let result = tokio::time::timeout(
			Duration::from_secs(10),
			tracker.wait_never_served(Duration::from_secs(5)),
		)
		.await;
		assert!(result.is_err(), "the grace must not resolve after a connection is served");
	}
}
