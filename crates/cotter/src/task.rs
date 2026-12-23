//! Work tracking for the daemon's lifetime rule.

use std::{
	collections::HashMap,
	future::Future,
	sync::{Arc, Mutex},
	time::Duration,
};

use tokio::{
	runtime::Handle,
	sync::watch,
	task::{AbortHandle, JoinHandle},
};

use crate::{
	app::{InitialTask, SpawnError},
	control::{ShutdownPhase, ShutdownState},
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
	shutdown: Arc<ShutdownState>,
	state: Mutex<TrackedWork>,
	watch: watch::Sender<LifecycleState>,
	handle: Handle,
}

struct TrackedWork {
	lifecycle: LifecycleState,
	aborts: HashMap<u64, AbortHandle>,
	next_task: u64,
}

impl TrackedWork {
	fn next_id(&mut self) -> u64 {
		let id = self.next_task;
		self.next_task = id.wrapping_add(1);
		id
	}
}

impl Tracker {
	pub(crate) fn new(shutdown: Arc<ShutdownState>) -> Arc<Self> {
		let lifecycle = LifecycleState {
			work: 0,
			served: false,
		};
		let (watch, _) = watch::channel(lifecycle);
		Arc::new(Self {
			shutdown,
			state: Mutex::new(TrackedWork {
				lifecycle,
				aborts: HashMap::new(),
				next_task: 0,
			}),
			watch,
			handle: Handle::current(),
		})
	}

	pub(crate) fn has_served(&self) -> bool {
		self.state.lock().unwrap().lifecycle.served
	}

	fn update(&self, change: impl FnOnce(&mut LifecycleState)) {
		let mut state = self.state.lock().unwrap();
		change(&mut state.lifecycle);
		self.watch.send_replace(state.lifecycle);
	}

	pub(crate) fn mark_served(&self) {
		self.update(|state| state.served = true);
	}

	/// Counts pending work until the returned guard is dropped.
	///
	/// Keeps the daemon alive while a socket is being classified. An application connection
	/// promotes this guard before replying to its handshake.
	pub(crate) fn begin_work(self: &Arc<Self>) -> WorkGuard {
		self.update(|state| state.work += 1);
		WorkGuard {
			tracker: self.clone(),
			active: true,
		}
	}

	/// Schedules work already registered during application initialization.
	pub(crate) fn spawn_initial(self: &Arc<Self>, future: InitialTask) {
		self.spawn_locked(&mut self.state.lock().unwrap(), future);
	}

	/// Admits tracked work only while the daemon is running.
	pub(crate) fn spawn<F>(self: &Arc<Self>, future: F) -> Result<JoinHandle<F::Output>, SpawnError>
	where
		F: Future + Send + 'static,
		F::Output: Send + 'static,
	{
		let mut state = self.state.lock().unwrap();
		if !self.is_admitting() {
			return Err(SpawnError);
		}
		Ok(self.spawn_locked(&mut state, future))
	}

	fn is_admitting(&self) -> bool {
		self.shutdown.phase() == ShutdownPhase::Running && !self.shutdown.is_cancelled()
	}

	fn spawn_locked<F>(self: &Arc<Self>, state: &mut TrackedWork, future: F) -> JoinHandle<F::Output>
	where
		F: Future + Send + 'static,
		F::Output: Send + 'static,
	{
		let id = state.next_id();
		state.lifecycle.work += 1;
		let guard = TaskGuard {
			tracker: self.clone(),
			id,
		};

		// The drain and abort pass take this same lock before reading the work state.
		let handle = self.handle.spawn(async move {
			let _guard = guard;
			future.await
		});
		state.aborts.insert(id, handle.abort_handle());
		self.watch.send_replace(state.lifecycle);
		handle
	}

	/// Aborts every tracked task, used only after the graceful shutdown deadline expires.
	pub(crate) fn abort_all(&self) {
		let handles: Vec<_> = {
			let mut state = self.state.lock().unwrap();
			state.aborts.drain().map(|(_, handle)| handle).collect()
		};
		for handle in handles {
			handle.abort();
		}
	}

	fn close_admission_if(&self, idle: impl FnOnce(LifecycleState) -> bool) -> bool {
		let state = self.state.lock().unwrap();
		if !idle(state.lifecycle) {
			return false;
		}
		// Commit to retirement under the task admission lock. The accept loop publishes
		// cancellation once it has left this lock.
		self.shutdown.close_admission();
		true
	}

	/// Closes admission once a connection has been served and no work remains.
	pub(crate) async fn retire_when_idle(&self) {
		let mut watch = self.watch.subscribe();
		loop {
			if self.close_admission_if(|state| state.served && state.work == 0) {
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
			// A task may have passed the shutdown check before cancellation and still
			// be registering. Read the count under the admission lock.
			if self.state.lock().unwrap().lifecycle.work == 0 {
				return;
			}
			if watch.changed().await.is_err() {
				return;
			}
		}
	}

	/// Closes admission after `grace` if no connection has completed its handshake.
	///
	/// Once a connection has been served this future stays pending forever, so it can be used as
	/// an unguarded `select!` branch without the branch becoming ready later.
	pub(crate) async fn retire_if_unserved(&self, grace: Duration) {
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
					if self.close_admission_if(|state| !state.served) {
						return;
					}
					std::future::pending::<()>().await;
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

impl WorkGuard {
	/// Admits this connection under the same lock that protects the shutdown drain.
	pub(crate) fn admit(mut self, abort: AbortHandle) -> Option<TaskGuard> {
		let mut state = self.tracker.state.lock().unwrap();
		if !self.tracker.is_admitting() {
			return None;
		}
		let id = state.next_id();
		state.aborts.insert(id, abort);
		self.active = false;
		Some(TaskGuard {
			tracker: self.tracker.clone(),
			id,
		})
	}
}

impl Drop for WorkGuard {
	fn drop(&mut self) {
		if self.active {
			self.active = false;
			self.tracker.update(|state| state.work = state.work.saturating_sub(1));
		}
	}
}

pub(crate) struct TaskGuard {
	tracker: Arc<Tracker>,
	id: u64,
}

impl Drop for TaskGuard {
	fn drop(&mut self) {
		let mut state = self.tracker.state.lock().unwrap();
		state.aborts.remove(&self.id);
		state.lifecycle.work = state.lifecycle.work.saturating_sub(1);
		self.tracker.watch.send_replace(state.lifecycle);
	}
}

#[cfg(test)]
mod tests {
	use std::{sync::Arc, time::Duration};

	use super::Tracker;
	use crate::control::ShutdownState;

	#[tokio::test]
	async fn spawning_from_a_plain_thread_uses_the_stored_handle() {
		let tracker = Tracker::new(Arc::new(ShutdownState::new()));
		let thread_tracker = tracker.clone();
		let handle = std::thread::spawn(move || {
			thread_tracker.spawn(async {
				tokio::task::yield_now().await;
				7u32
			})
		})
		.join()
		.expect("thread")
		.expect("accepted task");
		assert_eq!(handle.await.expect("tracked task"), 7);
		assert!(!tracker.has_served());
	}

	#[tokio::test]
	async fn shutdown_closes_registration_and_waits_for_accepted_work() {
		let shutdown = Arc::new(ShutdownState::new());
		let tracker = Tracker::new(shutdown.clone());
		let (finish, finished) = tokio::sync::oneshot::channel();
		let task = tracker.spawn(finished).expect("accept work before shutdown");
		shutdown.request_shutdown();
		assert!(tracker.spawn(std::future::ready(())).is_err());

		let drained = tracker.wait_empty();
		tokio::pin!(drained);
		assert!(futures_util::poll!(drained.as_mut()).is_pending());
		finish.send(()).expect("finish accepted work");
		task.await.expect("join accepted work").expect("work finished");
		drained.await;
		assert!(tracker.spawn(std::future::ready(())).is_err());
	}

	#[tokio::test(start_paused = true)]
	async fn the_grace_resolves_after_the_deadline_when_never_served() {
		let shutdown = Arc::new(ShutdownState::new());
		let tracker = Tracker::new(shutdown.clone());
		let started = tokio::time::Instant::now();
		tracker.retire_if_unserved(Duration::from_secs(5)).await;
		assert_eq!(started.elapsed(), Duration::from_secs(5));
		assert!(tracker.spawn(std::future::ready(())).is_err());
		assert!(!shutdown.is_cancelled());
	}

	#[tokio::test(start_paused = true)]
	async fn the_grace_stays_pending_after_a_connection_is_served() {
		let tracker = Tracker::new(Arc::new(ShutdownState::new()));
		let served = tracker.clone();
		tokio::spawn(async move {
			tokio::time::sleep(Duration::from_secs(2)).await;
			served.mark_served();
		});
		let result = tokio::time::timeout(
			Duration::from_secs(10),
			tracker.retire_if_unserved(Duration::from_secs(5)),
		)
		.await;
		assert!(result.is_err(), "the grace must not resolve after a connection is served");
	}

	#[tokio::test]
	async fn idle_retirement_observes_work_and_closes_admission_atomically() {
		let shutdown = Arc::new(ShutdownState::new());
		let tracker = Tracker::new(shutdown.clone());
		tracker.mark_served();
		let (finish, finished) = tokio::sync::oneshot::channel();
		let task = tracker.spawn(finished).expect("admit work before idle retirement");

		let retire = tracker.retire_when_idle();
		tokio::pin!(retire);
		assert!(futures_util::poll!(retire.as_mut()).is_pending());
		finish.send(()).expect("finish accepted work");
		task.await.expect("join accepted work").expect("work finished");
		retire.await;

		assert!(tracker.spawn(std::future::ready(())).is_err());
		assert!(!shutdown.is_cancelled(), "publish cancellation after releasing the tracker lock");
		shutdown.request_shutdown();
		assert!(shutdown.is_cancelled());
	}
}
