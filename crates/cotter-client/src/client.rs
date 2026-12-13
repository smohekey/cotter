use std::{future::Future, pin::Pin, thread::JoinHandle};

use capnp_rpc::{RpcSystem, rpc_twoparty_capnp, twoparty};
use cotter_proto::cotter_capnp::backplane;
use cotter_transport::Address;
use futures_util::io::AsyncReadExt;

/// A job runs on the client's own thread, where capabilities may live.
type LocalFuture = Pin<Box<dyn Future<Output = ()>>>;
type Job = Box<dyn FnOnce(backplane::Client) -> LocalFuture + Send>;

/// A connected client.
///
/// The connection is owned by a thread this type starts, because `capnp-rpc`'s `RpcSystem` is
/// `!Send` and a capability cannot cross a thread boundary. Callers therefore never hold one:
/// they hand [`Client::call`] a closure, it runs on the client's thread with the bootstrap
/// capability in hand, and only its `Send` result comes back.
pub struct Client {
	jobs: tokio::sync::mpsc::UnboundedSender<Job>,
	/// The thread jobs run on. Used to refuse calls made from inside a job, which would wait on
	/// that same thread and never return.
	thread_id: std::thread::ThreadId,
	_thread: JoinHandle<()>,
}

/// Why a client could not connect or could not run a job.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
	/// The address could not be dialled.
	#[error("could not connect: {0}")]
	Io(#[from] std::io::Error),
	/// The client's thread has stopped, so nothing can run.
	#[error("the client thread has stopped")]
	Stopped,
	/// A call was made from inside a callback, which would wait on the thread running it.
	#[error("call() cannot be used from inside a call() callback")]
	Reentrant,
	/// A daemon the client started exited before accepting a connection.
	#[error("the daemon exited with {status} before accepting a connection; its output is in {}", log.display())]
	DaemonExited {
		status: std::process::ExitStatus,
		log: std::path::PathBuf,
	},
	/// A daemon the client started never accepted a connection.
	#[error("no daemon accepted a connection within {0:?}; it may still be starting")]
	StartTimeout(std::time::Duration),
}

impl Client {
	/// Connects to a server, blocking until the connection is established.
	///
	/// The address is dialled with whatever transport this target has: a Unix socket or a named
	/// pipe, chosen by `cotter-transport-local`.
	///
	/// Blocking is deliberate: the caller is typically a CLI invocation or a TUI's own thread, and
	/// there is no reactor here to be blocked.
	pub fn connect(address: &Address) -> Result<Self, ClientError> {
		let (jobs, mut receiver) = tokio::sync::mpsc::unbounded_channel::<Job>();
		let (ready, ready_rx) = std::sync::mpsc::channel::<std::io::Result<()>>();
		let address = address.clone();

		let thread = std::thread::spawn(move || {
			let runtime = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
				Ok(runtime) => runtime,
				Err(error) => {
					let _ = ready.send(Err(error));
					return;
				}
			};

			let local = tokio::task::LocalSet::new();
			local.block_on(&runtime, async move {
				let stream = match cotter_transport_local::connect(&address).await {
					Ok(stream) => {
						let _ = ready.send(Ok(()));
						stream
					}
					Err(error) => {
						let _ = ready.send(Err(error));
						return;
					}
				};

				let (reader, writer) = stream.split();
				let network = twoparty::VatNetwork::new(
					reader,
					writer,
					rpc_twoparty_capnp::Side::Client,
					Default::default(),
				);

				let mut rpc_system = RpcSystem::new(Box::new(network), None);
				let backplane: backplane::Client = rpc_system.bootstrap(rpc_twoparty_capnp::Side::Server);
				tokio::task::spawn_local(rpc_system);

				// Jobs run as local tasks so a slow call cannot block the ones behind it.
				while let Some(job) = receiver.recv().await {
					tokio::task::spawn_local(job(backplane.clone()));
				}
			});
		});

		let thread_id = thread.thread().id();

		match ready_rx.recv() {
			Ok(Ok(())) => Ok(Self {
				jobs,
				thread_id,
				_thread: thread,
			}),
			Ok(Err(error)) => Err(ClientError::Io(error)),
			Err(_) => Err(ClientError::Stopped),
		}
	}

	/// Runs `job` on the client's thread and blocks until it finishes.
	///
	/// `job` receives the bootstrap capability and may keep it, clone it, or hand out capabilities
	/// it obtains — all of which stay on this thread. Its result crosses back, so it must be `Send`.
	///
	/// Calling this from inside a `job` returns [`ClientError::Reentrant`] instead of blocking:
	/// the job would be queued behind the callback that is waiting for it.
	pub fn call<T, F, Fut>(&self, job: F) -> Result<T, ClientError>
	where
		T: Send + 'static,
		F: FnOnce(backplane::Client) -> Fut + Send + 'static,
		Fut: Future<Output = T> + 'static,
	{
		if std::thread::current().id() == self.thread_id {
			return Err(ClientError::Reentrant);
		}

		let (result, receiver) = std::sync::mpsc::sync_channel(1);

		let queued: Job = Box::new(move |backplane| {
			Box::pin(async move {
				let value = job(backplane).await;
				let _ = result.send(value);
			})
		});

		self.jobs.send(queued).map_err(|_| ClientError::Stopped)?;
		receiver.recv().map_err(|_| ClientError::Stopped)
	}
}
