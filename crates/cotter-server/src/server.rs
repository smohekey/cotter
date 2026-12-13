use std::{cell::RefCell, pin::pin, rc::Rc, time::Duration};

use capnp_rpc::{RpcSystem, rpc_twoparty_capnp, twoparty};
use cotter_proto::cotter_capnp::{DetachReason, backplane};
use cotter_transport::Listener;
use futures_io::{AsyncRead, AsyncWrite};
use futures_util::io::AsyncReadExt;
use tokio::sync::oneshot;

use crate::{connection::Connection, notice::notify, registry::Registry, sessions::Sessions};

/// How long the accept loop waits after a failed accept before trying again, and the ceiling that
/// backoff grows to.
const ACCEPT_RETRY_INITIAL: Duration = Duration::from_millis(10);
const ACCEPT_RETRY_LIMIT: Duration = Duration::from_secs(1);

/// How often an auto-started server checks whether it still has sessions, and how long it stays
/// empty before stopping. The grace period is what keeps a daemon alive between a client starting
/// it and that client creating its first session.
const EMPTY_CHECK_INTERVAL: Duration = Duration::from_millis(250);
const EMPTY_GRACE: Duration = Duration::from_secs(1);

/// A `cotter` server.
///
/// The server owns the reactor, the session registry, and the accept loop. An application supplies
/// one function: given a [`crate::Sessions`] handle it builds the capability its clients will talk
/// to. The listener comes from `cotter-transport-local`, so the same code runs over a Unix socket
/// or a Windows named pipe.
pub struct Server {
	build_app: Box<dyn FnOnce(Sessions) -> capnp::capability::Client + Send>,
	idle: Option<Duration>,
	exit_when_empty: bool,
}

impl Server {
	/// Builds a server whose application capability is created from the [`crate::Sessions`] handle.
	///
	/// The handle is where an application implements takeover, or refuses it: cotter never
	/// displaces an incumbent attachment on its own.
	pub fn new(
		build_app: impl FnOnce(Sessions) -> capnp::capability::Client + Send + 'static,
	) -> Self {
		Self {
			build_app: Box::new(build_app),
			idle: None,
			exit_when_empty: false,
		}
	}

	/// Forgets detached sessions after `idle`. Off by default.
	///
	/// A sweep never touches an attached session, so it cannot surprise a live client, and it
	/// cannot deliver a lifecycle notice either: a detached session has no sinks left to tell.
	pub fn idle_timeout(mut self, idle: Duration) -> Self {
		self.idle = Some(idle);
		self
	}

	/// Stops the server once it has had no sessions for a second.
	///
	/// This is what an auto-started daemon wants: a client that starts it for one command does not
	/// leave a process behind, and the grace period covers the moment between the daemon becoming
	/// ready and its starter creating the first session. Off by default, because a server whose
	/// sessions are the point should not disappear on its own.
	///
	/// Pair it with [`Server::idle_timeout`]: the server is empty when the registry is, and only a
	/// sweep removes a session, so without one a detached session keeps the daemon alive forever.
	pub fn exit_when_empty(mut self) -> Self {
		self.exit_when_empty = true;
		self
	}

	/// Accepts connections until the process ends.
	///
	/// Blocks while the server thread starts, the application's capability is built, and the
	/// listener's [`prepare`](cotter_transport::Listener::prepare) makes the endpoint connectable;
	/// nothing is accepted before then.
	pub fn serve<L>(self, listener: L) -> std::io::Result<()>
	where
		L: Listener + Send + 'static,
	{
		self.start(listener)?.join()
	}

	/// Accepts connections until the caller asks it to stop.
	///
	/// Blocks until the endpoint is connectable — the listener's
	/// [`prepare`](cotter_transport::Listener::prepare) has run inside the server's runtime — so a
	/// client dialling the moment this returns finds something to connect to. That matters on
	/// Windows, where no pipe instance exists until one is created.
	///
	/// The returned handle is how a caller with its own trigger — a CLI watching a channel, a test,
	/// an application that already owns `SIGINT` — shuts the server down gracefully.
	pub fn start<L>(self, listener: L) -> std::io::Result<RunningServer>
	where
		L: Listener + Send + 'static,
	{
		let (stop, stop_rx) = oneshot::channel();
		// Tells a caller waiting on something else — the signal handler, typically — that the
		// reactor finished, so a server that stops on its own does not leave that caller waiting.
		let (done, done_rx) = oneshot::channel();
		let (ready, ready_rx) = std::sync::mpsc::sync_channel::<std::io::Result<()>>(1);
		let builder = std::thread::Builder::new().name("cotter-server".to_owned());

		let thread = builder.spawn(move || self.run(listener, stop_rx, ready, done))?;

		match ready_rx.recv() {
			Ok(Ok(())) => Ok(RunningServer {
				stop: Some(stop),
				done: done_rx,
				thread,
			}),
			Ok(Err(error)) => Err(error),
			// The thread died before reporting: a panic has already printed its own message.
			Err(_) => {
				Err(std::io::Error::other("the server thread exited before the endpoint was ready"))
			}
		}
	}

	/// Accepts connections until the process is asked to terminate, then shuts down gracefully.
	///
	/// Installs `SIGTERM` and `Ctrl-C` handling, so an application that manages its own signals
	/// should use [`Server::start`] instead. Returns when a signal arrives *or* when the server
	/// stops for its own reason — [`Server::exit_when_empty`], for instance — so an auto-started
	/// daemon does not wait for a signal it will never receive.
	pub fn serve_with_signals<L>(self, listener: L) -> std::io::Result<()>
	where
		L: Listener + Send + 'static,
	{
		let (stop, mut done, thread) = self.start(listener)?.into_parts();

		let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build();
		let outcome = match runtime {
			Ok(runtime) => runtime.block_on(async {
				#[cfg(unix)]
				{
					let mut terminate =
						tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
					tokio::select! {
						result = tokio::signal::ctrl_c() => result?,
						_ = terminate.recv() => {}
						_ = &mut done => {}
					}
				}
				#[cfg(not(unix))]
				{
					tokio::select! {
						result = tokio::signal::ctrl_c() => result?,
						_ = &mut done => {}
					}
				}
				Ok::<(), std::io::Error>(())
			}),
			Err(error) => Err(error),
		};

		// Sent even when building the runtime failed: the server must not be left running.
		if let Some(stop) = stop {
			let _ = stop.send(());
		}
		let stopped = match thread.join() {
			Ok(result) => result,
			Err(_) => Err(std::io::Error::other("the server thread panicked")),
		};
		outcome.and(stopped)
	}

	fn run<L>(
		self,
		mut listener: L,
		stop: oneshot::Receiver<()>,
		ready: std::sync::mpsc::SyncSender<std::io::Result<()>>,
		done: oneshot::Sender<()>,
	) -> std::io::Result<()>
	where
		L: Listener,
	{
		let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
		let local = tokio::task::LocalSet::new();

		let outcome = local.block_on(&runtime, async move {
			let registry = Rc::new(RefCell::new(Registry::default()));
			let sessions = Sessions::new(Rc::clone(&registry));
			let app = (self.build_app)(sessions);

			if let Some(idle) = self.idle {
				spawn_sweeper(Rc::clone(&registry), idle);
			}

			// The endpoint must be connectable before `start` returns. The error is handed over
			// whole rather than rebuilt, so its kind, message, OS code and source survive; `start`
			// is its only observer, because a failure there means no `RunningServer` exists for
			// `serve`/`join` to read this thread's return value.
			if let Err(error) = listener.prepare() {
				let _ = ready.send(Err(error));
				return Ok(());
			}
			let _ = ready.send(Ok(()));

			// Fires when the server has been empty long enough to stop; never fires unless asked.
			let empty = Rc::new(tokio::sync::Notify::new());
			if self.exit_when_empty {
				let registry = Rc::clone(&registry);
				let empty = Rc::clone(&empty);
				tokio::task::spawn_local(async move {
					let mut empty_since: Option<std::time::Instant> = None;
					loop {
						tokio::time::sleep(EMPTY_CHECK_INTERVAL).await;
						if registry.borrow().is_empty() {
							let since = *empty_since.get_or_insert_with(std::time::Instant::now);
							if since.elapsed() >= EMPTY_GRACE {
								empty.notify_one();
								return;
							}
						} else {
							empty_since = None;
						}
					}
				});
			}

			let mut stop = pin!(stop);
			let mut backoff = ACCEPT_RETRY_INITIAL;
			loop {
				tokio::select! {
					biased;
					_ = &mut stop => break,
					_ = empty.notified() => break,
					accepted = listener.accept() => match accepted {
						Ok(stream) => {
							backoff = ACCEPT_RETRY_INITIAL;
							let app = app.clone();
							let registry = Rc::clone(&registry);
							tokio::task::spawn_local(async move {
								serve_connection(stream, registry, app).await;
							});
						}
						Err(_) => {
							// A failed accept is not a reason to end every session: it is fd
							// pressure on Unix, or a Windows client that vanished between creating
							// the pipe handle and connecting. Back off (capped) and try again,
							// staying responsive to shutdown while waiting.
							let wait = backoff;
							backoff = (backoff * 2).min(ACCEPT_RETRY_LIMIT);
							tokio::select! {
								biased;
								_ = &mut stop => break,
								_ = tokio::time::sleep(wait) => {}
							}
						}
					}
				}
			}

			// Graceful stop: tell whoever is attached, then end every attachment. Sinks are taken
			// before the release, because releasing ends the attachment that owns them. The
			// notifications run concurrently and each is bounded, so one wedged client costs one
			// deadline rather than one per client.
			let sinks: Vec<_> = registry.borrow().take_all_sinks().into_iter().flatten().collect();
			let mut pending = Vec::with_capacity(sinks.len());
			for sink in sinks {
				pending.push(tokio::task::spawn_local(notify(sink, DetachReason::ServerShutdown)));
			}
			for handle in pending {
				let _ = handle.await;
			}
			registry.borrow().release_all();
			Ok(())
		});

		// A caller waiting on signals or on a stop channel needs to know the reactor is gone; a
		// daemon that stopped itself would otherwise leave it waiting forever.
		let _ = done.send(());
		outcome
	}
}

/// A running server, and the handle that asks it to stop.
pub struct RunningServer {
	stop: Option<oneshot::Sender<()>>,
	/// Completes when the reactor has finished, however it was asked to.
	done: oneshot::Receiver<()>,
	thread: std::thread::JoinHandle<std::io::Result<()>>,
}

impl RunningServer {
	/// Asks the server to stop accepting, tells attached clients it is going away, and waits for
	/// the reactor to finish.
	///
	/// Dropping this handle also stops the server: the stop channel sees the sender disappear. It
	/// just does not wait for the thread to finish.
	pub fn shutdown(mut self) -> std::io::Result<()> {
		if let Some(stop) = self.stop.take() {
			let _ = stop.send(());
		}
		self.join()
	}

	/// Waits for the server to stop on its own.
	pub fn join(self) -> std::io::Result<()> {
		match self.thread.join() {
			Ok(result) => result,
			Err(_) => Err(std::io::Error::other("the server thread panicked")),
		}
	}

	fn into_parts(
		self,
	) -> (
		Option<oneshot::Sender<()>>,
		oneshot::Receiver<()>,
		std::thread::JoinHandle<std::io::Result<()>>,
	) {
		(self.stop, self.done, self.thread)
	}
}

/// Forgets detached sessions on a timer, at a quarter of the idle timeout so the deadline is
/// honoured without a tight loop.
fn spawn_sweeper(registry: Rc<RefCell<Registry>>, idle: Duration) {
	let tick = (idle / 4).max(Duration::from_millis(10)).min(Duration::from_secs(5));

	tokio::task::spawn_local(async move {
		loop {
			tokio::time::sleep(tick).await;
			registry.borrow_mut().sweep(std::time::Instant::now(), idle);
		}
	});
}

async fn serve_connection<C>(
	stream: C,
	registry: Rc<RefCell<Registry>>,
	app: capnp::capability::Client,
) where
	C: AsyncRead + AsyncWrite + Unpin + 'static,
{
	let connection = Rc::new(Connection::new(Rc::clone(&registry), app));
	let (reader, writer) = stream.split();
	let network =
		twoparty::VatNetwork::new(reader, writer, rpc_twoparty_capnp::Side::Server, Default::default());

	let bootstrap: backplane::Client = capnp_rpc::new_client_from_rc(Rc::clone(&connection));
	let rpc_system = RpcSystem::new(Box::new(network), Some(bootstrap.client));

	// A connection ending is cotter's signal that the client is gone, so its attachments are
	// released here rather than by anything the client says.
	let _ = rpc_system.await;
	connection.release_attachments();
}
