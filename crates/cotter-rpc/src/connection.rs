//! Wire connections: prelude, handshake, root export, and request/response.

use std::{
	collections::HashMap,
	fmt,
	ops::Deref,
	panic::AssertUnwindSafe,
	sync::{
		Arc, Mutex,
		atomic::{AtomicBool, AtomicU64, Ordering},
	},
};

use futures_util::FutureExt;

use tokio::{
	io::{AsyncRead, AsyncWrite, ReadHalf, WriteHalf, split},
	sync::{Semaphore, mpsc, oneshot, watch},
	task::{JoinHandle, JoinSet},
};

use crate::{
	BoxFuture, Caller, Fault, Object, Proxy,
	wire::{self, Call, Envelope, Frame, Hello, Outcome, Reject, Return, Welcome, WireError},
};

type Pending = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Vec<u8>, Fault>>>>>;

const MAX_IN_FLIGHT: usize = 64;

/// The client half of one connection.
///
/// The connection owns the reader and writer tasks. Dropping it fails outstanding calls with
/// `Disconnected` and closes the transport.
pub struct ClientConnection {
	proxy: Proxy,
	pending: Pending,
	closed: Arc<AtomicBool>,
	tasks: Vec<JoinHandle<()>>,
}

impl ClientConnection {
	/// Connects, negotiates the prelude and handshake, and returns a client for the root object.
	pub async fn connect<IO>(io: IO, application: u64) -> Result<Self, Fault>
	where
		IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
	{
		let (mut reader, mut writer) = split(io);
		let root = handshake(&mut reader, &mut writer, application).await?;

		let (writer_tx, writer_rx) = mpsc::channel(64);
		let pending: Pending = Arc::new(Mutex::new(HashMap::new()));
		let closed = Arc::new(AtomicBool::new(false));
		let writer_task = tokio::spawn(writer_loop(writer, writer_rx, pending.clone(), closed.clone()));
		let reader_task = tokio::spawn(reader_loop(reader, pending.clone(), closed.clone()));
		let caller = Arc::new(ConnectionCaller {
			writer: writer_tx,
			pending: pending.clone(),
			closed: closed.clone(),
			next_request: AtomicU64::new(0),
		});
		Ok(Self {
			proxy: Proxy::new(caller, root),
			pending,
			closed,
			tasks: vec![reader_task, writer_task],
		})
	}

	/// The root proxy.
	pub fn proxy(&self) -> &Proxy {
		&self.proxy
	}
}

impl fmt::Debug for ClientConnection {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.debug_struct("ClientConnection").field("proxy", &self.proxy).finish_non_exhaustive()
	}
}

impl Deref for ClientConnection {
	type Target = Proxy;

	fn deref(&self) -> &Self::Target {
		&self.proxy
	}
}

impl Drop for ClientConnection {
	fn drop(&mut self) {
		self.closed.store(true, Ordering::SeqCst);
		fail_pending(&self.pending, Fault::disconnected("the connection closed"));
		for task in &self.tasks {
			task.abort();
		}
	}
}

/// Serves one connection until the peer closes.
///
/// A reader or writer failure aborts in-flight dispatch tasks. A handler may be cancelled after
/// side effects; `#[detached]` cancellation semantics arrive with phase 3c.
pub async fn serve<IO>(io: IO, object: Arc<Object>, application: u64) -> Result<(), Fault>
where
	IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
	let (mut reader, mut writer) = split(io);
	accept_handshake(&mut reader, &mut writer, application, object.handle()).await?;
	let (response_tx, response_rx) = mpsc::channel(MAX_IN_FLIGHT);
	let (fault_tx, mut fault_rx) = watch::channel::<Option<Fault>>(None);
	let writer_task = tokio::spawn(server_writer_loop(writer, response_rx, fault_tx));
	let semaphore = Arc::new(Semaphore::new(MAX_IN_FLIGHT));
	let mut tasks: JoinSet<()> = JoinSet::new();

	let result = loop {
		let envelope = tokio::select! {
			biased;
			_ = fault_rx.changed() => break Err(watched_fault(&fault_rx)),
			frame = wire::read_frame(&mut reader) => match frame {
				Ok(Some(envelope)) => envelope,
				Ok(None) => break Ok(()),
				Err(error) => break Err(error.into_fault()),
			},
		};
		let Frame::Call(call) = envelope.frame else {
			// Release, Cancel, and client-to-server control frames are defined but not handled
			// in this slice.
			continue;
		};
		let permit = tokio::select! {
			biased;
			_ = fault_rx.changed() => break Err(watched_fault(&fault_rx)),
			permit = semaphore.clone().acquire_owned() => match permit {
				Ok(permit) => permit,
				Err(_) => break Ok(()),
			},
		};
		if let Some(fault) = fault_rx.borrow().clone() {
			break Err(fault);
		}
		let object = object.clone();
		let response_tx = response_tx.clone();
		tasks.spawn(async move {
			let _permit = permit;
			let outcome = if call.target != object.handle() {
				Outcome::Err(Fault::internal(format!("unknown target handle {}", call.target)))
			} else {
				match AssertUnwindSafe(object.dispatch(call.interface, call.method, &call.params))
					.catch_unwind()
					.await
				{
					Ok(Ok(bytes)) => Outcome::Ok(bytes),
					Ok(Err(fault)) => Outcome::Err(fault),
					Err(_) => Outcome::Err(Fault::internal("handler panicked")),
				}
			};
			let response = Envelope {
				frame: Frame::Return(Return {
					request: call.request,
					outcome,
				}),
			};
			let _ = response_tx.send(response).await;
		});
	};

	// A clean EOF drains in-flight handlers without a deadline so a client that half-closed its
	// write side can still receive responses. A handler that awaits forever is bounded by the
	// daemon's connection/shutdown policy in phase 4, not by an arbitrary per-connection timer.
	if result.is_err() {
		tasks.abort_all();
	}
	while tasks.join_next().await.is_some() {}
	drop(response_tx);
	let _ = writer_task.await;

	if let Some(fault) = fault_rx.borrow().clone() {
		return Err(fault);
	}
	result
}

fn watched_fault(receiver: &watch::Receiver<Option<Fault>>) -> Fault {
	receiver.borrow().clone().unwrap_or_else(|| Fault::disconnected("the connection closed"))
}

async fn server_writer_loop<W: AsyncWrite + Unpin>(
	mut writer: W,
	mut responses: mpsc::Receiver<Envelope>,
	faults: watch::Sender<Option<Fault>>,
) {
	while let Some(response) = responses.recv().await {
		if let Err(error) = wire::write_frame(&mut writer, &response).await {
			let _ = faults.send(Some(error.into_fault()));
			break;
		}
	}
}
/// Client-side handshake. Returns the root handle.
async fn handshake<IO>(
	reader: &mut ReadHalf<IO>,
	writer: &mut WriteHalf<IO>,
	application: u64,
) -> Result<u64, Fault>
where
	IO: AsyncRead + AsyncWrite + Unpin,
{
	wire::write_prelude(writer).await.map_err(WireError::into_fault)?;
	wire::read_prelude(reader).await.map_err(WireError::into_fault)?;
	let hello = Envelope {
		frame: Frame::Hello(Hello {
			envelope_version: wire::ENVELOPE_VERSION,
			application,
		}),
	};
	wire::write_frame(writer, &hello).await.map_err(WireError::into_fault)?;
	let envelope = match wire::read_frame(reader).await.map_err(WireError::into_fault)? {
		Some(envelope) => envelope,
		None => return Err(Fault::disconnected("peer closed during handshake")),
	};
	match envelope.frame {
		Frame::Welcome(Welcome {
			application: peer,
			root,
		}) => {
			if peer != application {
				return Err(Fault::internal(format!(
					"handshake fingerprint mismatch: expected {application:#018x}, got {peer:#018x}"
				)));
			}
			Ok(root)
		}
		Frame::Reject(Reject {
			reason,
			..
		}) => Err(Fault::internal(format!("handshake rejected: {reason}"))),
		other => Err(Fault::internal(format!("expected Welcome, got {other:?}"))),
	}
}

/// Server-side handshake. Returns the client's expected application fingerprint.
async fn accept_handshake<IO>(
	reader: &mut ReadHalf<IO>,
	writer: &mut WriteHalf<IO>,
	application: u64,
	root: u64,
) -> Result<(), Fault>
where
	IO: AsyncRead + AsyncWrite + Unpin,
{
	wire::write_prelude(writer).await.map_err(WireError::into_fault)?;
	wire::read_prelude(reader).await.map_err(WireError::into_fault)?;
	let envelope = match wire::read_frame(reader).await.map_err(WireError::into_fault)? {
		Some(envelope) => envelope,
		None => return Err(Fault::disconnected("peer closed during handshake")),
	};
	let Hello {
		envelope_version,
		application: peer,
	} = match envelope.frame {
		Frame::Hello(hello) => hello,
		other => {
			let reject = Envelope {
				frame: Frame::Reject(Reject {
					reason: format!("expected Hello, got {other:?}"),
					running: false,
				}),
			};
			wire::write_frame(writer, &reject).await.map_err(WireError::into_fault)?;
			return Err(Fault::internal("expected Hello"));
		}
	};
	if envelope_version != wire::ENVELOPE_VERSION || peer != application {
		let reason = if envelope_version != wire::ENVELOPE_VERSION {
			format!(
				"unsupported envelope version {envelope_version}, expected {}",
				wire::ENVELOPE_VERSION
			)
		} else {
			format!("expected application {application:#018x}, got {peer:#018x}")
		};
		let reject = Envelope {
			frame: Frame::Reject(Reject {
				reason,
				running: false,
			}),
		};
		wire::write_frame(writer, &reject).await.map_err(WireError::into_fault)?;
		return Err(Fault::internal("handshake mismatch"));
	}
	let welcome = Envelope {
		frame: Frame::Welcome(Welcome {
			application,
			root,
		}),
	};
	wire::write_frame(writer, &welcome).await.map_err(WireError::into_fault)?;
	Ok(())
}

struct PendingGuard {
	request: u64,
	pending: Pending,
}

impl Drop for PendingGuard {
	fn drop(&mut self) {
		self.pending.lock().unwrap().remove(&self.request);
	}
}

struct ConnectionCaller {
	writer: mpsc::Sender<Envelope>,
	pending: Pending,
	closed: Arc<AtomicBool>,
	next_request: AtomicU64,
}

impl Caller for ConnectionCaller {
	fn call(
		&self,
		target: u64,
		interface: u64,
		method: u16,
		params: Vec<u8>,
	) -> BoxFuture<'_, Result<Vec<u8>, Fault>> {
		if self.closed.load(Ordering::SeqCst) {
			return Box::pin(async { Err(Fault::disconnected("the connection closed")) });
		}
		let request = self.next_request.fetch_add(1, Ordering::Relaxed);
		let envelope = Envelope {
			frame: Frame::Call(Call {
				request,
				target,
				interface,
				method,
				params,
			}),
		};
		let writer = self.writer.clone();
		let pending = self.pending.clone();
		let closed = self.closed.clone();
		Box::pin(async move {
			let (tx, rx) = oneshot::channel();
			pending.lock().unwrap().insert(request, tx);
			let _guard = PendingGuard {
				request,
				pending: pending.clone(),
			};
			if closed.load(Ordering::SeqCst) {
				return Err(Fault::disconnected("the connection closed"));
			}
			if writer.send(envelope).await.is_err() {
				return Err(Fault::disconnected("the connection closed"));
			}
			rx.await.map_err(|_| Fault::disconnected("the connection closed"))?
		})
	}
}

async fn writer_loop<W: AsyncWrite + Unpin>(
	mut writer: W,
	mut requests: mpsc::Receiver<Envelope>,
	pending: Pending,
	closed: Arc<AtomicBool>,
) {
	while let Some(envelope) = requests.recv().await {
		if wire::write_frame(&mut writer, &envelope).await.is_err() {
			closed.store(true, Ordering::SeqCst);
			fail_pending(&pending, Fault::disconnected("the connection closed"));
			break;
		}
	}
	// Dropping the writer half signals EOF to the peer.
}

async fn reader_loop<R: AsyncRead + Unpin>(
	mut reader: R,
	pending: Pending,
	closed: Arc<AtomicBool>,
) {
	let fault = loop {
		let envelope = match wire::read_frame(&mut reader).await {
			Ok(Some(envelope)) => envelope,
			Ok(None) => break Fault::disconnected("the connection closed"),
			Err(error) => break error.into_fault(),
		};
		let Frame::Return(Return {
			request,
			outcome,
		}) = envelope.frame
		else {
			continue;
		};
		let Some(sender) = pending.lock().unwrap().remove(&request) else {
			continue;
		};
		let result = match outcome {
			Outcome::Ok(bytes) => Ok(bytes),
			Outcome::Err(fault) => Err(fault),
		};
		let _ = sender.send(result);
	};
	closed.store(true, Ordering::SeqCst);
	fail_pending(&pending, fault);
}

fn fail_pending(pending: &Pending, fault: Fault) {
	let pending: Vec<_> = pending.lock().unwrap().drain().collect();
	for (_, sender) in pending {
		let _ = sender.send(Err(fault.clone()));
	}
}

#[cfg(test)]
mod tests {
	use std::{
		io,
		pin::Pin,
		sync::Arc,
		task::{Context, Poll},
		time::Duration,
	};

	use tokio::{
		io::{AsyncRead, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf, duplex, split},
		sync::Notify,
		time::timeout,
	};

	use super::{ClientConnection, serve};
	use crate::{
		BoxFuture, Fault, FaultKind, Object, Part,
		wire::{Call, ENVELOPE_VERSION, Envelope, Frame, Hello, Outcome, Return, Welcome},
	};

	struct TestPart {
		started: Arc<Notify>,
		release: Arc<Notify>,
	}

	impl Part for TestPart {
		fn interface(&self) -> u64 {
			0x1234
		}

		fn dispatch<'a>(
			&'a self,
			_method: u16,
			_params: &'a [u8],
		) -> BoxFuture<'a, Result<Vec<u8>, Fault>> {
			let started = self.started.clone();
			let release = self.release.clone();
			Box::pin(async move {
				started.notify_one();
				release.notified().await;
				Ok(Vec::new())
			})
		}
	}

	struct NoopPart;

	impl Part for NoopPart {
		fn interface(&self) -> u64 {
			0x1234
		}

		fn dispatch<'a>(
			&'a self,
			_method: u16,
			_params: &'a [u8],
		) -> BoxFuture<'a, Result<Vec<u8>, Fault>> {
			Box::pin(async { Ok(Vec::new()) })
		}
	}

	/// Signals when the wrapped transport returns EOF.
	struct EofWatcher {
		inner: DuplexStream,
		eof: Arc<Notify>,
	}

	impl EofWatcher {
		fn new(inner: DuplexStream, eof: Arc<Notify>) -> Self {
			Self {
				inner,
				eof,
			}
		}
	}

	impl AsyncRead for EofWatcher {
		fn poll_read(
			mut self: Pin<&mut Self>,
			context: &mut Context<'_>,
			buffer: &mut ReadBuf<'_>,
		) -> Poll<io::Result<()>> {
			let before = buffer.filled().len();
			let result = Pin::new(&mut self.inner).poll_read(context, buffer);
			if matches!(result, Poll::Ready(Ok(()))) && buffer.filled().len() == before {
				self.eof.notify_one();
			}
			result
		}
	}

	impl AsyncWrite for EofWatcher {
		fn poll_write(
			mut self: Pin<&mut Self>,
			context: &mut Context<'_>,
			buffer: &[u8],
		) -> Poll<io::Result<usize>> {
			Pin::new(&mut self.inner).poll_write(context, buffer)
		}

		fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
			Pin::new(&mut self.inner).poll_flush(context)
		}

		fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
			Pin::new(&mut self.inner).poll_shutdown(context)
		}
	}

	async fn handshake(
		reader: &mut tokio::io::ReadHalf<DuplexStream>,
		writer: &mut tokio::io::WriteHalf<DuplexStream>,
	) -> u64 {
		super::wire::write_prelude(writer).await.expect("prelude");
		super::wire::read_prelude(reader).await.expect("prelude");
		let hello = Envelope {
			frame: Frame::Hello(Hello {
				envelope_version: ENVELOPE_VERSION,
				application: 0x1234,
			}),
		};
		super::wire::write_frame(writer, &hello).await.expect("hello");
		let welcome = super::wire::read_frame(reader).await.expect("welcome").expect("frame");
		let Frame::Welcome(Welcome {
			root,
			..
		}) = welcome.frame
		else {
			panic!("expected Welcome");
		};
		root
	}

	#[tokio::test]
	async fn a_clean_eof_drains_in_flight_calls() {
		let (client_io, server_io) = duplex(64 * 1024);
		let started = Arc::new(Notify::new());
		let release = Arc::new(Notify::new());
		let eof = Arc::new(Notify::new());
		let object = Arc::new(Object::new(1).with(Arc::new(TestPart {
			started: started.clone(),
			release: release.clone(),
		})));
		let server = tokio::spawn(serve(EofWatcher::new(server_io, eof.clone()), object, 0x1234));

		let (mut reader, mut writer) = split(client_io);
		let root = handshake(&mut reader, &mut writer).await;
		let call = Envelope {
			frame: Frame::Call(Call {
				request: 1,
				target: root,
				interface: 0x1234,
				method: 0,
				params: Vec::new(),
			}),
		};
		super::wire::write_frame(&mut writer, &call).await.expect("call");
		writer.shutdown().await.expect("shutdown writes");

		timeout(Duration::from_secs(1), async {
			tokio::join!(started.notified(), eof.notified());
		})
		.await
		.expect("handler did not start or the server did not observe EOF");

		release.notify_one();
		let response = timeout(Duration::from_secs(1), super::wire::read_frame(&mut reader))
			.await
			.expect("response timed out")
			.expect("read")
			.expect("frame");
		let Frame::Return(Return {
			request,
			outcome,
		}) = response.frame
		else {
			panic!("expected Return");
		};
		assert_eq!(request, 1);
		assert!(matches!(outcome, Outcome::Ok(_)));

		drop(reader);
		let result =
			timeout(Duration::from_secs(1), server).await.expect("serve timed out").expect("server task");
		assert!(result.is_ok(), "{result:?}");
	}

	#[tokio::test]
	async fn connect_maps_a_closed_prelude_to_disconnected() {
		let (client_io, server_io) = duplex(64);
		drop(server_io);

		let error = ClientConnection::connect(client_io, 0x1234)
			.await
			.expect_err("a closed peer must fail the handshake");
		assert_eq!(error.kind, FaultKind::Disconnected);
	}

	#[tokio::test]
	async fn serve_maps_a_closed_prelude_to_disconnected() {
		let (client_io, server_io) = duplex(64);
		drop(client_io);
		let object = Arc::new(Object::new(1).with(Arc::new(NoopPart)));

		let error =
			serve(server_io, object, 0x1234).await.expect_err("a closed peer must fail the handshake");
		assert_eq!(error.kind, FaultKind::Disconnected);
	}

	/// Accepts writes and immediately reports EOF on reads, forcing the prelude read path.
	struct ReadEof;

	impl AsyncRead for ReadEof {
		fn poll_read(
			self: Pin<&mut Self>,
			_context: &mut Context<'_>,
			_buffer: &mut ReadBuf<'_>,
		) -> Poll<io::Result<()>> {
			Poll::Ready(Ok(()))
		}
	}

	impl AsyncWrite for ReadEof {
		fn poll_write(
			self: Pin<&mut Self>,
			_context: &mut Context<'_>,
			buffer: &[u8],
		) -> Poll<io::Result<usize>> {
			Poll::Ready(Ok(buffer.len()))
		}

		fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
			Poll::Ready(Ok(()))
		}

		fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
			Poll::Ready(Ok(()))
		}
	}

	#[tokio::test]
	async fn connect_maps_a_prelude_eof_to_disconnected() {
		let error = ClientConnection::connect(ReadEof, 0x1234)
			.await
			.expect_err("EOF during the prelude must fail the handshake");
		assert_eq!(error.kind, FaultKind::Disconnected);
	}

	#[tokio::test]
	async fn serve_maps_a_prelude_eof_to_disconnected() {
		let object = Arc::new(Object::new(1).with(Arc::new(NoopPart)));
		let error = serve(ReadEof, object, 0x1234)
			.await
			.expect_err("EOF during the prelude must fail the handshake");
		assert_eq!(error.kind, FaultKind::Disconnected);
	}
}
