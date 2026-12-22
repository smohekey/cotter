//! Windows named-pipe transport for `cotter`.
//!
//! The Windows half of the transport plan: bind a pipe name, dial it, and hand the connection over
//! as a `futures_io` stream so nothing above this crate names a tokio IO type.
//!
//! Named pipes have no `sun_path` and no socket file, so the mechanics differ from Unix in two
//! ways that shape this crate:
//!
//! - **The name is the lock.** The first pipe instance created with `first_pipe_instance` owns the
//!   name; a second server's first create fails while the first one lives. That replaces the Unix
//!   `.lock` file.
//! - **One instance per client.** A pipe instance serves exactly one connection, so `accept`
//!   prepares the successor before handing the current instance over.
//!
//! # Access
//!
//! Pipes are created with the default Windows security descriptor: it grants full control to the
//! owner, administrators and LocalSystem, and lets other local users open the pipe **read-only**.
//! That is not the guarantee the Unix transport gives — its socket is `0600` inside a `0700`
//! directory. The restricted listener sets an account-specific security descriptor instead.
//!
//! Remote clients are refused: `PIPE_REJECT_REMOTE_CLIENTS` is on, which is also tokio's default.
#![cfg(windows)]

use std::{
	io,
	os::windows::io::{IntoRawHandle as _, OwnedHandle},
};

mod identity;
pub use identity::PipeIdentity;

use cotter_transport::{Address, Connector, Listener, PipeName};

/// Windows errors that mean "another server already holds this pipe name".
const ERROR_ACCESS_DENIED: i32 = 5;
const ERROR_PIPE_BUSY: i32 = 231;

/// Pipe closure errors that can occur during a server identity query.
const ERROR_BROKEN_PIPE: i32 = 109;
const ERROR_NO_DATA: i32 = 232;
const ERROR_PIPE_NOT_CONNECTED: i32 = 233;

/// `ERROR_FILE_NOT_FOUND`: no instance exists yet.
const ERROR_FILE_NOT_FOUND: i32 = 2;

/// How long dialling keeps trying while the server has no free instance, and the gap between
/// attempts. Windows documents this wait-and-retry pattern for pipe clients: a server that serves
/// one client per instance has a moment between accepting one and preparing the successor for the
/// next, and a client arriving then would otherwise be told the pipe is busy or absent.
const CONNECT_RETRY_WINDOW: std::time::Duration = std::time::Duration::from_secs(1);
const CONNECT_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(10);

/// How many times one `accept` will retry the connect race before leaving it to the server's
/// backoff. A storm of disconnecting clients is better served there than by an unyielding loop.
const CONNECT_RETRIES: u32 = 8;
use tokio::net::windows::named_pipe::{
	ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions,
};
use tokio_util::compat::{Compat, TokioAsyncReadCompatExt};

/// A bound named pipe.
pub struct PipeListener {
	name: String,
	owner: Option<PipeIdentity>,
	options: ServerOptions,
	/// Unrestricted listeners can hand off a connection even if successor creation fails.
	unrestricted_claimed: bool,
	claimed: Option<OwnedHandle>,
	pending: Option<NamedPipeServer>,
}

impl Listener for PipeListener {
	type Connection = Compat<NamedPipeServer>;

	fn prepare(&mut self) -> io::Result<()> {
		// Creating the first instance is what makes the name connectable *and* what claims it, so
		// a client can dial as soon as this returns and a second server is refused here rather
		// than on its first accept.
		if self.pending.is_none() {
			let server = match &self.claimed {
				Some(handle) => {
					// Keep the original claim if registration fails and Tokio closes its handle.
					let registered = handle.try_clone()?;
					// SAFETY: The duplicate owns a handle to the same overlapped server pipe.
					unsafe { NamedPipeServer::from_raw_handle(registered.into_raw_handle())? }
				}
				None => self.create_instance()?,
			};
			self.pending = Some(server);
			self.claimed = None;
		}
		Ok(())
	}

	async fn accept(&mut self) -> io::Result<Self::Connection> {
		let mut retries = 0;
		loop {
			self.prepare()?;

			let outcome = self.pending.as_ref().expect("prepared above").connect().await;
			match outcome {
				Ok(()) => {}
				// Replace the stale instance after the documented early-disconnect race. Keep a
				// restricted instance alive during the create so its DACL still applies to the name.
				Err(error) if error.raw_os_error() == Some(ERROR_NO_DATA) && retries < CONNECT_RETRIES => {
					retries += 1;
					self.pending = if self.owner.is_some() {
						Some(self.create_instance()?)
					} else {
						None
					};
					tokio::task::yield_now().await;
					continue;
				}
				// Any other failure is the caller's to see: it is not the race this exists for,
				// and swallowing it would make a broken listener look idle.
				Err(error) => return Err(error),
			}

			// Keep the connected restricted instance during backoff if creating its successor fails.
			// This keeps the DACL in force even if the client closes during backoff.
			let successor = self.create_instance();
			let successor = if self.owner.is_some() {
				Some(successor?)
			} else {
				successor.ok()
			};
			let connected = std::mem::replace(&mut self.pending, successor).expect("connected above");
			return Ok(connected.compat());
		}
	}
}

impl PipeListener {
	fn create_instance(&mut self) -> io::Result<NamedPipeServer> {
		let first = if self.owner.is_some() {
			self.pending.is_none()
		} else {
			!self.unrestricted_claimed
		};
		self.options.first_pipe_instance(first);

		let server = match &self.owner {
			Some(owner) => owner.create_pipe(&self.options, &self.name),
			None => self.options.create(&self.name),
		}
		.map_err(|error| instance_error(&self.name, first, error))?;
		if self.owner.is_none() {
			self.unrestricted_claimed = true;
		}
		Ok(server)
	}
}

fn instance_error(name: &str, first: bool, error: io::Error) -> io::Error {
	if first && matches!(error.raw_os_error(), Some(ERROR_ACCESS_DENIED | ERROR_PIPE_BUSY)) {
		io::Error::new(io::ErrorKind::WouldBlock, format!("another cotter server holds {name}"))
	} else {
		error
	}
}

/// Dials named-pipe addresses.
pub struct NamedPipes;

impl Connector for NamedPipes {
	type Connection = Compat<NamedPipeClient>;

	async fn connect(address: &Address) -> io::Result<Self::Connection> {
		connect_pipe(address, true, |_| Ok(())).await
	}
}

async fn connect_pipe(
	address: &Address,
	retry_missing: bool,
	verify: impl FnOnce(&NamedPipeClient) -> io::Result<()>,
) -> io::Result<Compat<NamedPipeClient>> {
	let name = match address {
		Address::NamedPipe(name) => name.to_string(),
		Address::UnixSocket(_) => return Err(wrong_address()),
	};

	let deadline = tokio::time::Instant::now() + CONNECT_RETRY_WINDOW;
	loop {
		match ClientOptions::new().open(&name) {
			Ok(client) => {
				verify(&client).map_err(|error| {
					let kind = match error.raw_os_error() {
						Some(ERROR_BROKEN_PIPE | ERROR_NO_DATA | ERROR_PIPE_NOT_CONNECTED) => {
							io::ErrorKind::ConnectionAborted
						}
						_ => io::ErrorKind::PermissionDenied,
					};
					io::Error::new(kind, error)
				})?;
				return Ok(client.compat());
			}
			Err(error)
				if is_waitable(&error, retry_missing) && tokio::time::Instant::now() < deadline =>
			{
				tokio::time::sleep(CONNECT_RETRY_DELAY).await;
			}
			Err(error) => return Err(error),
		}
	}
}

/// Dials `address` over a named pipe.
///
/// The concrete connection type stays private: callers get the `futures_io` traits the transport
/// trait promises, not tokio's compatibility wrapper.
pub async fn connect(
	address: &Address,
) -> io::Result<impl futures_io::AsyncRead + futures_io::AsyncWrite + Unpin + use<>> {
	<NamedPipes as Connector>::connect(address).await
}

/// Dials a pipe, optionally verifying its owner, session, and account-only DACL before returning its stream.
/// A pipe closed during verification returns [`io::ErrorKind::ConnectionAborted`].
pub async fn connect_with_policy(
	address: &Address,
	restricted: bool,
) -> io::Result<impl futures_io::AsyncRead + futures_io::AsyncWrite + Unpin + use<>> {
	if restricted {
		connect_restricted(address, true).await
	} else {
		NamedPipes::connect(address).await
	}
}

/// Dials a restricted application pipe. An absent pipe returns [`io::ErrorKind::NotFound`]
/// immediately. A pipe with no free instance returns [`io::ErrorKind::WouldBlock`] after retries.
pub async fn connect_application(
	address: &Address,
) -> io::Result<impl futures_io::AsyncRead + futures_io::AsyncWrite + Unpin + use<>> {
	connect_restricted(address, false).await.map_err(|error| {
		if error.raw_os_error() == Some(ERROR_PIPE_BUSY) {
			io::Error::new(io::ErrorKind::WouldBlock, error)
		} else {
			error
		}
	})
}

async fn connect_restricted(
	address: &Address,
	retry_missing: bool,
) -> io::Result<Compat<NamedPipeClient>> {
	let expected = PipeIdentity::current()
		.map_err(|error| io::Error::new(io::ErrorKind::PermissionDenied, error))?;
	connect_pipe(address, retry_missing, |client| expected.verify(client)).await
}

/// Binds a pipe name. The name is claimed on the first `accept`, not here, because creating a pipe
/// instance needs a reactor.
pub fn bind(address: &Address) -> io::Result<PipeListener> {
	let name = match address {
		Address::NamedPipe(name) => name.to_string(),
		Address::UnixSocket(_) => return Err(wrong_address()),
	};

	Ok(PipeListener {
		name,
		owner: None,
		options: ServerOptions::new(),
		unrestricted_claimed: false,
		claimed: None,
		pending: None,
	})
}

/// Binds a pipe with the current account as its owner and sole DACL entry.
pub fn bind_restricted(address: &Address) -> io::Result<PipeListener> {
	let mut listener = bind(address)?;
	listener.owner = Some(PipeIdentity::current()?);
	Ok(listener)
}

/// Claims a restricted pipe before it can be registered with the server runtime.
#[doc(hidden)]
pub fn claim_restricted(address: &Address) -> io::Result<PipeListener> {
	let mut listener = bind(address)?;
	let owner = PipeIdentity::current()?;
	let instance = owner
		.claim_pipe(&listener.name)
		.map_err(|error| instance_error(&listener.name, true, error))?;
	listener.owner = Some(owner);
	listener.claimed = Some(instance);
	Ok(listener)
}

/// The address an application should use when the caller has no opinion.
pub fn default_address(app: &str) -> io::Result<Address> {
	PipeName::new(app)
		.map(Address::from)
		.map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
}

/// Derives an endpoint for the current account and desktop session.
pub fn application_address(app: &str) -> io::Result<Address> {
	scope_default_address(default_address(app)?)
}

/// Scopes a bare pipe name to the current account and desktop session.
pub fn scope_default_address(address: Address) -> io::Result<Address> {
	let Address::NamedPipe(name) = address else {
		return Err(wrong_address());
	};
	PipeIdentity::current()?.scope_name(&name).map(Address::from)
}

/// Retry busy instances and allow standalone callers to wait for the first instance.
fn is_waitable(error: &io::Error, retry_missing: bool) -> bool {
	match error.raw_os_error() {
		Some(ERROR_PIPE_BUSY) => true,
		Some(ERROR_FILE_NOT_FOUND) => retry_missing,
		_ => false,
	}
}

fn wrong_address() -> io::Error {
	io::Error::new(
		io::ErrorKind::InvalidInput,
		"a named-pipe transport cannot bind or dial a Unix socket address",
	)
}

#[cfg(test)]
mod tests {
	use std::{io, os::windows::io::AsRawHandle as _, time::Duration};

	use cotter_transport::{Address, Listener};
	use tokio::{
		io::{AsyncReadExt as _, AsyncWriteExt as _},
		time::timeout,
	};
	use tokio_util::compat::FuturesAsyncReadCompatExt as _;

	use super::{
		ERROR_BROKEN_PIPE, ERROR_NO_DATA, ERROR_PIPE_NOT_CONNECTED, bind, bind_restricted, connect,
		connect_application, connect_pipe, connect_with_policy,
	};

	#[test]
	fn a_restricted_claim_survives_failed_registration() -> io::Result<()> {
		let address = address("failed-registration");
		let mut listener = super::claim_restricted(&address)?;
		let runtime_without_io = tokio::runtime::Builder::new_current_thread().build()?;
		let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
			runtime_without_io.block_on(async { listener.prepare() })
		}));
		assert!(!matches!(failed, Ok(Ok(()))), "registration requires an I/O driver");
		let error = super::claim_restricted(&address).err().expect("the pipe stays claimed");
		assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
		Ok(())
	}

	#[test]
	fn a_restricted_claim_accepts_a_client_connected_before_registration() -> io::Result<()> {
		let address = address("before-registration");
		let mut listener = super::claim_restricted(&address)?;
		let error = super::claim_restricted(&address).err().expect("the pipe is claimed");
		assert_eq!(error.kind(), io::ErrorKind::WouldBlock);

		let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
		runtime.block_on(async {
			let mut client = super::connect_application(&address).await?.compat();
			let error = super::connect_application(&address).await.err().expect("no free instance");
			assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
			listener.prepare()?;
			let stream = timeout(ACCEPT_TIMEOUT, listener.accept()).await.expect("accept returns")?;
			let mut stream = stream.into_inner();
			client.write_all(b"x").await?;
			let mut byte = [0];
			timeout(ACCEPT_TIMEOUT, stream.read_exact(&mut byte)).await.expect("read returns")?;
			assert_eq!(&byte, b"x");
			Ok(())
		})
	}

	const ACCEPT_TIMEOUT: Duration = Duration::from_secs(5);

	fn address(name: &str) -> Address {
		Address::named_pipe(format!("cotter-test-{}-{}", std::process::id(), name)).expect("valid")
	}

	#[tokio::test]
	async fn binds_dials_and_accepts() {
		let address = address("round-trip");
		let mut listener = bind(&address).expect("bind");
		// A server prepares before it accepts; without that a client would find no instance.
		listener.prepare().expect("prepare");

		let client = connect(&address).await.expect("connect");
		let accepted = listener.accept().await.expect("accept");
		drop(client);
		drop(accepted);
	}

	#[tokio::test]
	async fn an_absent_application_pipe_is_reported_without_waiting_for_a_server() {
		let address = address("missing-application");
		let error = timeout(Duration::from_millis(250), connect_application(&address))
			.await
			.expect("the application probe returns promptly")
			.err()
			.expect("the pipe has no listener");
		assert_eq!(error.kind(), io::ErrorKind::NotFound, "{error}");
	}

	#[tokio::test]
	async fn server_loss_after_open_is_reported_as_a_retryable_verification_error() -> io::Result<()>
	{
		for code in [ERROR_BROKEN_PIPE, ERROR_NO_DATA, ERROR_PIPE_NOT_CONNECTED] {
			let address = address(&format!("verify-disconnect-{code}"));
			let mut listener = bind_restricted(&address)?;
			listener.prepare()?;
			let server = listener.pending.take().expect("prepared instance");
			let error = connect_pipe(&address, false, |_| {
				// The client handle is open. Close its peer and supply the query error so the
				// test does not depend on the timing or the Windows version's specific status.
				drop(server);
				Err(io::Error::from_raw_os_error(code))
			})
			.await
			.expect_err("the disconnected pipe must not reach RPC");
			assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted, "{error}");
			let source = error.get_ref().and_then(|source| source.downcast_ref::<io::Error>());
			assert_eq!(source.and_then(io::Error::raw_os_error), Some(code));
		}
		Ok(())
	}

	#[tokio::test]
	async fn preparing_claims_the_name() {
		let address = address("claim");
		let mut first = bind(&address).expect("bind");
		first.prepare().expect("first prepare");
		// Idempotent: the instance already exists, so this claims nothing new.
		first.prepare().expect("prepare again");

		let mut second = bind(&address).expect("bind");
		let error = second.prepare().expect_err("the name is taken");
		assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock, "{error}");
	}

	#[tokio::test]
	async fn restricted_accept_keeps_the_claim_when_successor_creation_fails() {
		let address = address("restricted-successor");
		let mut listener = bind_restricted(&address).expect("bind");
		listener.options.max_instances(2);
		listener.prepare().expect("prepare");
		let initial = listener.pending.as_ref().unwrap().as_raw_handle();

		let mut client = connect_with_policy(&address, true).await.expect("connect").compat();
		let second_instance = listener.create_instance().expect("fill the last instance slot");
		let first_accept = timeout(ACCEPT_TIMEOUT, listener.accept()).await.expect("accept returns");
		assert!(first_accept.is_err(), "the instance limit must prevent handoff");
		assert_eq!(listener.pending.as_ref().unwrap().as_raw_handle(), initial);

		drop(second_instance);
		let mut contender = bind_restricted(&address).expect("bind contender");
		contender.options.max_instances(2);
		assert_eq!(contender.prepare().unwrap_err().kind(), io::ErrorKind::WouldBlock);

		let mut accepted = timeout(ACCEPT_TIMEOUT, listener.accept())
			.await
			.expect("accept returns")
			.expect("handoff after an instance becomes available")
			.into_inner();
		assert_eq!(accepted.as_raw_handle(), initial);
		client.write_all(b"x").await.expect("write to the original connection");
		let mut byte = [0];
		timeout(ACCEPT_TIMEOUT, accepted.read_exact(&mut byte)).await.expect("read returns").unwrap();
		assert_eq!(&byte, b"x");
	}

	#[tokio::test]
	async fn restricted_accept_recovers_after_a_client_disconnects_early() {
		let address = address("restricted-early-close");
		let mut listener = bind_restricted(&address).expect("bind");
		listener.prepare().expect("prepare");
		drop(connect_with_policy(&address, true).await.expect("first client connects"));

		let next_client = async {
			let mut client =
				connect_with_policy(&address, true).await.expect("second client connects").compat();
			client.write_all(b"x").await.expect("write to the listener");
			client
		};
		let receive = async {
			loop {
				let mut accepted = listener.accept().await.expect("accept").into_inner();
				let mut byte = [0];
				// Tokio may hand over the first instance with EOF instead of exposing ERROR_NO_DATA.
				match accepted.read(&mut byte).await {
					Ok(1) => return byte,
					Ok(0) => {}
					Err(error) if error.raw_os_error() == Some(ERROR_NO_DATA) => {}
					result => panic!("unexpected read result: {result:?}"),
				}
			}
		};
		let (_client, byte) = timeout(ACCEPT_TIMEOUT, async { tokio::join!(next_client, receive) })
			.await
			.expect("the listener serves the next client");
		assert_eq!(&byte, b"x");
	}

	#[tokio::test]
	async fn refuses_a_unix_address() {
		let address = Address::unix_socket("/tmp/cotter").expect("valid");
		assert!(bind(&address).is_err());
		assert!(connect(&address).await.is_err());
	}
}
