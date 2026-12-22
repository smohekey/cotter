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

use std::io;

mod identity;
pub use identity::PipeIdentity;

use cotter_transport::{Address, Connector, Listener, PipeName};

/// Windows errors that mean "another server already holds this pipe name".
const ERROR_ACCESS_DENIED: i32 = 5;
const ERROR_PIPE_BUSY: i32 = 231;

/// `ERROR_NO_DATA`: a client created the handle and disconnected before the server reached
/// `connect()`. The documented connect race, and the only failure this loop retries.
const ERROR_NO_DATA: i32 = 232;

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
	pending: Option<NamedPipeServer>,
}

impl Listener for PipeListener {
	type Connection = Compat<NamedPipeServer>;

	fn prepare(&mut self) -> io::Result<()> {
		// Creating the first instance is what makes the name connectable *and* what claims it, so
		// a client can dial as soon as this returns and a second server is refused here rather
		// than on its first accept.
		if self.pending.is_none() {
			self.pending = Some(self.create_instance()?);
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

		let result = match &self.owner {
			Some(owner) => owner.create_pipe(&self.options, &self.name),
			None => self.options.create(&self.name),
		};
		match result {
			Ok(server) => {
				if self.owner.is_none() {
					self.unrestricted_claimed = true;
				}
				Ok(server)
			}
			// A name already claimed by another server: report it the way the Unix lock does. Any
			// other failure keeps its own error rather than being blamed on a second server.
			Err(error)
				if first && matches!(error.raw_os_error(), Some(ERROR_ACCESS_DENIED | ERROR_PIPE_BUSY)) =>
			{
				Err(io::Error::new(
					io::ErrorKind::WouldBlock,
					format!("another cotter server holds {}", self.name),
				))
			}
			Err(error) => Err(error),
		}
	}
}

/// Dials named-pipe addresses.
pub struct NamedPipes;

impl Connector for NamedPipes {
	type Connection = Compat<NamedPipeClient>;

	async fn connect(address: &Address) -> io::Result<Self::Connection> {
		connect_pipe(address, None).await
	}
}

async fn connect_pipe(
	address: &Address,
	expected: Option<&PipeIdentity>,
) -> io::Result<Compat<NamedPipeClient>> {
	let name = match address {
		Address::NamedPipe(name) => name.to_string(),
		Address::UnixSocket(_) => return Err(wrong_address()),
	};

	let deadline = tokio::time::Instant::now() + CONNECT_RETRY_WINDOW;
	loop {
		match ClientOptions::new().open(&name) {
			Ok(client) => {
				if let Some(expected) = expected {
					expected
						.verify(&client)
						.map_err(|error| io::Error::new(io::ErrorKind::PermissionDenied, error))?;
				}
				return Ok(client.compat());
			}
			Err(error) if is_waitable(&error) && tokio::time::Instant::now() < deadline => {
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
pub async fn connect_with_policy(
	address: &Address,
	restricted: bool,
) -> io::Result<impl futures_io::AsyncRead + futures_io::AsyncWrite + Unpin + use<>> {
	let expected = restricted
		.then(PipeIdentity::current)
		.transpose()
		.map_err(|error| io::Error::new(io::ErrorKind::PermissionDenied, error))?;
	connect_pipe(address, expected.as_ref()).await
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
		pending: None,
	})
}

/// Binds a pipe with the current account as its owner and sole DACL entry.
pub fn bind_restricted(address: &Address) -> io::Result<PipeListener> {
	let mut listener = bind(address)?;
	listener.owner = Some(PipeIdentity::current()?);
	Ok(listener)
}

/// The address an application should use when the caller has no opinion.
pub fn default_address(app: &str) -> io::Result<Address> {
	PipeName::new(app)
		.map(Address::from)
		.map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
}

/// Scopes an inferred pipe address to the current account and Windows session.
pub fn scope_default_address(address: Address) -> io::Result<Address> {
	let Address::NamedPipe(name) = address else {
		return Err(wrong_address());
	};
	PipeIdentity::current()?.scope_name(&name).map(Address::from)
}

/// Whether a failed dial is worth retrying: the server is between instances, or has not made one
/// yet. Anything else — access denied, an invalid name — is reported at once.
fn is_waitable(error: &io::Error) -> bool {
	matches!(error.raw_os_error(), Some(ERROR_PIPE_BUSY | ERROR_FILE_NOT_FOUND))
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

	use super::{ERROR_NO_DATA, bind, bind_restricted, connect, connect_with_policy};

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
