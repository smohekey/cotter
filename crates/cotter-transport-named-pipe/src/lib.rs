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
	/// Whether this listener has already created an instance, which is what claimed the name.
	claimed: bool,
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
			if self.pending.is_none() {
				self.pending = Some(self.create_instance()?);
			}

			let outcome = match self.pending.as_ref() {
				Some(waiting) => waiting.connect().await,
				None => return Err(io::Error::other("this listener has already failed")),
			};
			match outcome {
				Ok(()) => {}
				// Only the documented race is retried: the instance is unusable, so drop it and
				// prepare a fresh one. A yield keeps an immediately-failing instance from starving
				// the reactor, and the bound hands a client storm to the server's backoff.
				Err(error) if error.raw_os_error() == Some(ERROR_NO_DATA) && retries < CONNECT_RETRIES => {
					retries += 1;
					self.pending = None;
					tokio::task::yield_now().await;
					continue;
				}
				// Any other failure is the caller's to see: it is not the race this exists for,
				// and swallowing it would make a broken listener look idle.
				Err(error) => return Err(error),
			}

			let connected = self.pending.take().expect("connected above");
			// Prepare the successor before the client is handed over, so the next client waits for
			// a free instance instead of being told the pipe does not exist. Creating it is
			// best-effort: a failure here must not cost the client that has already connected.
			// The next accept retries, and reports the real error if it persists.
			self.pending = self.create_instance().ok();
			return Ok(connected.compat());
		}
	}
}

impl PipeListener {
	fn create_instance(&mut self) -> io::Result<NamedPipeServer> {
		let mut options = ServerOptions::new();
		if !self.claimed {
			options.first_pipe_instance(true);
		}

		let result = match &self.owner {
			Some(owner) => owner.create_pipe(&options, &self.name),
			None => options.create(&self.name),
		};
		match result {
			Ok(server) => {
				self.claimed = true;
				Ok(server)
			}
			// A name already claimed by another server: report it the way the Unix lock does. Any
			// other failure keeps its own error rather than being blamed on a second server.
			Err(error)
				if !self.claimed
					&& matches!(error.raw_os_error(), Some(ERROR_ACCESS_DENIED | ERROR_PIPE_BUSY)) =>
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

/// Dials a pipe, optionally verifying the current account and session before returning its stream.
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
		claimed: false,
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

/// Derives an endpoint for the current account and desktop session.
pub fn application_address(app: &str) -> io::Result<Address> {
	PipeName::new(app).map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
	let identity = PipeIdentity::current()?;
	default_address(&format!("{app}-session-{}-{}", identity.session(), identity.sid()))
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
	use std::io;

	use cotter_transport::{Address, Listener};

	use super::{PipeIdentity, application_address, bind, connect};

	fn address(name: &str) -> Address {
		Address::named_pipe(format!("cotter-test-{}-{}", std::process::id(), name)).expect("valid")
	}

	#[test]
	fn application_endpoint_includes_the_current_account_and_session() -> io::Result<()> {
		let identity = PipeIdentity::current()?;
		assert!(identity.sid().starts_with("S-1-"));
		assert_eq!(
			application_address("example")?.to_string(),
			format!(r"\\.\pipe\example-session-{}-{}", identity.session(), identity.sid())
		);
		Ok(())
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
	async fn refuses_a_unix_address() {
		let address = Address::unix_socket("/tmp/cotter").expect("valid");
		assert!(bind(&address).is_err());
		assert!(connect(&address).await.is_err());
	}
}
