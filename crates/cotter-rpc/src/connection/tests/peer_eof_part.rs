use std::{sync::Arc, time::Duration};

use futures_util::FutureExt;
use tokio::{
	io::{AsyncWriteExt, duplex, split},
	sync::{Notify, mpsc},
	time::timeout,
};
use tokio_util::sync::CancellationToken;

use super::{call_envelope, handshake};
use crate::{
	BoxFuture, Fault, FaultKind, Handles, Limits, Object, Part, PeerEof, Reply, serve_with_shutdown,
	wire,
};

struct PeerEofPart {
	started: mpsc::Sender<PeerEof>,
	observed: Arc<Notify>,
	release: Arc<Notify>,
}

impl Part for PeerEofPart {
	fn interface(&self) -> u64 {
		0x1234
	}

	fn dispatch<'a>(
		&'a self,
		_method: u16,
		_params: &'a [u8],
		_handles: &'a dyn Handles,
	) -> BoxFuture<'a, Result<Reply, Fault>> {
		Box::pin(async move {
			let peer_eof = PeerEof::current().expect("inbound dispatch has a peer EOF signal");
			self.started.send(peer_eof.clone()).await.expect("report handler start");
			tokio::select! {
				_ = peer_eof.wait() => {
					self.observed.notify_one();
					self.release.notified().await;
				}
				_ = self.release.notified() => {}
			}
			Ok(Reply::Value(Vec::new()))
		})
	}
}

enum Close {
	Peer,
	Shutdown,
	TruncatedFrame,
}

async fn close_with_call_pending(close: Close) {
	let (client_io, server_io) = duplex(64 * 1024);
	let (started, mut handler) = mpsc::channel(1);
	let observed = Arc::new(Notify::new());
	let release = Arc::new(Notify::new());
	let object = Arc::new(Object::new().with(Arc::new(PeerEofPart {
		started,
		observed: observed.clone(),
		release: release.clone(),
	})));
	let shutdown = CancellationToken::new();
	let server = tokio::spawn(serve_with_shutdown(
		server_io,
		object,
		0x1234,
		Limits::default(),
		shutdown.clone(),
	));

	let (mut reader, mut writer) = split(client_io);
	let root = handshake(&mut reader, &mut writer).await;
	wire::write_frame(&mut writer, &call_envelope(root, 1)).await.expect("call");
	let peer_eof = timeout(Duration::from_secs(1), handler.recv())
		.await
		.expect("handler did not start")
		.expect("peer EOF signal");
	assert!(!peer_eof.is_observed());
	assert!(PeerEof::current().is_none());

	let fault = match close {
		Close::Peer => {
			// Dropping the raw transport closes it without sending a Cancel.
			drop(writer);
			drop(reader);
			timeout(Duration::from_secs(1), observed.notified())
				.await
				.expect("handler did not observe peer EOF");
			assert!(!server.is_finished(), "handler is still waiting to return");
			assert_eq!(peer_eof.wait().now_or_never(), Some(()));
			release.notify_one();
			Some(FaultKind::Disconnected)
		}
		Close::Shutdown => {
			shutdown.cancel();
			release.notify_one();
			None
		}
		Close::TruncatedFrame => {
			writer.write_all(&[1]).await.expect("partial frame length");
			writer.shutdown().await.expect("shutdown writes");
			Some(FaultKind::Decode)
		}
	};
	let result =
		timeout(Duration::from_secs(1), server).await.expect("serve timed out").expect("server task");
	assert_eq!(result.err().map(|error| error.kind), fault);
	assert_eq!(peer_eof.is_observed(), matches!(close, Close::Peer));
}

#[tokio::test]
async fn in_flight_handler_observes_peer_eof_before_draining() {
	close_with_call_pending(Close::Peer).await;
}

#[tokio::test]
async fn local_shutdown_does_not_signal_peer_eof() {
	close_with_call_pending(Close::Shutdown).await;
}

#[tokio::test]
async fn a_truncated_frame_does_not_signal_peer_eof() {
	close_with_call_pending(Close::TruncatedFrame).await;
}
