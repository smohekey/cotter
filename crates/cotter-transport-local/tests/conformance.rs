//! Shared conformance tests for the local transport, exercised on Unix sockets and Windows pipes.

use std::time::Duration;

use cotter_transport::{Address, Listener};
use cotter_transport_local::{bind, connect, default_address, parse_address};
use futures_util::io::{AsyncReadExt, AsyncWriteExt};

#[cfg(unix)]
fn address(name: &str) -> (Address, tempfile::TempDir) {
	let directory = tempfile::Builder::new()
		.prefix(&format!("cotter-tc-{name}-"))
		.tempdir_in("/tmp")
		.expect("test socket directory");
	let address = Address::unix_socket(directory.path().join("daemon.sock")).expect("socket path");
	(address, directory)
}

#[cfg(windows)]
fn address(name: &str) -> (Address, ()) {
	let pipe = format!("cotter-tc-{}-{name}", std::process::id());
	(Address::named_pipe(pipe).expect("test pipe name"), ())
}

#[tokio::test]
async fn parse_address_round_trip() {
	let (address, _directory) = address("parse");
	assert_eq!(parse_address(&address.to_string()).expect("parse"), address);

	assert!(default_address("").is_err());
	assert!(default_address("bad/name").is_err());
}

#[tokio::test]
async fn bind_prepare_accept_and_connect_round_trip() {
	let (address, _directory) = address("roundtrip");
	let mut listener = bind(&address).expect("bind");
	listener.prepare().expect("prepare");

	let server = tokio::spawn(async move {
		let mut stream = listener.accept().await.expect("accept");
		let mut request = [0u8; 5];
		stream.read_exact(&mut request).await.expect("read request");
		assert_eq!(&request, b"ping!");
		stream.write_all(b"pong!").await.expect("write response");
		stream.flush().await.expect("flush response");
	});

	let mut stream = connect(&address).await.expect("connect");
	stream.write_all(b"ping!").await.expect("write request");
	stream.flush().await.expect("flush request");
	let mut response = [0u8; 5];
	stream.read_exact(&mut response).await.expect("read response");
	assert_eq!(&response, b"pong!");
	server.await.expect("server task");
}

#[tokio::test]
async fn multiple_connections_are_accepted_in_order() {
	let (address, _directory) = address("multiple");
	let mut listener = bind(&address).expect("bind");
	listener.prepare().expect("prepare");

	let server = tokio::spawn(async move {
		for expected in [1u8, 2, 3] {
			let mut stream = listener.accept().await.expect("accept");
			let mut byte = [0u8; 1];
			stream.read_exact(&mut byte).await.expect("read");
			assert_eq!(byte[0], expected);
			stream.write_all(&[expected + 10]).await.expect("write");
			stream.flush().await.expect("flush");
		}
	});

	for value in [1u8, 2, 3] {
		let mut stream = connect(&address).await.expect("connect");
		stream.write_all(&[value]).await.expect("write");
		stream.flush().await.expect("flush");
		let mut reply = [0u8; 1];
		stream.read_exact(&mut reply).await.expect("read");
		assert_eq!(reply[0], value + 10);
	}
	tokio::time::timeout(Duration::from_secs(5), server)
		.await
		.expect("server timed out")
		.expect("server task");
}

#[tokio::test]
async fn a_second_listener_cannot_claim_the_same_address() {
	let (address, _directory) = address("single");
	let mut first = bind(&address).expect("first bind");
	first.prepare().expect("first prepare");

	let refused = match bind(&address) {
		Err(_) => true,
		Ok(mut second) => second.prepare().is_err(),
	};
	assert!(refused, "a second listener must not claim an active address");
}

#[tokio::test]
async fn an_address_can_be_rebound_after_the_listener_drops() {
	let (address, _directory) = address("rebind");
	{
		let mut listener = bind(&address).expect("first bind");
		listener.prepare().expect("first prepare");
	}
	let mut listener = bind(&address).expect("rebind");
	listener.prepare().expect("second prepare");
	let server = tokio::spawn(async move {
		let _ = listener.accept().await.expect("accept");
	});
	let stream = connect(&address).await.expect("connect to rebound listener");
	drop(stream);
	tokio::time::timeout(Duration::from_secs(5), server)
		.await
		.expect("server timed out")
		.expect("server task");
}
