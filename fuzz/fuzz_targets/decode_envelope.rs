#![no_main]

use std::{io::Cursor, sync::Arc};

use cotter_rpc::{Limits, Object, accept_with};
use libfuzzer_sys::fuzz_target;
use tokio::{
	io::{self, AsyncReadExt, AsyncWriteExt},
	runtime::{Builder, Runtime},
};

thread_local! {
	static DRIVER: (Runtime, Vec<u8>) = {
		let runtime = Builder::new_current_thread().enable_time().build().unwrap();
		// Obtain the current wire prelude from the public accept path.
		let prelude = runtime.block_on(async {
			let (mut peer, server) = io::duplex(64);
			peer.shutdown().await.unwrap();
			let _ = accept_with(server, Arc::new(Object::new()), 0, Limits::default()).await;
			let mut prelude = Vec::new();
			peer.read_to_end(&mut prelude).await.unwrap();
			prelude
		});
		(runtime, prelude)
	};
}

fuzz_target!(|data: &[u8]| {
	let limits = Limits::default();
	if data.len() > limits.frame {
		return;
	}
	DRIVER.with(|(runtime, prelude)| {
		let mut input = Vec::with_capacity(prelude.len() + size_of::<u32>() + data.len());
		input.extend_from_slice(prelude);
		input.extend_from_slice(&(data.len() as u32).to_le_bytes());
		input.extend_from_slice(data);
		let stream = io::join(Cursor::new(input), io::sink());
		let _ = runtime.block_on(accept_with(stream, Arc::new(Object::new()), 0, limits));
	});
});
