//! A daemon that fails immediately, for the error path of `connect_or_start`.

use std::error::Error;

fn main() -> Result<(), Box<dyn Error>> {
	eprintln!("broken-daemon: refusing to serve");
	Err("broken-daemon: exiting on purpose".into())
}
