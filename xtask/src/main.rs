//! Maintenance tasks that need the C++ `capnp` binary.
//!
//! cotter ships its generated bindings as source, so building the workspace — and building any
//! application that depends on it — needs only the `capnp` runtime crate. The compiler is required
//! here, once, when the schema changes.
//!
//! Works from any directory: `cargo run -p xtask`.

fn main() {
	// `capnpc` resolves its paths against the process, and cargo runs the binary from wherever
	// `cargo run` was invoked, so move to the workspace root first. This crate sits one level
	// below it.
	let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
		.parent()
		.expect("xtask lives one level below the workspace root");
	std::env::set_current_dir(root).expect("enter the workspace root");

	let schemas = [
		(
			"crates/cotter-proto/schema",
			"crates/cotter-proto/schema/cotter.capnp",
			"crates/cotter-proto/src",
		),
		("examples/counter/schema", "examples/counter/schema/counter.capnp", "examples/counter/src"),
		(
			"crates/cotter-codec/tests/schema",
			"crates/cotter-codec/tests/schema/packed.capnp",
			"crates/cotter-codec/tests/fixture",
		),
		(
			"crates/cotter-codec/tests/schema",
			"crates/cotter-codec/tests/schema/union.capnp",
			"crates/cotter-codec/tests/fixture",
		),
	];

	for (prefix, file, output) in schemas {
		capnpc::CompilerCommand::new()
			.src_prefix(prefix)
			.file(file)
			.output_path(output)
			.run()
			.expect("capnp schema compilation failed; is the capnp binary installed?");
		println!("regenerated {output}");
	}

	println!("run `cargo fmt --all` before committing");
}
