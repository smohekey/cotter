use cotter_codec::Capnp;

#[derive(Capnp)]
struct Nested {
	value: Option<Option<String>>,
}

fn main() {}
