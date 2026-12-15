use cotter_codec::Capnp;

#[derive(Capnp)]
enum Payload {
	Empty,
	Value(Option<u32>),
}

fn main() {}
