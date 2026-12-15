use cotter_codec::Capnp;

#[derive(Capnp)]
enum Payload {
	A,
	B(u8),
}

#[derive(Capnp)]
struct Holder {
	value: Payload,
}

fn main() {}
