use cotter_codec::Capnp;

#[derive(Capnp)]
enum Inner {
	A,
	B(u8),
}

#[derive(Capnp)]
enum Outer {
	Empty,
	Value { inner: Inner },
}

fn main() {}
