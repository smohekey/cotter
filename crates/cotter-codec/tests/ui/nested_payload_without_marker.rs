use cotter_codec::Codec;

#[derive(Codec)]
enum Inner {
	A,
	B(u8),
}

#[derive(Codec)]
enum Outer {
	Empty,
	Value { inner: Inner },
}

fn main() {}
