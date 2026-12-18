use cotter_codec::Codec;

#[derive(Codec)]
enum Payload {
	A,
	B(u8),
}

#[derive(Codec)]
struct Holder {
	value: Payload,
}

fn main() {}
