use cotter_codec::Codec;

#[derive(Codec)]
struct Nested {
	value: Option<Option<String>>,
}

fn main() {}
