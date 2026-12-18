use cotter_codec::Codec;

#[derive(Codec)]
enum Payload {
	Empty,
	Text(Option<Option<String>>),
}

fn main() {}
