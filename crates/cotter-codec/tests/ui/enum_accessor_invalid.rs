use cotter_codec::Codec;

#[derive(Codec)]
enum InvalidAccessor {
	SELF(u32),
	Other,
}

fn main() {}
