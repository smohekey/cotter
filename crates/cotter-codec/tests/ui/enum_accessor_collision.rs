use cotter_codec::Codec;

#[derive(Codec)]
enum Collision {
	Http(String),
	HTTP(u32),
}

fn main() {}
