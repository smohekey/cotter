use cotter_codec::Codec;

#[derive(Codec)]
enum Flag {
	A,
	B,
}

#[derive(Codec)]
struct Overlap {
	#[cotter(ordinal = 0)]
	before: u8,
	#[cotter(ordinal = 1, union)]
	flag: Flag,
	#[cotter(ordinal = 2)]
	after: u8,
}

fn main() {}
