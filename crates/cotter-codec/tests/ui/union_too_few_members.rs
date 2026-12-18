use cotter_codec::Codec;

#[derive(Codec)]
enum One {
	Only,
}

#[derive(Codec)]
struct Holder {
	#[cotter(union)]
	flag: One,
}

fn main() {}
