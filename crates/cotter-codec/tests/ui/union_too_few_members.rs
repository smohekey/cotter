use cotter_codec::Capnp;

#[derive(Capnp)]
enum One {
	Only,
}

#[derive(Capnp)]
struct Holder {
	#[cotter(union)]
	flag: One,
}

fn main() {}
