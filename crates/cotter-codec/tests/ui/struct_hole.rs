use cotter_codec::Capnp;

#[derive(Capnp)]
struct Hole {
	#[cotter(ordinal = 0)]
	a: u8,
	#[cotter(ordinal = 2)]
	b: u8,
}

fn main() {}
