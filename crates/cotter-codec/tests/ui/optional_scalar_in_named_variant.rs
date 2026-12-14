use cotter_codec::Capnp;

#[derive(Capnp)]
enum Payload {
	Empty,
	Value {
		#[cotter(ordinal = 0)]
		value: Option<u32>,
	},
}

fn main() {}
