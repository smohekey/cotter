use cotter_codec::Capnp;

#[derive(Capnp)]
enum Payload {
	Empty,
	Text(Option<Option<String>>),
}

fn main() {}
