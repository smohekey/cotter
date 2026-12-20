use cotter_codec::Codec;

#[allow(non_camel_case_types)]
#[derive(Codec)]
enum RawCollision {
    r#type(String),
    Type(u32),
}

fn main() {}
