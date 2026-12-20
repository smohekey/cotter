mod model {
    use cotter_codec::Codec;

    #[derive(Codec)]
    pub struct Message {
        hidden: u32,
        pub shown: u32,
    }
}

fn main() {
    let _ = |view: &<model::Message as cotter_codec::__private::pipeline::Pipeline>::View| {
        let _ = view.hidden;
    };
}
