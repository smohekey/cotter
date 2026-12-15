fn main() {
	eprintln!("refusing to serve: broken daemon probe");
	std::process::exit(2);
}
