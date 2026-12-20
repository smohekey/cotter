use std::process::ExitCode;

use crate::GreetApp;
use cotter::{ApplicationClient, Client};

impl ApplicationClient for GreetApp {
	async fn main(app: Client<Self>) -> ExitCode {
		let name = std::env::args().nth(1).unwrap_or_else(|| "world".to_owned());
		match app.greet(name).await {
			Ok(message) => {
				println!("{message}");
				ExitCode::SUCCESS
			}
			Err(error) => {
				eprintln!("greet failed: {error:?}");
				ExitCode::FAILURE
			}
		}
	}
}
