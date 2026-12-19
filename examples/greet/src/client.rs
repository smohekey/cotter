use std::process::ExitCode;

use crate::{Greet, GreetApp};
use cotter::{ApplicationClient, ClientContext, SpawnPolicy};

impl ApplicationClient for GreetApp {
	async fn main(ctx: ClientContext<Self>) -> ExitCode {
		let app = ctx.client(SpawnPolicy::Auto);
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
