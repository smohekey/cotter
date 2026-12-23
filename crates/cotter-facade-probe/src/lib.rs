//! A compile probe for the facade: this crate depends only on `cotter`.

use cotter::rpc::Fault;

#[cotter::rpc]
pub trait Probe {
	async fn ping(&self) -> Result<u32, ProbeError>;
}

#[derive(Debug, cotter::rpc::Error)]
pub enum ProbeError {
	Refused,
	#[cotter(protocol)]
	Protocol(Fault),
}

#[cfg(test)]
mod tests {
	#[test]
	fn main_preserves_return_type_coercions() {
		#[cotter::main]
		async fn main() -> Result<(), Box<dyn std::error::Error>> {
			Err(Box::new(std::io::Error::other("entry error")))
		}

		assert_eq!(main().unwrap_err().to_string(), "entry error");
	}

	#[test]
	fn the_codec_is_available_in_tests() {
		assert_eq!(cotter_codec::fingerprint::SEED, 0xcbf2_9ce4_8422_2325,);
	}
}
