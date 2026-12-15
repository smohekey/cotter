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
	fn the_codec_is_available_in_tests() {
		assert_eq!(cotter_codec::fingerprint::SEED, 0xcbf2_9ce4_8422_2325,);
	}
}
