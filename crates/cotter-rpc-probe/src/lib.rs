//! A compile probe for the direct runtime: this crate depends only on `cotter-rpc`.

use cotter_rpc::{Fault, rpc};

#[rpc]
pub trait Probe {
	async fn ping(&self) -> Result<u32, ProbeError>;
}

#[derive(Debug, cotter_rpc::Error)]
pub enum ProbeError {
	Refused,
	#[cotter(protocol)]
	Protocol(Fault),
}
