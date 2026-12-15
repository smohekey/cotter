//! Capability values: typing, fingerprints, and the generated client newtype.

use std::sync::Arc;

use cotter_rpc::{BoxFuture, Caller, Cap, CapInterface, Encoder, Fault, Proxy, rpc};

#[rpc]
trait Session {
	async fn ping(&self) -> Result<u32, Fault>;
}

#[rpc]
trait Other {
	async fn ping(&self) -> Result<u32, Fault>;
}

#[rpc]
trait Opener {
	async fn session(&self) -> Result<Cap<SessionClient>, Fault>;
}

#[rpc]
trait OtherOpener {
	async fn session(&self) -> Result<Cap<OtherClient>, Fault>;
}

#[test]
fn a_capability_interface_changes_the_containing_results_fingerprint() {
	use cotter_rpc::__private::cotter_codec::{Codec, fingerprint::Fingerprinter};

	let mut session = Fingerprinter::new();
	<CotterOpenerSessionResults as Codec>::fingerprint(&mut session);

	let mut other = Fingerprinter::new();
	<CotterOtherOpenerSessionResults as Codec>::fingerprint(&mut other);

	assert_ne!(session.finish(), other.finish());
}

#[test]
fn a_capability_field_mixes_its_interface_into_the_fingerprint() {
	use cotter_rpc::__private::cotter_codec::{Field, fingerprint::Fingerprinter};

	let mut session = Fingerprinter::new();
	<Cap<SessionClient> as Field>::fingerprint(&mut session);

	let mut other = Fingerprinter::new();
	<Cap<OtherClient> as Field>::fingerprint(&mut other);

	assert_ne!(session.finish(), other.finish());
}

#[test]
fn a_client_type_carries_its_interface_identity() {
	let session = <SessionClient as CapInterface>::cap_interface_id();
	assert_eq!(session, <SessionClient as CapInterface>::cap_interface_id());
	assert_ne!(session, <OtherClient as CapInterface>::cap_interface_id());
}

struct UnusedCaller;

impl Caller for UnusedCaller {
	fn call<'a>(
		&'a self,
		_target: u64,
		_interface: u64,
		_method: u16,
		_params: Encoder<'a>,
	) -> BoxFuture<'a, Result<cotter_rpc::CallReply, Fault>> {
		Box::pin(async { Err(Fault::internal("unused")) })
	}
}

#[test]
fn a_client_newtype_derefs_to_its_proxy() {
	let proxy = Proxy::new(Arc::new(UnusedCaller), 7);
	let client = SessionClient::new(proxy);
	assert_eq!(client.target(), 7);
}
