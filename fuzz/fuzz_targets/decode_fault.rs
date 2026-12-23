#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
	if let Ok(fault) = cotter_codec::from_bytes::<cotter_rpc::Fault>(data) {
		let _ = cotter_rpc::decode_error::<cotter_rpc::Fault>(fault);
	}
});
