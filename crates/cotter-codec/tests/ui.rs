//! Compile-time failures that cannot be checked by calling `expand` directly.
//!
//! Expected diagnostics are compiler-version sensitive. Refresh them with:
//! `TRYBUILD=overwrite cargo test -p cotter-codec --test ui`.

#[test]
fn compile_failures() {
	let cases = trybuild::TestCases::new();
	cases.compile_fail("tests/ui/*.rs");
}
