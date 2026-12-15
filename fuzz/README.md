# Fuzz targets

These targets use [`cargo-fuzz`](https://github.com/rust-fuzz/cargo-fuzz) and libFuzzer to feed
arbitrary bytes to the envelope and fault decoders:

- `decode_envelope` — `cotter_rpc::__private::decode_envelope`
- `decode_fault` — fault decoding followed by the error-boundary conversion

The directory is excluded from the workspace so normal `cargo build`/`cargo test` never needs the
nightly toolchain or libFuzzer. Run them manually with:

```sh
cargo +nightly fuzz run decode_envelope
cargo +nightly fuzz run decode_fault
```

The `proptest` suites in `crates/cotter-codec/tests/properties.rs` and
`crates/cotter-rpc/tests/properties.rs` cover the same decode paths in normal CI.
