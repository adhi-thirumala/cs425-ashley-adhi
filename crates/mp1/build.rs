fn main() -> Result<(), Box<dyn std::error::Error>> {
  tonic_prost_build::configure()
    .bytes("QueryResponse.result")
    .compile_protos(&["../../proto/dgrep/query.proto"], &["../../proto"])?;

  Ok(())
}
