fn main() -> Result<(), Box<dyn std::error::Error>> {
  tonic_prost_build::configure()
    .build_server(false)
    .bytes("PutRequest.value")
    .bytes("Entry.value")
    .compile_protos(&["../../../proto/kv/v1/kv.proto"], &["../../../proto"])?;

  Ok(())
}
