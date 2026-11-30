fn main() -> Result<(), Box<dyn std::error::Error>> {
  // messages + client stub only; dkvs-server generates the server trait against these types
  tonic_prost_build::configure()
    .build_server(false)
    .bytes("PutRequest.value")
    .bytes("Entry.value")
    .compile_protos(&["kv/v1/kv.proto"], &["kv/v1"])?;

  Ok(())
}
