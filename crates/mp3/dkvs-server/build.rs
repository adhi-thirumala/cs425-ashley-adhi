fn main() -> Result<(), Box<dyn std::error::Error>> {
  tonic_prost_build::configure()
    .build_client(false)
    .extern_path(".kv.v1", "::dkvs_client::kv")
    .compile_protos(
      &["../dkvs-client/kv/v1/kv.proto"],
      &["../dkvs-client/kv/v1"],
    )?;

  Ok(())
}
