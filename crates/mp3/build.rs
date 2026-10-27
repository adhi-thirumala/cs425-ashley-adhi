fn main() -> Result<(), Box<dyn std::error::Error>> {
  tonic_prost_build::compile_protos("kv/v1/kv.proto")?;

  Ok(())
}
