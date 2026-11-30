fn main() -> Result<(), Box<dyn std::error::Error>> {
  tonic_prost_build::configure()
    .compile_protos(&["../../proto/health/v1/health.proto"], &["../../proto"])?;

  Ok(())
}
