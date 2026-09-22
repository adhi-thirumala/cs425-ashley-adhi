fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_prost_build::compile_protos("health/v1/health.proto")?;

    Ok(())
}
