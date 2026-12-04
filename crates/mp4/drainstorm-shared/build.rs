fn main() -> Result<(), Box<dyn std::error::Error>> {
  tonic_prost_build::configure().compile_protos(
    &[
      "../../../proto/drainstorm/v1/common.proto",
      "../../../proto/drainstorm/v1/eye.proto",
      "../../../proto/drainstorm/v1/cell.proto",
      "../../../proto/drainstorm/v1/drop.proto",
    ],
    &["../../../proto"],
  )?;

  Ok(())
}
