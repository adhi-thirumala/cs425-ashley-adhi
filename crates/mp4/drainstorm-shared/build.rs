fn main() -> Result<(), Box<dyn std::error::Error>> {
  // protos live outside this crate, so cargo won't notice edits to them on its own
  println!("cargo:rerun-if-changed=../../../proto/drainstorm");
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
