fn main() -> Result<(), Box<dyn std::error::Error>> {
  // protos live outside this crate, so cargo won't notice edits to them on its own
  println!("cargo:rerun-if-changed=../../../proto/drainstorm");
  tonic_prost_build::configure()
    // every bytes field on the per-tuple path is a reference-counted `Bytes`: decoding slices
    // the received buffer instead of copying, and cloning (to keep a tuple for resending) is a
    // reference count, not an allocation
    .bytes(".drainstorm.v1.Tuple")
    .bytes(".drainstorm.v1.Ack")
    .bytes(".drainstorm.v1.FromDrop")
    .bytes(".drainstorm.v1.ProcessRequest")
    .bytes(".drainstorm.v1.PackedToDrop")
    .bytes(".drainstorm.v1.SourceBatch")
    .compile_protos(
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
