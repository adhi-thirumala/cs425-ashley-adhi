fn main() {
    // i wonder what compiler command does!
    capnpc::CompilerCommand::new()
    .file("schema/query.capnp")
    .run().expect("asdrf");
}