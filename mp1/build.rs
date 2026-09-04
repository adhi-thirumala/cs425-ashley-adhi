fn main() {
    // i wonder what compiler command does!
    capnpc::CompilerCommand::new()
        .file("query.capnp")
        .run()
        .expect("asdrf");
}
