fn main() -> Result<(), Box<dyn std::error::Error>> {
    std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path().unwrap());
    let proto_dir = "../../proto";
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile(
            &[
                &format!("{proto_dir}/kv.proto"),
                &format!("{proto_dir}/lock.proto"),
            ],
            &[proto_dir],
        )?;
    println!("cargo:rerun-if-changed={proto_dir}");
    Ok(())
}
