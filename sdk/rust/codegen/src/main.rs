use std::{error::Error, fs, path::Path};

fn main() -> Result<(), Box<dyn Error>> {
    let sdk = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let api = sdk.join("../../api");
    let output = sdk.join("src/generated");
    let protos = [
        "access/v1/access.proto",
        "execution/v1/execution.proto",
        "execution/v1/workload_assignment.proto",
        "gateway/v1/gateway.proto",
        "inbox/v1/inbox.proto",
        "workspace/v1/workspace.proto",
        "workspace/v1/create_policy.proto",
    ]
    .map(|proto| api.join(proto));

    fs::create_dir_all(&output)?;
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    // Preserve the public traits after adding repeated NamespaceAdmission messages.
    config.message_attribute(".access.v1.GetCallerResponse", "#[derive(Eq, Hash)]");
    tonic_prost_build::configure()
        .build_server(false)
        .out_dir(output)
        .include_file("mod.rs")
        .emit_rerun_if_changed(false)
        .compile_with_config(config, &protos, &[api, protoc_bin_vendored::include_path()?])?;
    Ok(())
}
