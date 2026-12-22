use std::env;
use std::error::Error;
use std::path;

fn main() -> Result<(), Box<dyn Error>> {
    const PROTO_ENV: &str = "CARGOWATCH_INGEST_PROTO";
    let source = env::var_os(PROTO_ENV)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| format!("{PROTO_ENV} must point to ingest.proto"))?;
    let proto_file = path::absolute(source)?;
    let include_dir = proto_file
        .parent()
        .ok_or_else(|| format!("{PROTO_ENV} must point to a file"))?;

    cargo_build::rerun_if_env_changed(PROTO_ENV);
    cargo_build::rerun_if_changed([&proto_file]);

    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.bytes([".cargowatch.ingest.v1.Batch.payload"]);
    config.type_attribute(
        ".cargowatch.ingest.v1.AcceptedBatch",
        "#[allow(dead_code, reason = \"JetStream envelope used only by the backend\")]",
    );
    tonic_prost_build::configure()
        .server_mod_attribute(
            ".",
            "#[cfg(test)]
             #[expect(clippy::default_trait_access, clippy::too_many_lines,
                      reason = \"tonic generates the test server and its routing\")]",
        )
        .compile_with_config(config, &[proto_file.as_path()], &[include_dir])?;

    Ok(())
}
