//! Compiles proto/canonical/v1/event.proto with prost and generates proto3-JSON (serde) impls
//! with pbjson. Requires `protoc` (pinned version: docs/dev-setup.md).

use std::{env, error::Error, fs, path::PathBuf};

fn main() -> Result<(), Box<dyn Error>> {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let proto_root = manifest_dir.join("../../proto").canonicalize()?;
    let proto = proto_root.join("canonical/v1/event.proto");
    let out_dir = PathBuf::from(env::var("OUT_DIR")?);
    let descriptor = out_dir.join("canonical_descriptor.bin");

    println!("cargo:rerun-if-changed={}", proto.display());

    prost_build::Config::new()
        .file_descriptor_set_path(&descriptor)
        // Disable prost's default google.protobuf -> prost_types mapping, then map well-known
        // types to pbjson_types (which have RFC 3339 JSON support for Timestamp).
        .compile_well_known_types()
        .extern_path(".google.protobuf", "::pbjson_types")
        .compile_protos(&[&proto], &[&proto_root])?;

    let descriptor_set = fs::read(&descriptor)?;
    pbjson_build::Builder::new()
        .register_descriptors(&descriptor_set)?
        .build(&[".canonical"])?;
    Ok(())
}
