//! Generates messages, gRPC clients and gRPC servers from the pinned `.proto` files.
//!
//! Inputs, in import order:
//! - `rust/third_party/temporal-api`: the temporalio/api commit that go/go.mod's `go.temporal.io/api`
//!   was generated from (checked by `.github/scripts/check-api-pin.sh`)
//! - `go/proto/internal`: internal server protos
//! - `go/chasm/lib`: CHASM protos, whose imports are relative to `go/`
//!
//! protox compiles them in-process, so no protoc installation is involved.

use std::error::Error;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::{env, fs};

use heck::{ToSnakeCase, ToUpperCamelCase};
use prost_types::{DescriptorProto, FileDescriptorSet};

fn main() -> Result<(), Box<dyn Error>> {
    let repo = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?).join("../../..");
    let api = repo.join("rust/third_party/temporal-api");
    let internal = repo.join("go/proto/internal");
    let go = repo.join("go");

    let mut files = Vec::new();
    for (include, root) in [
        (&api, api.join("temporal")),
        (&internal, internal.join("temporal")),
        (&go, go.join("chasm/lib")),
    ] {
        let before = files.len();
        collect_protos(include, &root, &mut files)?;
        if files.len() == before {
            return Err(format!(
                "no .proto files in {}; run `git submodule update --init`",
                root.display()
            )
            .into());
        }
    }
    files.sort();

    let mut compiler = protox::Compiler::new([&api, &internal, &go])?;
    compiler.include_imports(true);
    compiler.open_files(&files)?;

    let out = PathBuf::from(env::var("OUT_DIR")?);
    // Encoded by protox rather than prost so that custom options (routing, API category, HTTP
    // annotations) survive.
    fs::write(
        out.join("descriptors.binpb"),
        compiler.encode_file_descriptor_set(),
    )?;

    compiler.include_source_info(true);
    let descriptors = compiler.file_descriptor_set();
    fs::write(out.join("message_registry.rs"), registry(&descriptors))?;

    let mut config = tonic_prost_build::Config::new();
    // Implements prost::Name, which packing and unpacking google.protobuf.Any needs.
    config.enable_type_names();
    config.type_name_domain(["."], "type.googleapis.com");

    tonic_prost_build::configure()
        // Deterministic encoding, like Go's `proto.MarshalOptions{Deterministic: true}`.
        .btree_map(".")
        .bytes(".")
        // Unported RPCs return UNIMPLEMENTED, like Go's Unimplemented*Server types.
        .generate_default_stubs(true)
        .include_file("includes.rs")
        .compile_fds_with_config(descriptors, config)?;
    Ok(())
}

/// Adds the import name of every `.proto` file below `dir`.
fn collect_protos(
    include: &Path,
    dir: &Path,
    files: &mut Vec<String>,
) -> Result<(), Box<dyn Error>> {
    for entry in fs::read_dir(dir).map_err(|err| format!("{}: {err}", dir.display()))? {
        let path = entry?.path();
        if path.is_dir() {
            collect_protos(include, &path, files)?;
        } else if path.extension().is_some_and(|ext| ext == "proto") {
            println!("cargo::rerun-if-changed={}", path.display());
            let name = path.strip_prefix(include)?;
            files.push(name.to_str().ok_or("non-UTF-8 path")?.to_owned());
        }
    }
    Ok(())
}

/// A table from full message name to a decode and re-encode function, used by the Go
/// compatibility test to cover every message type.
fn registry(descriptors: &FileDescriptorSet) -> String {
    let mut out = String::from("&[\n");
    for file in &descriptors.file {
        let package = file.package();
        if !package.starts_with("temporal.") {
            continue;
        }
        let module = package
            .split('.')
            .map(|part| part.to_snake_case())
            .collect::<Vec<_>>()
            .join("::");
        for message in &file.message_type {
            register(
                &mut out,
                package,
                &format!("temporal_proto::{module}"),
                message,
            );
        }
    }
    out.push(']');
    out
}

fn register(out: &mut String, scope: &str, module: &str, message: &DescriptorProto) {
    if message.options.as_ref().is_some_and(|o| o.map_entry()) {
        return;
    }
    let name = message.name();
    let full_name = format!("{scope}.{name}");
    let _ = writeln!(
        out,
        "    ({full_name:?}, round_trip::<{module}::{}>),",
        name.to_upper_camel_case()
    );
    let nested_module = format!("{module}::{}", name.to_snake_case());
    for nested in &message.nested_type {
        register(out, &full_name, &nested_module, nested);
    }
}
