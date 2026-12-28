const SUPPORTED_KVCS_SDK_VERSIONS: &[&str] = &["0.6.0", "1.0.1-dev.g5ec3cda7"];
const DEFAULT_KVCS_SDK_ROOT: &str = "/opt/kvcs-sdk/latest";

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-env-changed=MOONCAKE_ROOT_DIR");
    println!("cargo:rerun-if-env-changed=MOONCAKE_BUILD_DIR");

    println!("cargo:rerun-if-env-changed=CARGO_FEATURE_KVCS_CAPI");
    println!("cargo:rerun-if-env-changed=KVCS_SDK_ROOT");
    println!("cargo:rerun-if-env-changed=KVCS_SDK_USE_MOCK");
    println!("cargo:rerun-if-env-changed=CARGO_FEATURE_HF3FS_KVCACHE");
    println!("cargo:rerun-if-env-changed=HF3FS_KVCACHE_INCLUDE");
    println!("cargo:rerun-if-env-changed=HF3FS_KVCACHE_LIB_DIR");
    println!("cargo:rerun-if-env-changed=CARGO_CFG_TARGET_OS");
    println!("cargo:rerun-if-env-changed=CARGO_CFG_TARGET_ENV");
    println!("cargo:rerun-if-env-changed=CARGO_CFG_TARGET_ARCH");
    println!("cargo:rerun-if-env-changed=CARGO_FEATURE_NOF_SPDK");
    println!("cargo:rerun-if-env-changed=PKG_CONFIG_PATH");
    println!("cargo:rerun-if-env-changed=MOONCAKE_SPDK_PREFIX");
    if std::env::var_os("CARGO_FEATURE_KVCS_CAPI").is_some() {
        configure_kvcs_capi()?;
    }
    if std::env::var_os("CARGO_FEATURE_HF3FS_KVCACHE").is_some() {
        configure_hf3fs_kvcache()?;
    }
    if std::env::var_os("CARGO_FEATURE_NOF_SPDK").is_some() {
        configure_nof_spdk()?;
    }

    Ok(())
}

fn configure_kvcs_capi() -> Result<(), Box<dyn std::error::Error>> {
    let target_os = cargo_target_value("CARGO_CFG_TARGET_OS")?;
    let target_env = cargo_target_value("CARGO_CFG_TARGET_ENV")?;
    if target_os != "linux" || target_env != "gnu" {
        return Err(
            format!("KVCS SDK requires a Linux GNU target; got {target_os}-{target_env}").into(),
        );
    }
    let target_arch = cargo_target_value("CARGO_CFG_TARGET_ARCH")?;
    let expected_sdk_arch = match target_arch.as_str() {
        "x86_64" => "x86_64",
        "aarch64" => "aarch64",
        _ => {
            return Err(
                format!("KVCS SDK supports only x86_64 and aarch64; got {target_arch}").into(),
            )
        }
    };

    let root = std::env::var_os("KVCS_SDK_ROOT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::path::PathBuf::from(DEFAULT_KVCS_SDK_ROOT));
    let package_metadata = root.join("COMMIT_ID");
    let package_metadata_text = std::fs::read_to_string(&package_metadata).map_err(|error| {
        format!(
            "cannot read KVCS SDK package metadata {}: {error}; KVCS_SDK_ROOT must name the extracted SDK root",
            package_metadata.display()
        )
    })?;
    let version = package_metadata_value(&package_metadata_text, "version").ok_or_else(|| {
        format!(
            "KVCS SDK package metadata {} has no version entry",
            package_metadata.display()
        )
    })?;
    if !SUPPORTED_KVCS_SDK_VERSIONS.contains(&version) {
        return Err(format!(
            "unsupported KVCS SDK version {version}; this adapter requires {SUPPORTED_KVCS_SDK_VERSIONS:?}"
        )
        .into());
    }
    let sdk_arch = package_metadata_value(&package_metadata_text, "arch").ok_or_else(|| {
        format!(
            "KVCS SDK package metadata {} has no arch entry",
            package_metadata.display()
        )
    })?;
    if sdk_arch != expected_sdk_arch {
        return Err(format!(
            "KVCS SDK architecture {sdk_arch} does not match Cargo target architecture {target_arch}"
        )
        .into());
    }

    let use_mock = match std::env::var("KVCS_SDK_USE_MOCK") {
        Err(std::env::VarError::NotPresent) => false,
        Ok(value) if value == "0" => false,
        Ok(value) if value == "1" => true,
        Ok(value) => return Err(format!("KVCS_SDK_USE_MOCK must be 0 or 1, got {value:?}").into()),
        Err(error) => return Err(format!("cannot read KVCS_SDK_USE_MOCK: {error}").into()),
    };
    let header = root.join("C/include/kvcs_capi.h");
    let rust_ffi = root.join("rust/src/ffi.rs");
    let lib_dir = if use_mock {
        root.join("mock/lib")
    } else {
        root.join("lib")
    };
    if !header.is_file() {
        return Err(format!(
            "KVCS SDK C ABI header does not exist: {}; set KVCS_SDK_ROOT to an extracted SDK root",
            header.display()
        )
        .into());
    }
    if !rust_ffi.is_file() {
        return Err(format!(
            "KVCS SDK Rust ABI definitions do not exist: {}; set KVCS_SDK_ROOT to the complete extracted SDK root",
            rust_ffi.display()
        )
        .into());
    }
    let link_name = if use_mock { "kvcsmock" } else { "kvcs" };
    let shared_library = lib_dir.join(format!("lib{link_name}.so"));
    if !shared_library.is_file() {
        return Err(format!(
            "KVCS SDK shared library was not found under {}; expected lib{link_name}.so",
            lib_dir.display(),
        )
        .into());
    }
    println!("cargo:rerun-if-changed={}", package_metadata.display());
    println!("cargo:rerun-if-changed={}", header.display());
    println!("cargo:rerun-if-changed={}", rust_ffi.display());
    println!("cargo:rerun-if-changed={}", shared_library.display());
    let ffi_source = std::fs::read_to_string(&rust_ffi)?;
    let ffi_source = ffi_source
        .strip_prefix("#![allow(non_camel_case_types)]\n")
        .ok_or("KVCS SDK Rust ABI definitions have an unexpected preamble")?;
    let generated_ffi =
        std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap()).join("kvcs_sdk_ffi.rs");
    std::fs::write(&generated_ffi, ffi_source)?;
    println!(
        "cargo:rustc-env=KVCS_SDK_RUST_FFI={}",
        generated_ffi.display()
    );
    println!("cargo:rustc-link-search=native={}", lib_dir.display());
    println!("cargo:rustc-link-lib=dylib={link_name}");
    Ok(())
}

fn cargo_target_value(name: &str) -> Result<String, Box<dyn std::error::Error>> {
    std::env::var(name).map_err(|error| format!("Cargo did not provide {name}: {error}").into())
}

fn package_metadata_value<'a>(metadata: &'a str, key: &str) -> Option<&'a str> {
    metadata.lines().find_map(|line| {
        let (candidate, value) = line.split_once('=')?;
        (candidate == key).then_some(value)
    })
}

fn configure_nof_spdk() -> Result<(), Box<dyn std::error::Error>> {
    let source = std::path::PathBuf::from("src/client/cold_tier/nof/extent_store/nof_spdk_shim.c");
    println!("cargo:rerun-if-changed={}", source.display());
    let out_dir = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    let object = out_dir.join("nof_spdk_shim.o");
    let archive = out_dir.join("libmooncake_nof_spdk_shim.a");
    let cflags = pkg_config_words(&["--cflags", "spdk_nvme", "spdk_env_dpdk", "spdk_syslibs"])?;
    let libs = pkg_config_words(&[
        "--libs",
        "--static",
        "spdk_nvme",
        "spdk_env_dpdk",
        "spdk_syslibs",
    ])?;

    let mut cc = std::process::Command::new("cc");
    cc.arg("-std=c11")
        .arg("-fPIC")
        .arg("-O2")
        .arg("-c")
        .arg(&source)
        .arg("-o")
        .arg(&object);
    for flag in &cflags {
        cc.arg(flag);
    }
    run_build_command(cc, "compile NoF SPDK shim")?;

    let mut ar = std::process::Command::new("ar");
    ar.arg("crs").arg(&archive).arg(&object);
    run_build_command(ar, "archive NoF SPDK shim")?;

    println!("cargo:rustc-link-search=native={}", out_dir.display());
    println!("cargo:rustc-link-lib=static=mooncake_nof_spdk_shim");
    if libs.iter().any(|flag| flag == "-lspdk_rdma") {
        // SPDK 23.01's pkg-config files omit these private dependencies.
        println!("cargo:rustc-link-lib=ibverbs");
        println!("cargo:rustc-link-lib=rdmacm");
    }
    for token in libs {
        if let Some(path) = token.strip_prefix("-L") {
            println!("cargo:rustc-link-search=native={path}");
        } else if let Some(lib) = token.strip_prefix("-l") {
            if lib.starts_with("spdk_") || lib.starts_with("rte_") {
                // SPDK/DPDK register transports and allocators in constructors.
                // Bundle the archives into the rlib so downstream cdylibs retain
                // those constructors and do not drop DPDK through --as-needed.
                if matches!(lib, "spdk_nvme" | "spdk_sock_posix" | "rte_mempool_ring") {
                    println!("cargo:rustc-link-lib=static:+whole-archive={lib}");
                } else {
                    println!("cargo:rustc-link-lib=static={lib}");
                }
            } else {
                println!("cargo:rustc-link-lib={lib}");
            }
        } else if token == "-pthread" {
            println!("cargo:rustc-link-arg=-pthread");
        } else if let Some(arg) = token.strip_prefix("-Wl,") {
            println!("cargo:rustc-link-arg=-Wl,{arg}");
        }
    }
    Ok(())
}

fn pkg_config_words(args: &[&str]) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let output = std::process::Command::new("pkg-config")
        .args(args)
        .output()?;
    if !output.status.success() {
        return Err(format!(
            "pkg-config {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(String::from_utf8(output.stdout)?
        .split_whitespace()
        .map(str::to_string)
        .collect())
}

fn run_build_command(
    mut command: std::process::Command,
    action: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let output = command.output()?;
    if output.status.success() {
        return Ok(());
    }
    Err(format!(
        "failed to {action}: status={:?}\nstdout={}\nstderr={}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
    .into())
}

fn configure_hf3fs_kvcache() -> Result<(), Box<dyn std::error::Error>> {
    let include = std::env::var("HF3FS_KVCACHE_INCLUDE").map_err(|_| {
        "HF3FS_KVCACHE_INCLUDE must point at the directory containing KvCacheLib.h"
    })?;
    let lib_dir = std::env::var("HF3FS_KVCACHE_LIB_DIR").map_err(|_| {
        "HF3FS_KVCACHE_LIB_DIR must point at the directory containing libhf3fs_kvcache.so"
    })?;
    let header = std::path::PathBuf::from(&include).join("KvCacheLib.h");
    let library = std::path::PathBuf::from(&lib_dir).join("libhf3fs_kvcache.so");
    if !header.is_file() || !library.is_file() {
        return Err(format!(
            "3FS KVCache SDK files are missing: header {} library {}",
            header.display(),
            library.display()
        )
        .into());
    }
    let source = std::path::PathBuf::from(
        "src/client/cold_tier/dfs/hf3fs_kvcache/hf3fs_kvcache_shim.cc",
    );
    let out_dir = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    let object = out_dir.join("hf3fs_kvcache_shim.o");
    let archive = out_dir.join("libmooncake_hf3fs_kvcache_shim.a");
    println!("cargo:rerun-if-changed={}", header.display());
    println!("cargo:rerun-if-changed={}", library.display());
    println!("cargo:rerun-if-changed={}", source.display());
    let status = std::process::Command::new("c++")
        .arg("-std=c++20")
        .arg("-fPIC")
        .arg("-O2")
        .arg("-c")
        .arg(&source)
        .arg("-o")
        .arg(&object)
        .arg(format!("-I{include}"))
        .status()?;
    if !status.success() {
        return Err("failed to compile the 3FS KVCache shim".into());
    }
    let status = std::process::Command::new("ar")
        .arg("crs")
        .arg(&archive)
        .arg(&object)
        .status()?;
    if !status.success() {
        return Err("failed to archive the 3FS KVCache shim".into());
    }
    println!("cargo:rustc-link-search=native={}", out_dir.display());
    println!("cargo:rustc-link-lib=static=mooncake_hf3fs_kvcache_shim");
    println!("cargo:rustc-link-search=native={lib_dir}");
    println!("cargo:rustc-link-lib=dylib=hf3fs_kvcache");
    println!("cargo:rustc-link-lib=dylib=stdc++");
    Ok(())
}
