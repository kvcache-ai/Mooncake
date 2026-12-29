fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-env-changed=MOONCAKE_ROOT_DIR");
    println!("cargo:rerun-if-env-changed=MOONCAKE_BUILD_DIR");

    println!("cargo:rerun-if-env-changed=CARGO_FEATURE_NOF_SPDK");
    println!("cargo:rerun-if-env-changed=PKG_CONFIG_PATH");
    println!("cargo:rerun-if-env-changed=MOONCAKE_SPDK_PREFIX");
    if std::env::var_os("CARGO_FEATURE_NOF_SPDK").is_some() {
        configure_nof_spdk()?;
    }

    Ok(())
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
