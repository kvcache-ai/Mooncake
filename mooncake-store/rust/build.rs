// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Everything below is used only by the `link` build path (see the two cfg'd
// main()s). Scope the allowances to non-`link` builds, where the helpers/imports
// are unused, so the `link` build keeps normal warning hygiene.
#![cfg_attr(not(feature = "link"), allow(dead_code, unused_imports))]

use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

fn push_existing_dir(search_dirs: &mut Vec<PathBuf>, dir: PathBuf) {
    if dir.is_dir() && !search_dirs.iter().any(|existing| existing == &dir) {
        search_dirs.push(dir);
    }
}

fn push_env_paths(search_dirs: &mut Vec<PathBuf>, name: &str) {
    if let Some(value) = env::var_os(name) {
        for dir in env::split_paths(&value) {
            push_existing_dir(search_dirs, dir);
        }
    }
}

fn push_cmake_prefix_lib_dirs(search_dirs: &mut Vec<PathBuf>, prefix: PathBuf) {
    push_existing_dir(search_dirs, prefix.join("lib"));
    push_existing_dir(search_dirs, prefix.join("lib64"));
}

fn push_cmake_prefix_paths(search_dirs: &mut Vec<PathBuf>, value: &str) {
    for prefix in value.split(';').filter(|prefix| !prefix.is_empty()) {
        push_cmake_prefix_lib_dirs(search_dirs, PathBuf::from(prefix));
    }
}

fn push_cmake_cache_library_dirs(search_dirs: &mut Vec<PathBuf>, build_dir: &PathBuf) {
    let cache_path = build_dir.join("CMakeCache.txt");
    let Ok(cache) = fs::read_to_string(cache_path) else {
        return;
    };

    for line in cache.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };

        if key == "CMAKE_PREFIX_PATH:PATH" {
            push_cmake_prefix_paths(search_dirs, value);
            continue;
        }

        if key.ends_with("_DIR:PATH") {
            let package_dir = PathBuf::from(value);
            if package_dir.parent().and_then(|dir| dir.file_name())
                == Some(std::ffi::OsStr::new("cmake"))
            {
                if let Some(lib_dir) = package_dir.ancestors().nth(2) {
                    push_existing_dir(search_dirs, lib_dir.to_path_buf());
                }
            }
            continue;
        }

        if key.ends_with("_LIBRARY:FILEPATH") || key.ends_with("_LIBRARIES:FILEPATH") {
            let library_path = PathBuf::from(value);
            if let Some(parent) = library_path.parent() {
                push_existing_dir(search_dirs, parent.to_path_buf());
            }
        }
    }
}

fn has_library(search_dirs: &[PathBuf], candidates: &[&str]) -> bool {
    search_dirs.iter().any(|dir| {
        candidates.iter().any(|candidate| {
            ["a", "so", "dylib"]
                .into_iter()
                .map(|ext| dir.join(format!("lib{candidate}.{ext}")))
                .any(|path| path.exists())
        })
    })
}

fn oss_adapter_enabled(build_dir: &std::path::Path) -> Option<bool> {
    let cache_path = build_dir.join("CMakeCache.txt");
    println!("cargo:rerun-if-changed={}", cache_path.display());
    fs::read_to_string(cache_path)
        .ok()?
        .lines()
        .find_map(|line| {
            line.strip_prefix("MOONCAKE_OSS_ADAPTER_ENABLED:INTERNAL=")
                .and_then(|value| match value {
                    "TRUE" => Some(true),
                    "FALSE" => Some(false),
                    _ => None,
                })
        })
}

fn emit_link_searches(search_dirs: &[PathBuf]) {
    for dir in search_dirs {
        println!("cargo:rustc-link-search=native={}", dir.display());
    }
}

fn emit_runtime_rpaths(search_dirs: &[PathBuf]) {
    for dir in search_dirs {
        let dir_str = dir.display();
        // Use rustc-link-arg (not -tests) so that the rpath is also applied
        // to the lib-test binary produced by `cargo test` for #[cfg(test)]
        // modules inside src/lib.rs.
        println!("cargo:rustc-link-arg=-Wl,-rpath,{dir_str}");
    }
}

fn compiler_candidates() -> Vec<String> {
    let mut tools = Vec::new();

    for env_var in ["CC", "CXX"] {
        if let Ok(value) = env::var(env_var) {
            let tool = value.trim();
            if !tool.is_empty() && !tools.iter().any(|existing| existing == tool) {
                tools.push(tool.to_string());
            }
        }
    }

    for tool in ["gcc", "cc", "clang", "c++"] {
        if !tools.iter().any(|existing| existing == tool) {
            tools.push(tool.to_string());
        }
    }

    tools
}

fn compiler_runtime_library(file_name: &str) -> Option<PathBuf> {
    for tool in compiler_candidates() {
        let output = Command::new(&tool)
            .arg(format!("-print-file-name={file_name}"))
            .output()
            .ok()?;

        if !output.status.success() {
            continue;
        }

        let path = String::from_utf8(output.stdout).ok()?;
        let path = PathBuf::from(path.trim());
        if path.as_os_str().is_empty() || path == PathBuf::from(file_name) || !path.exists() {
            continue;
        }

        return Some(path);
    }

    None
}

fn add_compiler_runtime_search_dir(search_dirs: &mut Vec<PathBuf>, file_name: &str) -> bool {
    let Some(path) = compiler_runtime_library(file_name) else {
        return false;
    };

    if let Some(parent) = path.parent() {
        push_existing_dir(search_dirs, parent.to_path_buf());
        return true;
    }

    false
}

// A pure `dlopen` build uses committed, pre-generated bindings
// (src/generated/ffi_dlopen_bindings.rs), so build.rs has nothing to do. Also
// covers the no-feature case (lib.rs emits a compile_error! there).
#[cfg(not(feature = "link"))]
fn main() {}

#[cfg(feature = "link")]
fn main() {
    // -----------------------------------------------------------------------
    // Library search path
    //
    // When built via CMake (WITH_STORE_RUST=ON) the CMakeLists.txt injects
    // MOONCAKE_STORE_LIB_DIR pointing at the directory that contains
    // libmooncake_store.a/.so.  When cargo is invoked standalone the caller
    // should set the variable manually or rely on the default convention of a
    // sibling `build/` directory produced by a top-level CMake configure.
    // -----------------------------------------------------------------------
    let lib_dir = env::var("MOONCAKE_STORE_LIB_DIR")
        .unwrap_or_else(|_| "../../build/mooncake-store/src".to_string());

    println!("cargo:rustc-link-search=native={lib_dir}");

    // mooncake_store depends on libasio.so (shared) built in mooncake-common.
    let lib_path = PathBuf::from(&lib_dir);
    // Prefer the supplied build root for sibling native libraries. Keep the
    // conventional layout inference for standalone callers without it.
    let build_dir = env::var_os("MOONCAKE_BUILD_DIR")
        .map(PathBuf::from)
        .or_else(|| lib_path.ancestors().nth(2).map(PathBuf::from))
        .unwrap_or_else(|| {
            println!("cargo:warning=MOONCAKE_STORE_LIB_DIR='{lib_dir}' does not have enough parent directories; using current directory");
            PathBuf::from(".")
        });
    println!(
        "cargo:rustc-link-search=native={}",
        build_dir.join("mooncake-common").display()
    );
    // mooncake_common static library lives in the src/ subdirectory.
    println!(
        "cargo:rustc-link-search=native={}",
        build_dir.join("mooncake-common/src").display()
    );

    // transfer_engine is built in a sibling directory.
    println!(
        "cargo:rustc-link-search=native={}",
        build_dir.join("mooncake-transfer-engine/src").display()
    );

    // common/base library (contains mooncake::Status etc.)
    println!(
        "cargo:rustc-link-search=native={}",
        build_dir
            .join("mooncake-transfer-engine/src/common/base")
            .display()
    );

    // CUDA runtime libraries (needed by transfer_engine RDMA transport).
    let cuda_home = env::var("CUDA_HOME")
        .or_else(|_| env::var("CUDA_PATH"))
        .unwrap_or_else(|_| "/usr/local/cuda".to_string());
    println!(
        "cargo:rustc-link-search=native={}/targets/x86_64-linux/lib",
        cuda_home
    );

    // cachelib_memory_allocator is a static library built alongside mooncake_store.
    println!(
        "cargo:rustc-link-search=native={}",
        build_dir
            .join("mooncake-store/src/cachelib_memory_allocator")
            .display()
    );

    // LocalSsdManager is built as a separate static library.
    println!(
        "cargo:rustc-link-search=native={}",
        lib_path.join("local_ssd").display()
    );

    // Master RPC uses brpc-fast + static bRPC archives under build/_deps/.
    println!(
        "cargo:rustc-link-search=native={}",
        build_dir.join("_deps/brpc_fast-build").display()
    );
    println!(
        "cargo:rustc-link-search=native={}",
        build_dir.join("_deps/brpc-build/output/lib").display()
    );

    println!("cargo:rustc-link-lib=mooncake_store");
    println!("cargo:rustc-link-lib=mooncake_store_master_proto");
    println!("cargo:rustc-link-lib=brpc_fast");
    println!("cargo:rustc-link-lib=brpc");
    println!("cargo:rustc-link-lib=mooncake_local_ssd");

    // Dependencies of mooncake_store that must be satisfied at link time.
    // The list mirrors what mooncake-store/src/CMakeLists.txt links against.
    println!("cargo:rustc-link-lib=transfer_engine");
    println!("cargo:rustc-link-lib=mooncake_common"); // Environ and other common utilities
    println!("cargo:rustc-link-lib=base"); // mooncake::Status etc.
    println!("cargo:rustc-link-lib=asio"); // shared library built by mooncake-common
    println!("cargo:rustc-link-lib=jsoncpp"); // transfer_engine dependency
    println!("cargo:rustc-link-lib=cachelib_memory_allocator"); // static
    println!("cargo:rustc-link-lib=stdc++");
    println!("cargo:rustc-link-lib=glog");
    println!("cargo:rustc-link-lib=gflags");
    println!("cargo:rustc-link-lib=numa"); // NUMA binding
    println!("cargo:rustc-link-lib=curl"); // HTTP metadata plugin
    println!("cargo:rustc-link-lib=ibverbs"); // RDMA transport
    println!("cargo:rustc-link-lib=yaml-cpp"); // tenant quota policy connector
    println!("cargo:rustc-link-lib=pthread");
    println!("cargo:rustc-link-lib=xxhash");

    // -----------------------------------------------------------------------
    // Header path for bindgen
    // -----------------------------------------------------------------------
    let manifest_dir =
        PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("missing CARGO_MANIFEST_DIR"));
    let mut search_dirs = Vec::new();

    let explicit_lib_dir = env::var("MOONCAKE_STORE_LIB_DIR").ok().map(PathBuf::from);
    if let Some(dir) = explicit_lib_dir.clone() {
        push_existing_dir(&mut search_dirs, dir);
    }

    if let Ok(build_dir) = env::var("MOONCAKE_BUILD_DIR") {
        let build_dir = PathBuf::from(build_dir);
        push_cmake_cache_library_dirs(&mut search_dirs, &build_dir);
        for dir in [
            build_dir.join("mooncake-store/src"),
            build_dir.join("mooncake-store/src/local_ssd"),
            build_dir.join("mooncake-store/src/cachelib_memory_allocator"),
            build_dir.join("_deps/brpc_fast-build"),
            build_dir.join("_deps/brpc-build/output/lib"),
            build_dir.join("mooncake-transfer-engine/src"),
            build_dir.join("mooncake-transfer-engine/src/common/base"),
            build_dir.join("mooncake-asio"),
            build_dir.join("mooncake-common/etcd"),
        ] {
            push_existing_dir(&mut search_dirs, dir);
        }
    }

    let default_build_dir = manifest_dir.join("../../build");
    push_cmake_cache_library_dirs(&mut search_dirs, &default_build_dir);
    for dir in [
        default_build_dir.join("mooncake-store/src"),
        default_build_dir.join("mooncake-store/src/local_ssd"),
        default_build_dir.join("mooncake-store/src/cachelib_memory_allocator"),
        default_build_dir.join("_deps/brpc_fast-build"),
        default_build_dir.join("_deps/brpc-build/output/lib"),
        default_build_dir.join("mooncake-transfer-engine/src"),
        default_build_dir.join("mooncake-transfer-engine/src/common/base"),
        default_build_dir.join("mooncake-asio"),
        default_build_dir.join("mooncake-common"),
        default_build_dir.join("mooncake-common/etcd"),
        PathBuf::from("/usr/local/lib"),
        PathBuf::from("/usr/lib/x86_64-linux-gnu"),
        PathBuf::from("/lib/x86_64-linux-gnu"),
    ] {
        push_existing_dir(&mut search_dirs, dir);
    }

    if let Ok(cmake_prefix_path) = env::var("CMAKE_PREFIX_PATH") {
        push_cmake_prefix_paths(&mut search_dirs, &cmake_prefix_path);
    }

    push_env_paths(&mut search_dirs, "LD_LIBRARY_PATH");
    push_env_paths(&mut search_dirs, "LIBRARY_PATH");

    // Only link the AddressSanitizer runtime when explicitly requested via
    // MOONCAKE_LINK_ASAN. Linking libasan whenever the toolchain merely *ships*
    // it (gcc always does) pulls the ASan runtime into an otherwise
    // non-sanitized build, even though a Release Mooncake has no `__asan_*`
    // symbols. Any consumer that `dlopen()`s the resulting library then aborts
    // at load with "ASan runtime does not come first in the initial library
    // list", since a late-loaded plugin can never be first. Default to NOT
    // linking it; sanitized builds opt in with `MOONCAKE_LINK_ASAN=1` (and run
    // with `LD_PRELOAD=$(gcc -print-file-name=libasan.so)`).
    let want_asan = env::var("MOONCAKE_LINK_ASAN")
        .map(|value| {
            !matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "" | "0" | "false" | "off" | "no"
            )
        })
        .unwrap_or(false);
    let has_asan_runtime = if want_asan {
        let asan_runtime_so = compiler_runtime_library("libasan.so");
        if let Some(path) = asan_runtime_so.as_ref() {
            if let Some(parent) = path.parent() {
                push_existing_dir(&mut search_dirs, parent.to_path_buf());
            }
        }
        asan_runtime_so.is_some() || add_compiler_runtime_search_dir(&mut search_dirs, "libasan.a")
    } else {
        false
    };
    let has_gcov_runtime = add_compiler_runtime_search_dir(&mut search_dirs, "libgcov.a")
        || add_compiler_runtime_search_dir(&mut search_dirs, "libgcov.so");

    emit_link_searches(&search_dirs);
    emit_runtime_rpaths(&search_dirs);

    if want_asan && (has_asan_runtime || has_library(&search_dirs, &["asan"])) {
        println!("cargo:rustc-link-lib=asan");
    }

    for library in [
        "mooncake_store",
        "mooncake_store_master_proto",
        "brpc_fast",
        "brpc",
        "mooncake_local_ssd",
        "cachelib_memory_allocator",
        "transfer_engine",
        "base",
        "asio",
        "stdc++",
        "glog",
        "gflags",
        "ssl",
        "crypto",
        "z",
        "pthread",
        "rt",
        "dl",
        "xxhash",
        "numa",
        "ibverbs",
        "jsoncpp",
        "yaml-cpp",
        "zstd",
        "m",
    ] {
        println!("cargo:rustc-link-lib={library}");
    }

    // Protobuf v22+ requires transitive Abseil libraries; discover them via
    // pkg-config when available, otherwise fall back to bare -lprotobuf.
    let mut emitted_protobuf = false;
    if let Ok(output) = Command::new("pkg-config").args(["--libs", "protobuf"]).output() {
        if output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            for token in stdout.split_whitespace() {
                if let Some(dir) = token.strip_prefix("-L") {
                    if !dir.is_empty() {
                        println!("cargo:rustc-link-search=native={dir}");
                    }
                } else if let Some(lib) = token.strip_prefix("-l") {
                    if !lib.is_empty() {
                        println!("cargo:rustc-link-lib={lib}");
                        if lib == "protobuf" {
                            emitted_protobuf = true;
                        }
                    }
                }
            }
        }
    }
    if !emitted_protobuf {
        println!("cargo:rustc-link-lib=protobuf");
    }

    for (link_name, candidates) in [
        ("etcd_wrapper", &["etcd_wrapper"] as &[&str]),
        ("hiredis", &["hiredis"]),
        ("curl", &["curl"]),
        ("cuda", &["cuda"]),
        ("cudart", &["cudart"]),
        ("mlx5", &["mlx5"]), // IBGDA device transport (mlx5 DevX) pulled into transfer_engine, CUDA-only
        ("uring", &["uring"]),
        ("zmq", &["zmq"]),
    ] {
        if has_library(&search_dirs, candidates) {
            println!("cargo:rustc-link-lib={link_name}");
        }
    }

    // Static C++ dependencies do not propagate from CMake into Cargo. Honor
    // CMake's actual OSS state; installed libraries without a build cache use
    // the same library-discovery fallback as the other optional dependencies.
    let oss_build_dir = env::var_os("MOONCAKE_BUILD_DIR")
        .map(PathBuf::from)
        .unwrap_or(build_dir);
    if oss_adapter_enabled(&oss_build_dir).unwrap_or_else(|| has_library(&search_dirs, &["crypto"]))
    {
        println!("cargo:rustc-link-lib=crypto");
    }

    if has_gcov_runtime || has_library(&search_dirs, &["gcov"]) {
        println!("cargo:rustc-link-lib=gcov");
    }

    let include_dir =
        env::var("MOONCAKE_STORE_INCLUDE_DIR").unwrap_or_else(|_| "../include".to_string());

    let header = format!("{include_dir}/store_c.h");

    println!("cargo:rerun-if-changed={header}");
    println!("cargo:rerun-if-env-changed=MOONCAKE_BUILD_DIR");
    println!("cargo:rerun-if-env-changed=MOONCAKE_STORE_LIB_DIR");
    println!("cargo:rerun-if-env-changed=MOONCAKE_STORE_INCLUDE_DIR");
    println!("cargo:rerun-if-env-changed=LD_LIBRARY_PATH");
    println!("cargo:rerun-if-env-changed=LIBRARY_PATH");
    println!("cargo:rerun-if-env-changed=CC");
    println!("cargo:rerun-if-env-changed=CXX");
    println!("cargo:rerun-if-env-changed=MOONCAKE_LINK_ASAN");

    let bindings = bindgen::Builder::default()
        .header(&header)
        .allowlist_function("mooncake_store_.*")
        .allowlist_type("mooncake_.*")
        .generate()
        .expect("Unable to generate Mooncake Store bindings");

    let out_path = PathBuf::from(env::var("OUT_DIR").unwrap());
    bindings
        .write_to_file(out_path.join("bindings.rs"))
        .expect("Couldn't write Mooncake Store bindings");
}
