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

use std::cmp::Ordering;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn flag_on(name: &str) -> bool {
    env::var(name)
        .map(|v| v == "1" || v.eq_ignore_ascii_case("on") || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn push_dir(dirs: &mut Vec<PathBuf>, dir: PathBuf) {
    if dir.is_dir() && !dirs.iter().any(|existing| existing == &dir) {
        dirs.push(dir);
    }
}

fn emit_link_searches(dirs: &[PathBuf]) {
    for dir in dirs {
        println!("cargo:rustc-link-search=native={}", dir.display());
        println!("cargo:rustc-link-arg=-Wl,-rpath,{}", dir.display());
    }
}

fn has_library(search_dirs: &[PathBuf], name: &str) -> bool {
    let file_names = [
        format!("lib{name}.so"),
        format!("lib{name}.a"),
        format!("lib{name}.dylib"),
    ];
    search_dirs
        .iter()
        .any(|dir| file_names.iter().any(|file| dir.join(file).exists()))
        || ["/usr/lib/x86_64-linux-gnu", "/usr/lib64", "/usr/local/lib"]
            .into_iter()
            .any(|dir| {
                file_names
                    .iter()
                    .any(|file| Path::new(dir).join(file).exists())
            })
}

fn has_static_library(search_dirs: &[PathBuf], name: &str) -> bool {
    let file_name = format!("lib{name}.a");
    search_dirs.iter().any(|dir| dir.join(&file_name).exists())
        || ["/usr/lib/x86_64-linux-gnu", "/usr/lib64", "/usr/local/lib"]
            .into_iter()
            .any(|dir| Path::new(dir).join(&file_name).exists())
}

fn is_tent_archive(lib: &str) -> bool {
    lib == "tent"
        || lib.starts_with("tent_")
        || lib.starts_with("metastore_")
        || lib.starts_with("platform_")
}

/// Collect TENT static archives (`libtent.a`, `libtent_xport_*.a`, …).
/// `USE_TENT=ON` compiles those into `libtransfer_engine.a` as undefined
/// `mooncake::tent::*` symbols; CMake wraps them in `--start-group`.
fn collect_tent_archives(root: &Path, libs: &mut Vec<(PathBuf, String)>) {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if path.is_dir() {
                if matches!(name, "CMakeFiles" | "target" | ".git") {
                    continue;
                }
                stack.push(path);
                continue;
            }
            let Some(lib) = name.strip_prefix("lib").and_then(|n| n.strip_suffix(".a")) else {
                continue;
            };
            if !is_tent_archive(lib) || libs.iter().any(|(_, existing)| existing == lib) {
                continue;
            }
            if let Some(parent) = path.parent() {
                libs.push((parent.to_path_buf(), lib.to_string()));
            }
        }
    }
}

fn tent_archive_sort(a: &(PathBuf, String), b: &(PathBuf, String)) -> Ordering {
    match (a.1.as_str() == "tent", b.1.as_str() == "tent") {
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        _ => a.1.cmp(&b.1),
    }
}

fn compiler_print_file_name(file_name: &str) -> Option<PathBuf> {
    for tool in ["cc", "gcc", "clang", "c++"] {
        let output = match Command::new(tool)
            .arg(format!("-print-file-name={file_name}"))
            .output()
        {
            Ok(output) if output.status.success() => output,
            _ => continue,
        };
        let Ok(path) = String::from_utf8(output.stdout) else {
            continue;
        };
        let path = PathBuf::from(path.trim());
        if path.as_os_str().is_empty() || path == Path::new(file_name) || !path.exists() {
            continue;
        }
        return Some(path);
    }
    None
}

fn emit_compiler_runtime_search(file_name: &str) -> bool {
    let Some(path) = compiler_print_file_name(file_name) else {
        return false;
    };
    let Some(parent) = path.parent() else {
        return false;
    };

    println!("cargo:rustc-link-search=native={}", parent.display());
    true
}

fn main() {
    println!("cargo:rerun-if-env-changed=MOONCAKE_BUILD_DIR");
    println!("cargo:rerun-if-env-changed=MOONCAKE_TE_LIB_DIR");
    println!("cargo:rerun-if-env-changed=MOONCAKE_TE_INCLUDE_DIR");
    println!("cargo:rerun-if-env-changed=MOONCAKE_WITH_ETCD");
    println!("cargo:rerun-if-env-changed=MOONCAKE_WITH_CUDA");
    println!("cargo:rerun-if-env-changed=MOONCAKE_WITHOUT_LIBFABRIC");
    println!("cargo:rerun-if-env-changed=MOONCAKE_WITH_TENT");
    println!("cargo:rerun-if-env-changed=MOONCAKE_LINK_ASAN");
    println!("cargo:rerun-if-env-changed=CUDA_HOME");
    println!("cargo:rerun-if-env-changed=CUDA_PATH");
    println!("cargo:rerun-if-env-changed=CUDART_LIB_DIR");

    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let mut search_dirs = Vec::new();

    if let Ok(dir) = env::var("MOONCAKE_TE_LIB_DIR") {
        push_dir(&mut search_dirs, PathBuf::from(dir));
    }

    // Keep an explicit build tree isolated from stale libraries in ./build.
    let explicit_build = env::var_os("MOONCAKE_BUILD_DIR");
    let build_dirs = match &explicit_build {
        Some(dir) => vec![PathBuf::from(dir)],
        None => vec![
            manifest_dir.join("../build"),
            manifest_dir.join("../../build"),
        ],
    };
    let mut tent_roots = Vec::new();
    for build_dir in &build_dirs {
        // A top-level build nests the engine under mooncake-transfer-engine.
        // A standalone Transfer Engine build puts it at the build root.
        for engine in [
            build_dir.join("mooncake-transfer-engine"),
            build_dir.clone(),
        ] {
            push_dir(&mut search_dirs, engine.join("src"));
            push_dir(&mut search_dirs, engine.join("src/common/base"));
            push_dir(&mut tent_roots, engine.join("tent"));
        }
        for subdir in [
            "mooncake-asio",
            "mooncake-common",
            "mooncake-common/src",
            "mooncake-common/etcd",
            "mooncake-common-src",
        ] {
            push_dir(&mut search_dirs, build_dir.join(subdir));
        }
    }
    if explicit_build.is_none() {
        push_dir(&mut tent_roots, manifest_dir.join("../tent/build"));
    }
    for root in &tent_roots {
        push_dir(&mut search_dirs, root.join("src"));
        push_dir(&mut search_dirs, root.join("src/metrics"));
    }

    // CMake passes the target behind tent_backend. Standalone Cargo prefers
    // the shared runtime even when tests also built the static archives.
    let tent = env::var("MOONCAKE_WITH_TENT").unwrap_or_default();
    let force_tent = flag_on("MOONCAKE_WITH_TENT");
    let shared_tent = match tent.as_str() {
        "tent_shared" => true,
        "tent_link_group" | "0" => false,
        _ if force_tent => has_library(&search_dirs, "tent_shared"),
        // A system installation alone doesn't imply USE_TENT in this build.
        _ => search_dirs
            .iter()
            .any(|dir| dir.join("libtent_shared.so").is_file()),
    };
    let mut tent_libs = Vec::new();
    if !shared_tent && tent != "0" {
        for root in &tent_roots {
            collect_tent_archives(root, &mut tent_libs);
        }
        tent_libs.sort_by(tent_archive_sort);
        for (dir, _) in &tent_libs {
            push_dir(&mut search_dirs, dir.clone());
        }
    }

    if Path::new("/opt/amazon/efa/lib").exists() {
        push_dir(&mut search_dirs, PathBuf::from("/opt/amazon/efa/lib"));
    }

    if let Ok(dir) = env::var("CUDART_LIB_DIR") {
        push_dir(&mut search_dirs, PathBuf::from(dir));
    }
    let cuda_home = env::var("CUDA_HOME")
        .or_else(|_| env::var("CUDA_PATH"))
        .unwrap_or_else(|_| "/usr/local/cuda".to_string());
    for dir in [
        PathBuf::from(&cuda_home).join("lib64/stubs"),
        PathBuf::from(&cuda_home).join("lib64"),
        PathBuf::from(&cuda_home).join("lib/stubs"),
        PathBuf::from(&cuda_home).join("lib"),
    ] {
        push_dir(&mut search_dirs, dir);
    }

    emit_link_searches(&search_dirs);

    // Only link the AddressSanitizer runtime when explicitly requested.
    // Sanitized CI libraries need libasan first; Release builds must not
    // pull it in (see mooncake-store/rust/build.rs).
    if flag_on("MOONCAKE_LINK_ASAN") {
        if let Some(path) = compiler_print_file_name("libasan.so") {
            if let Some(parent) = path.parent() {
                println!("cargo:rustc-link-search=native={}", parent.display());
            }
        }
        println!("cargo:rustc-link-lib=asan");
    }

    let has_mooncake_common = has_library(&search_dirs, "mooncake_common");
    let static_tent = !shared_tent
        && (tent == "tent_link_group"
            || force_tent
            || tent_libs.iter().any(|(_, name)| name == "tent"));
    if static_tent {
        // USE_TENT compiles mooncake::tent::* refs into libtransfer_engine.a.
        // Keep transfer_engine inside the same GNU ld rescan group as CMake's
        // tent_link_group so archive order cannot drop those symbols.
        println!("cargo:rustc-link-arg=-Wl,--start-group");
        println!("cargo:rustc-link-arg=-ltransfer_engine");
        println!("cargo:rustc-link-arg=-lbase");
        if tent_libs.is_empty() {
            println!("cargo:rustc-link-arg=-ltent");
        } else {
            for (_, name) in &tent_libs {
                println!("cargo:rustc-link-arg=-l{name}");
            }
        }
        if has_mooncake_common {
            println!("cargo:rustc-link-arg=-lmooncake_common");
        }
        if has_library(&search_dirs, "tent_metrics") {
            println!("cargo:rustc-link-arg=-ltent_metrics");
        }
        println!("cargo:rustc-link-arg=-Wl,--end-group");
        println!("cargo:rustc-link-lib=dl");
        if has_library(&search_dirs, "uring") {
            println!("cargo:rustc-link-lib=uring");
        }
    } else {
        // Classic builds bundle their static libraries in the rlib. With
        // shared TENT, transfer_engine and mooncake_common may be .a or .so.
        let kind = if shared_tent { "" } else { "static=" };
        println!("cargo:rustc-link-lib={kind}transfer_engine");
        println!("cargo:rustc-link-lib=static=base");
        if shared_tent {
            println!("cargo:rustc-link-lib=dylib=tent_shared");
        }
        if has_mooncake_common {
            println!("cargo:rustc-link-lib={kind}mooncake_common");
        }
    }

    println!("cargo:rustc-link-lib=asio");
    println!("cargo:rustc-link-lib=stdc++");
    println!("cargo:rustc-link-lib=ibverbs");
    println!("cargo:rustc-link-lib=glog");
    println!("cargo:rustc-link-lib=gflags");
    println!("cargo:rustc-link-lib=pthread");
    println!("cargo:rustc-link-lib=jsoncpp");
    println!("cargo:rustc-link-lib=numa");
    println!("cargo:rustc-link-lib=curl");

    if flag_on("MOONCAKE_WITHOUT_LIBFABRIC") {
        // skip
    } else if flag_on("MOONCAKE_WITH_LIBFABRIC")
        || search_dirs.iter().any(|dir| {
            ["so", "a", "dylib"]
                .into_iter()
                .any(|ext| dir.join(format!("libfabric.{ext}")).exists())
        })
        || [
            "/usr/lib/x86_64-linux-gnu/libfabric.so",
            "/usr/lib64/libfabric.so",
            "/usr/local/lib/libfabric.so",
            "/opt/amazon/efa/lib/libfabric.so",
        ]
        .into_iter()
        .any(|path| Path::new(path).exists())
    {
        println!("cargo:rustc-link-lib=fabric");
    }

    println!("cargo:rerun-if-env-changed=MOONCAKE_WITH_LIBFABRIC");

    if has_library(&search_dirs, "yaml-cpp") {
        println!("cargo:rustc-link-lib=yaml-cpp");
    }

    // Default CMake USE_ETCD=ON links etcd_wrapper, not etcd-cpp-api.
    if flag_on("MOONCAKE_WITH_ETCD")
        || has_library(&search_dirs, "etcd_wrapper")
        || has_library(&search_dirs, "etcd-cpp-api")
    {
        if has_library(&search_dirs, "etcd_wrapper") {
            println!("cargo:rustc-link-lib=etcd_wrapper");
        } else if has_library(&search_dirs, "etcd-cpp-api") {
            println!("cargo:rustc-link-lib=etcd-cpp-api");
            println!("cargo:rustc-link-lib=cpprest");
            println!("cargo:rustc-link-lib=ssl");
            println!("cargo:rustc-link-lib=crypto");
        }
    }

    if flag_on("MOONCAKE_WITH_CUDA")
        || has_library(&search_dirs, "cudart")
        || has_library(&search_dirs, "cuda")
    {
        println!("cargo:rustc-link-lib=cudart");
        if has_library(&search_dirs, "cuda") {
            println!("cargo:rustc-link-lib=cuda");
        }
        println!("cargo:rustc-link-lib=rt");
    }

    for name in ["hiredis", "mlx5"] {
        if has_library(&search_dirs, name) {
            println!("cargo:rustc-link-lib={name}");
        }
    }

    // Coverage-instrumented C++ archives reference __gcov_* symbols. Cargo
    // links the Rust test binary directly, so add GCC's static gcov runtime
    // when it is available. Keep this last: libgcov.a must follow the
    // instrumented archives on the link line. Non-coverage builds have no
    // __gcov_* references, so the static archive contributes no objects.
    if emit_compiler_runtime_search("libgcov.a") || has_static_library(&search_dirs, "gcov") {
        if static_tent {
            println!("cargo:rustc-link-arg=-lgcov");
        } else {
            println!("cargo:rustc-link-lib=gcov");
        }
    }

    let include_dir = env::var("MOONCAKE_TE_INCLUDE_DIR").unwrap_or_else(|_| {
        manifest_dir
            .join("../include")
            .to_string_lossy()
            .into_owned()
    });
    let header = format!("{include_dir}/transfer_engine_c.h");
    println!("cargo:rerun-if-changed={header}");

    let bindings = bindgen::Builder::default()
        .header(&header)
        .generate()
        .expect("Unable to generate Transfer Engine bindings");

    let out_path = PathBuf::from(env::var("OUT_DIR").unwrap());
    bindings
        .write_to_file(out_path.join("bindings.rs"))
        .expect("Couldn't write bindings");
}
