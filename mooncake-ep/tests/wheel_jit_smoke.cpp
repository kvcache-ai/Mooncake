// Copyright 2026 KVCache.AI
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

#include <jit/nvcc_compiler.hpp>

#include <filesystem>
#include <iostream>

// Compile a dispatch specialization with the installed wheel's JIT compiler.
// Stop at the cubin so this also runs on builders without a CUDA driver.
int main(int argc, char** argv) {
    if (argc != 3) {
        std::cerr << "Usage: wheel_jit_smoke <jit-include> <output-dir>\n";
        return 2;
    }
    mooncake::jit::NvccCompiler compiler;
    mooncake::jit::JitCompileConfig config;
    config.sm = 90;
    config.source_dir = std::filesystem::path(argv[1]) / "mooncake_ep";

    const std::filesystem::path output_dir(argv[2]);
    mooncake::jit::JitCompileInput input;
    input.log_enabled = true;
    input.options = compiler.compile_options(config);
    input.source_path = output_dir / "dispatch.cu";
    input.cubin_path = output_dir / "dispatch.cubin";
    input.source = R"(
#include <mooncake_ep_dispatch.cuh>
template __global__ void mooncake::dispatch<false, 8, 4, 4096>(
    mooncake::DispatchKernelArgs);
)";
    mooncake::jit::JitCompileOutput output;
    if (!compiler.compile_to_cubin(input, &output) || output.cubin.empty()) {
        std::cerr << output.log;
        return 1;
    }
}
