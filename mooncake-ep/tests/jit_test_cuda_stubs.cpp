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

#include <cuda.h>
#include <cuda_runtime.h>

struct CUmod_st {};
struct CUfunc_st {};
struct CUctx_st {};

namespace {
CUmod_st module_storage;
CUfunc_st function_storage;
CUctx_st context_storage;

int stub_sm_major = 9;
int stub_sm_minor = 0;

struct StubLaunchRecord {
    int total = 0, used_ex = 0, configured_smem = 0, coop = 0, pdl = 0;
    unsigned int shared_bytes = 0;
} launch_record;
}  // namespace

extern "C" {
void jit_test_stub_set_sm(int major, int minor) {
    stub_sm_major = major;
    stub_sm_minor = minor;
}

void jit_test_stub_reset_launch_record() { launch_record = {}; }

void jit_test_stub_get_launch_record(int* total, int* used_ex,
                                     unsigned int* shared, int* configured,
                                     int* coop, int* pdl) {
    if (total) *total = launch_record.total;
    if (used_ex) *used_ex = launch_record.used_ex;
    if (shared) *shared = launch_record.shared_bytes;
    if (configured) *configured = launch_record.configured_smem;
    if (coop) *coop = launch_record.coop;
    if (pdl) *pdl = launch_record.pdl;
}

cudaError_t cudaGetDevice(int* device) {
    *device = 0;
    return cudaSuccess;
}

cudaError_t cudaFree(void*) { return cudaSuccess; }

cudaError_t cudaGetDeviceProperties(cudaDeviceProp* prop, int) {
    prop->major = stub_sm_major;
    prop->minor = stub_sm_minor;
    return cudaSuccess;
}

CUresult cuGetErrorName(CUresult, const char** name) {
    *name = "CUDA_SUCCESS";
    return CUDA_SUCCESS;
}

CUresult cuGetErrorString(CUresult, const char** message) {
    *message = "success";
    return CUDA_SUCCESS;
}

CUresult cuCtxGetCurrent(CUcontext* context) {
    *context = &context_storage;
    return CUDA_SUCCESS;
}

CUresult cuInit(unsigned int) { return CUDA_SUCCESS; }

CUresult cuModuleLoadDataEx(CUmodule* module, const void*, unsigned int,
                            CUjit_option*, void**) {
    *module = &module_storage;
    return CUDA_SUCCESS;
}

CUresult cuModuleGetFunction(CUfunction* function, CUmodule, const char*) {
    *function = &function_storage;
    return CUDA_SUCCESS;
}

CUresult cuModuleUnload(CUmodule) { return CUDA_SUCCESS; }

CUresult cuFuncSetAttribute(CUfunction, CUfunction_attribute attribute,
                            int value) {
    if (attribute == CU_FUNC_ATTRIBUTE_MAX_DYNAMIC_SHARED_SIZE_BYTES) {
        launch_record.configured_smem = value;
    }
    return CUDA_SUCCESS;
}

CUresult cuLaunchKernel(CUfunction, unsigned int, unsigned int, unsigned int,
                        unsigned int, unsigned int, unsigned int,
                        unsigned int shared_bytes, CUstream, void**, void**) {
    ++launch_record.total;
    launch_record.used_ex = launch_record.coop = launch_record.pdl = 0;
    launch_record.shared_bytes = shared_bytes;
    return CUDA_SUCCESS;
}

CUresult cuLaunchKernelEx(const CUlaunchConfig* cfg, CUfunction, void**,
                          void**) {
    ++launch_record.total;
    launch_record.used_ex = 1;
    launch_record.shared_bytes = cfg ? cfg->sharedMemBytes : 0;
    launch_record.coop = launch_record.pdl = 0;
    for (unsigned int i = 0; cfg && cfg->attrs && i < cfg->numAttrs; ++i) {
        if (cfg->attrs[i].id == CU_LAUNCH_ATTRIBUTE_COOPERATIVE) {
            launch_record.coop = cfg->attrs[i].value.cooperative;
        } else if (cfg->attrs[i].id ==
                   CU_LAUNCH_ATTRIBUTE_PROGRAMMATIC_STREAM_SERIALIZATION) {
            launch_record.pdl =
                cfg->attrs[i].value.programmaticStreamSerializationAllowed;
        }
    }
    return CUDA_SUCCESS;
}
}
