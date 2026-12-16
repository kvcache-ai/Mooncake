#ifndef MOONCAKE_PG_GPU_API_H
#define MOONCAKE_PG_GPU_API_H

// The CUDA-style runtime API the PG core is written against. CUDA, MUSA, MACA
// and HIP get it from the transfer engine's cuda_alike.h; Intel XPU gets a
// SYCL-backed implementation of the subset PG uses.
#if defined(USE_XPU)
#include "xpu/pg_xpu_runtime.h"
#else
#include <cuda_alike.h>
#endif

#endif  // MOONCAKE_PG_GPU_API_H
