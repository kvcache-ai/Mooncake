#pragma once

#ifdef USE_CUDA
#include "cuda_driver.h"
#include <cuda_runtime.h>
#include "cuda_fabric_compat.h"
#elif defined(USE_HIP)
#include "gpu_vendor/hip.h"
#elif defined(USE_MUSA)
#include "gpu_vendor/musa.h"
#elif defined(USE_MLU)
#include "gpu_vendor/mlu.h"
#elif defined(USE_UBSHMEM)
#include "gpu_vendor/ubshmem.h"
#elif defined(USE_MACA)
#include "gpu_vendor/maca.h"
#elif defined(USE_SUPA)
#include "gpu_vendor/supa.h"
#elif defined(USE_SUNRISE)
#include "gpu_vendor/sunrise.h"
#elif defined(USE_ENFLAME)
#include "gpu_vendor/enflame.h"
#elif defined(USE_HYGON)
#include <cuda.h>
#include <cuda_runtime.h>
#include "cuda_fabric_compat.h"
#ifndef cudaHostRegisterIoMemory
#define cudaHostRegisterIoMemory 0
#endif
#ifndef CU_DEVICE_ATTRIBUTE_DMA_BUF_SUPPORTED
#define CU_DEVICE_ATTRIBUTE_DMA_BUF_SUPPORTED ((CUdevice_attribute)0)
#endif
#elif defined(USE_COREX)
#include <cuda.h>
#include <cuda_runtime.h>
#include "cuda_fabric_compat.h"
#endif

#if !defined(USE_HIP) && !defined(USE_MUSA) && !defined(USE_MLU) &&         \
    !defined(USE_UBSHMEM) && !defined(USE_MACA) && !defined(USE_SUNRISE) && \
    !defined(USE_ENFLAME) && !defined(USE_SUPA)
#include <string>
const static std::string GPU_PREFIX = "cuda:";
#endif

#ifndef USE_CUDA
// Other vendors keep their existing CUDA-compatible Driver API mapping.
#define MOONCAKE_CUDA_SYMBOL(symbol) symbol
#endif
