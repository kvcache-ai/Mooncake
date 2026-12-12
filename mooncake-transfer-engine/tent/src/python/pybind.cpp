// Copyright 2025 KVCache.AI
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

#include <pybind11/numpy.h>
#include <pybind11/pybind11.h>
#include <pybind11/stl.h>

#include <algorithm>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "tent/transfer_engine.h"

namespace py = pybind11;
using namespace mooncake::tent;

// The enumerators below are exposed to Python as plain integers, so their
// values are a compatibility contract shared with the C API macros. Pin them
// here so that any divergence is a build failure instead of a protocol break
// that only shows up between mismatched peers.
static_assert(static_cast<int>(TransportType::UB) == TRANSPORT_UB,
              "UB wire value must match the C API macro");
static_assert(static_cast<int>(TransportType::MPCOMM) == TRANSPORT_MPCOMM,
              "MPCOMM wire value must match the C API macro");
static_assert(static_cast<int>(TransportType::HP_TCP) == TRANSPORT_HP_TCP,
              "HP_TCP wire value must match the C API macro");
static_assert(static_cast<int>(TransportType::MLU) == TRANSPORT_MLU,
              "MLU wire value must match the C API macro");
static_assert(static_cast<int>(TransportType::XPU) == TRANSPORT_XPU,
              "XPU wire value must match the C API macro");
static_assert(static_cast<int>(TransportType::HYLINK) == TRANSPORT_HYLINK,
              "HYLINK wire value must match the C API macro");
static_assert(static_cast<int>(TransportType::FABRIC) == TRANSPORT_FABRIC,
              "FABRIC wire value must match the C API macro");
static_assert(static_cast<int>(TransportType::MEMFABRIC) == TRANSPORT_MEMFABRIC,
              "MEMFABRIC wire value must match the C API macro");

// =============================================================================
// Custom Exception Hierarchy
// =============================================================================

class TentException : public std::exception {
   public:
    explicit TentException(const std::string& msg) : msg_(msg) {}
    const char* what() const noexcept override { return msg_.c_str(); }

   protected:
    std::string msg_;
};

#define DEFINE_TENT_EXCEPTION(cls)                                          \
    class cls##Error : public TentException {                               \
       public:                                                              \
        explicit cls##Error(const std::string& msg) : TentException(msg) {} \
    }

DEFINE_TENT_EXCEPTION(InvalidArgument);
DEFINE_TENT_EXCEPTION(AddressNotRegistered);
DEFINE_TENT_EXCEPTION(DeviceNotFound);
DEFINE_TENT_EXCEPTION(InvalidEntry);
DEFINE_TENT_EXCEPTION(Rdma);
DEFINE_TENT_EXCEPTION(Cuda);
DEFINE_TENT_EXCEPTION(Metadata);
DEFINE_TENT_EXCEPTION(RpcService);
DEFINE_TENT_EXCEPTION(Internal);
DEFINE_TENT_EXCEPTION(NotImplemented);

#undef DEFINE_TENT_EXCEPTION

// =============================================================================
// Error Handling - Map Status::Code to Exception Types
// =============================================================================

static void ThrowStatus(const Status& s, const char* where) {
    if (s.ok()) return;

    std::string full_msg = std::string(where) + ": " + s.ToString();

    switch (s.code()) {
        case Status::Code::kInvalidArgument:
            throw InvalidArgumentError(full_msg);
        case Status::Code::kAddressNotRegistered:
            throw AddressNotRegisteredError(full_msg);
        case Status::Code::kDeviceNotFound:
            throw DeviceNotFoundError(full_msg);
        case Status::Code::kInvalidEntry:
            throw InvalidEntryError(full_msg);
        case Status::Code::kRdmaError:
            throw RdmaError(full_msg);
        case Status::Code::kCudaError:
            throw CudaError(full_msg);
        case Status::Code::kMetadataError:
            throw MetadataError(full_msg);
        case Status::Code::kRpcServiceError:
        case Status::Code::kRpcConnectionError:
        case Status::Code::kRpcFunctionNotFound:
            throw RpcServiceError(full_msg);
        case Status::Code::kNotImplemented:
            throw NotImplementedError(full_msg);
        default:
            throw InternalError(full_msg);
    }
}

// =============================================================================
// Pointer Conversion Utilities
// =============================================================================

static inline void* U64ToPtr(uint64_t a) {
    return reinterpret_cast<void*>(static_cast<std::uintptr_t>(a));
}

static inline uint64_t PtrToU64(void* p) {
    return static_cast<uint64_t>(reinterpret_cast<std::uintptr_t>(p));
}

static inline std::vector<void*> U64VectorToPtrVector(
    const std::vector<uint64_t>& addr_list) {
    std::vector<void*> ptrs;
    ptrs.reserve(addr_list.size());
    for (auto a : addr_list) ptrs.push_back(U64ToPtr(a));
    return ptrs;
}

static inline bool IsUint64Vector(const py::array& array) {
    if (array.ndim() != 1 || !array.dtype().is(py::dtype::of<uint64_t>())) {
        return false;
    }
    // numpy reports a zero stride for empty arrays, so the stride check only
    // applies when there is an element to address.
    return array.size() == 0 ||
           array.strides(0) == static_cast<py::ssize_t>(sizeof(uint64_t));
}

static bool AllTerminal(const std::vector<TransferStatus>& statuses,
                        size_t count) {
    return statuses.size() == count &&
           std::none_of(statuses.begin(), statuses.end(),
                        [](const TransferStatus& item) {
                            return item.s == TransferStatusEnum::PENDING;
                        });
}

constexpr uint64_t kSettleTimeoutMs = 600;

constexpr const char* kTentEngineCapsuleName =
    "mooncake.tent.TransferEngine.shared_ptr";

static void DestroyTentEngineCapsule(PyObject* capsule) {
    auto* ptr = static_cast<std::shared_ptr<TransferEngine>*>(
        PyCapsule_GetPointer(capsule, kTentEngineCapsuleName));
    if (!ptr) {
        PyErr_Clear();
        return;
    }
    delete ptr;
}

// =============================================================================
// RAII Wrappers
// =============================================================================

class MemoryGuard {
   public:
    MemoryGuard(TransferEngine* engine, void* ptr, size_t size)
        : engine_(engine), ptr_(ptr), size_(size), released_(false) {}

    ~MemoryGuard() {
        if (!released_ && ptr_ != nullptr) {
            engine_->freeLocalMemory(ptr_);
        }
    }

    // Prevent copying
    MemoryGuard(const MemoryGuard&) = delete;
    MemoryGuard& operator=(const MemoryGuard&) = delete;

    // Allow moving
    MemoryGuard(MemoryGuard&& other) noexcept
        : engine_(other.engine_),
          ptr_(other.ptr_),
          size_(other.size_),
          released_(other.released_) {
        other.released_ = true;
        other.ptr_ = nullptr;
    }

    MemoryGuard& operator=(MemoryGuard&& other) noexcept {
        if (this != &other) {
            if (!released_ && ptr_ != nullptr) {
                engine_->freeLocalMemory(ptr_);
            }
            engine_ = other.engine_;
            ptr_ = other.ptr_;
            size_ = other.size_;
            released_ = other.released_;
            other.released_ = true;
            other.ptr_ = nullptr;
        }
        return *this;
    }

    void* get() const { return ptr_; }
    uint64_t address() const { return PtrToU64(ptr_); }
    size_t size() const { return size_; }

    void release() {
        if (!released_ && ptr_ != nullptr) {
            engine_->freeLocalMemory(ptr_);
            released_ = true;
            ptr_ = nullptr;
        }
    }

   private:
    TransferEngine* engine_;
    void* ptr_;
    size_t size_;
    bool released_;
};

class BatchGuard {
   public:
    BatchGuard(TransferEngine* engine, uint64_t batch_id)
        : engine_(engine), batch_id_(batch_id), released_(false) {}

    ~BatchGuard() {
        if (!released_) {
            engine_->freeBatch(static_cast<BatchID>(batch_id_));
        }
    }

    // Prevent copying
    BatchGuard(const BatchGuard&) = delete;
    BatchGuard& operator=(const BatchGuard&) = delete;

    // Allow moving
    BatchGuard(BatchGuard&& other) noexcept
        : engine_(other.engine_),
          batch_id_(other.batch_id_),
          released_(other.released_) {
        other.released_ = true;
    }

    BatchGuard& operator=(BatchGuard&& other) noexcept {
        if (this != &other) {
            if (!released_) {
                engine_->freeBatch(static_cast<BatchID>(batch_id_));
            }
            engine_ = other.engine_;
            batch_id_ = other.batch_id_;
            released_ = other.released_;
            other.released_ = true;
        }
        return *this;
    }

    uint64_t id() const { return batch_id_; }

    void release() {
        if (!released_) {
            engine_->freeBatch(static_cast<BatchID>(batch_id_));
            released_ = true;
        }
    }

   private:
    TransferEngine* engine_;
    uint64_t batch_id_;
    bool released_;
};

// =============================================================================
// Python Module Definition
// =============================================================================

PYBIND11_MODULE(tent, m) {
    m.doc() = "TENT Python bindings for Mooncake Transfer Engine";

    // -------------------------------------------------------------------------
    // Register Exception Classes
    // -------------------------------------------------------------------------
    static py::exception<TentException> exc_tent(m, "TentException");
    py::register_exception<InvalidArgumentError>(m, "InvalidArgumentError",
                                                 exc_tent);
    py::register_exception<AddressNotRegisteredError>(
        m, "AddressNotRegisteredError", exc_tent);
    py::register_exception<DeviceNotFoundError>(m, "DeviceNotFoundError",
                                                exc_tent);
    py::register_exception<InvalidEntryError>(m, "InvalidEntryError", exc_tent);
    py::register_exception<RdmaError>(m, "RdmaError", exc_tent);
    py::register_exception<CudaError>(m, "CudaError", exc_tent);
    py::register_exception<MetadataError>(m, "MetadataError", exc_tent);
    py::register_exception<RpcServiceError>(m, "RpcServiceError", exc_tent);
    py::register_exception<InternalError>(m, "InternalError", exc_tent);
    py::register_exception<NotImplementedError>(m, "NotImplementedError",
                                                exc_tent);

    // -------------------------------------------------------------------------
    // Constants
    // -------------------------------------------------------------------------
    m.attr("LOCAL_SEGMENT_ID") = py::int_(LOCAL_SEGMENT_ID);
    m.attr("kWildcardLocation") = py::str(kWildcardLocation);

    // Priority constants
    m.attr("PRIO_HIGH") = py::int_(PRIO_HIGH);
    m.attr("PRIO_MEDIUM") = py::int_(PRIO_MEDIUM);
    m.attr("PRIO_LOW") = py::int_(PRIO_LOW);

    // -------------------------------------------------------------------------
    // Enums
    // -------------------------------------------------------------------------
    py::enum_<Request::OpCode>(m, "OpCode")
        .value("READ", Request::OpCode::READ)
        .value("WRITE", Request::OpCode::WRITE)
        .export_values();

    py::enum_<TransferStatusEnum>(m, "TransferStatusEnum")
        .value("INITIAL", TransferStatusEnum::INITIAL)
        .value("PENDING", TransferStatusEnum::PENDING)
        .value("INVALID", TransferStatusEnum::INVALID)
        .value("CANCELED", TransferStatusEnum::CANCELED)
        .value("COMPLETED", TransferStatusEnum::COMPLETED)
        .value("TIMEOUT", TransferStatusEnum::TIMEOUT)
        .value("FAILED", TransferStatusEnum::FAILED)
        .export_values();

    py::enum_<Permission>(m, "Permission")
        .value("LocalReadWrite", Permission::kLocalReadWrite)
        .value("GlobalReadOnly", Permission::kGlobalReadOnly)
        .value("GlobalReadWrite", Permission::kGlobalReadWrite)
        .export_values();

    py::enum_<TransportType>(m, "TransportType")
        .value("UNSPEC", TransportType::UNSPEC)
        .value("RDMA", TransportType::RDMA)
        .value("MNNVL", TransportType::MNNVL)
        .value("SHM", TransportType::SHM)
        .value("NVLINK", TransportType::NVLINK)
        .value("GDS", TransportType::GDS)
        .value("IOURING", TransportType::IOURING)
        .value("TCP", TransportType::TCP)
        .value("AscendDirect", TransportType::AscendDirect)
        .value("SUNRISE_LINK", TransportType::SUNRISE_LINK)
        .value("TPU", TransportType::TPU)
        .value("UB", TransportType::UB)
        .value("MPCOMM", TransportType::MPCOMM)
        .value("HP_TCP", TransportType::HP_TCP)
        .value("XPU", TransportType::XPU)
        .value("MLU", TransportType::MLU)
        .value("HYLINK", TransportType::HYLINK)
        .value("FABRIC", TransportType::FABRIC)
        .value("MEMFABRIC", TransportType::MEMFABRIC)
        .export_values();

    py::enum_<IntentType>(m, "IntentType")
        .value("INTENT_UNSPEC", IntentType::INTENT_UNSPEC)
        .value("FOREGROUND_GET", IntentType::FOREGROUND_GET)
        .value("BACKGROUND_PREFETCH", IntentType::BACKGROUND_PREFETCH)
        .value("MIGRATION", IntentType::MIGRATION)
        .value("CHECKPOINT", IntentType::CHECKPOINT)
        .value("WEIGHT_LOADING", IntentType::WEIGHT_LOADING)
        .value("STAGING_INTERNAL", IntentType::STAGING_INTERNAL)
        .export_values();

    py::enum_<SegmentInfo::Type>(m, "SegmentInfoType")
        .value("Memory", SegmentInfo::Type::Memory)
        .value("File", SegmentInfo::Type::File)
        .export_values();

    // -------------------------------------------------------------------------
    // Data Structures
    // -------------------------------------------------------------------------
    py::class_<Notification>(m, "Notification")
        .def(py::init<>())
        .def(py::init<const std::string&, const std::string&>(),
             py::arg("name"), py::arg("msg"))
        .def_readwrite("name", &Notification::name)
        .def_readwrite("msg", &Notification::msg);

    py::class_<Request>(m, "Request")
        .def(py::init<>())
        .def(py::init([](Request::OpCode opcode, uint64_t source,
                         uint64_t target_id, uint64_t target_offset,
                         size_t length, int priority,
                         TransportType transport_hint,
                         std::optional<std::string> policy_name,
                         uint64_t deadline_ns, IntentType intent_type) {
                 Request r;
                 r.opcode = opcode;
                 r.source = U64ToPtr(source);
                 r.target_id = target_id;
                 r.target_offset = target_offset;
                 r.length = length;
                 r.priority = priority;
                 r.transport_hint = transport_hint;
                 r.policy_name = std::move(policy_name);
                 r.deadline_ns = deadline_ns;
                 r.intent_type = intent_type;
                 return r;
             }),
             py::arg("opcode"), py::arg("source"), py::arg("target_id"),
             py::arg("target_offset"), py::arg("length"),
             py::arg("priority") = PRIO_HIGH,
             py::arg("transport_hint") = TransportType::UNSPEC,
             py::arg("policy_name") = std::nullopt, py::arg("deadline_ns") = 0,
             py::arg("intent_type") = IntentType::INTENT_UNSPEC)
        .def_property(
            "opcode", [](const Request& r) { return r.opcode; },
            [](Request& r, Request::OpCode op) { r.opcode = op; })
        .def_property(
            "source", [](const Request& r) { return PtrToU64(r.source); },
            [](Request& r, uint64_t addr) { r.source = U64ToPtr(addr); })
        .def_readwrite("target_id", &Request::target_id)
        .def_readwrite("target_offset", &Request::target_offset)
        .def_readwrite("length", &Request::length)
        .def_readwrite("priority", &Request::priority)
        .def_readwrite("transport_hint", &Request::transport_hint)
        .def_readwrite("policy_name", &Request::policy_name)
        .def_readwrite("deadline_ns", &Request::deadline_ns)
        .def_readwrite("intent_type", &Request::intent_type);

    py::class_<TransferStatus>(m, "TransferStatus")
        .def(py::init<>())
        .def_readwrite("state", &TransferStatus::s)
        .def_readwrite("bytes", &TransferStatus::transferred_bytes);

    py::class_<SegmentInfo::Buffer>(m, "SegmentInfoBuffer")
        .def(py::init<>())
        .def_readwrite("base", &SegmentInfo::Buffer::base)
        .def_readwrite("length", &SegmentInfo::Buffer::length)
        .def_readwrite("location", &SegmentInfo::Buffer::location);

    py::class_<SegmentInfo>(m, "SegmentInfo")
        .def(py::init<>())
        .def_readwrite("type", &SegmentInfo::type)
        .def_readwrite("buffers", &SegmentInfo::buffers);

    py::class_<MemoryOptions>(m, "MemoryOptions")
        .def(py::init<>())
        .def_readwrite("location", &MemoryOptions::location)
        .def_readwrite("perm", &MemoryOptions::perm)
        .def_readwrite("type", &MemoryOptions::type)
        .def_readwrite("shm_path", &MemoryOptions::shm_path)
        .def_readwrite("shm_offset", &MemoryOptions::shm_offset)
        .def_readwrite("internal", &MemoryOptions::internal);

    // -------------------------------------------------------------------------
    // RAII Wrapper Classes
    // -------------------------------------------------------------------------
    py::class_<MemoryGuard>(m, "MemoryGuard")
        .def("address", &MemoryGuard::address,
             "Get the memory address as uint64_t")
        .def("size", &MemoryGuard::size, "Get the memory size")
        .def("__enter__", &MemoryGuard::address,
             "Enter context manager, returns address")
        .def("__exit__", [](MemoryGuard& self, py::args) {
            py::gil_scoped_release release;
            self.release();
        });

    py::class_<BatchGuard>(m, "BatchGuard")
        .def("id", &BatchGuard::id, "Get the batch ID")
        .def("release", &BatchGuard::release,
             "Explicitly free the batch before destructor")
        .def("__enter__", &BatchGuard::id,
             "Enter context manager, returns batch ID")
        .def("__exit__", [](BatchGuard& self, py::args) {
            py::gil_scoped_release release;
            self.release();
        });

    // -------------------------------------------------------------------------
    // TransferEngine Class
    // -------------------------------------------------------------------------
    py::class_<TransferEngine, std::shared_ptr<TransferEngine>>(
        m, "TransferEngine")
        // ctors
        .def(py::init<>())
        .def(py::init<const std::string>(), py::arg("config_path"))

        .def("available", &TransferEngine::available)
        .def(
            "__mooncake_tent_engine_capsule__",
            [](std::shared_ptr<TransferEngine> self) -> py::object {
                auto holder = std::make_unique<std::shared_ptr<TransferEngine>>(
                    std::move(self));
                PyObject* raw =
                    PyCapsule_New(holder.get(), kTentEngineCapsuleName,
                                  DestroyTentEngineCapsule);
                if (!raw) {
                    throw py::error_already_set();
                }
                (void)holder.release();
                return py::reinterpret_steal<py::object>(raw);
            },
            "Internal protocol exposing the underlying "
            "std::shared_ptr<mooncake::tent::TransferEngine> as a PyCapsule "
            "for cross-extension reuse (e.g. Mooncake Store).")

        .def("get_segment_name", &TransferEngine::getSegmentName)
        .def("get_rpc_server_address", &TransferEngine::getRpcServerAddress)
        .def("get_rpc_server_port", &TransferEngine::getRpcServerPort)
        .def("get_local_topology", &TransferEngine::getLocalTopologyString,
             "Dump local topology as native TENT JSON (nics/mems with "
             "rank0/1/2)")

        // ---------------------------------------------------------------------
        // export/import: out param -> return
        // ---------------------------------------------------------------------
        .def("export_local_segment",
             [](TransferEngine& self) -> std::string {
                 py::gil_scoped_release release;
                 std::string shared_handle;
                 auto s = self.exportLocalSegment(shared_handle);
                 ThrowStatus(s, "export_local_segment");
                 return shared_handle;
             })

        .def(
            "import_remote_segment",
            [](TransferEngine& self,
               const std::string& shared_handle) -> uint64_t {
                py::gil_scoped_release release;
                SegmentID handle = 0;
                auto s = self.importRemoteSegment(handle, shared_handle);
                ThrowStatus(s, "import_remote_segment");
                return (uint64_t)handle;
            },
            py::arg("shared_handle"))

        // ---------------------------------------------------------------------
        // open/close/get_segment_info
        // ---------------------------------------------------------------------
        .def(
            "open_segment",
            [](TransferEngine& self,
               const std::string& segment_name) -> uint64_t {
                py::gil_scoped_release release;
                SegmentID handle = 0;
                auto s = self.openSegment(handle, segment_name);
                ThrowStatus(s, "open_segment");
                return (uint64_t)handle;
            },
            py::arg("segment_name"))

        .def(
            "close_segment",
            [](TransferEngine& self, uint64_t handle) {
                py::gil_scoped_release release;
                auto s = self.closeSegment((SegmentID)handle);
                ThrowStatus(s, "close_segment");
            },
            py::arg("handle"))

        .def(
            "get_segment_info",
            [](TransferEngine& self, uint64_t handle) -> SegmentInfo {
                py::gil_scoped_release release;
                SegmentInfo info;
                auto s = self.getSegmentInfo((SegmentID)handle, info);
                ThrowStatus(s, "get_segment_info");
                return info;
            },
            py::arg("handle"))

        // ---------------------------------------------------------------------
        // allocate/free memory (basic)
        // ---------------------------------------------------------------------
        .def(
            "allocate_local_memory",
            [](TransferEngine& self, size_t size,
               const Location& location) -> uint64_t {
                py::gil_scoped_release release;
                void* addr = nullptr;
                auto s = self.allocateLocalMemory(&addr, size, location);
                ThrowStatus(s, "allocate_local_memory");
                return PtrToU64(addr);
            },
            py::arg("size"), py::arg("location") = kWildcardLocation)

        // allocate/free memory (advanced)
        .def(
            "allocate_local_memory_ex",
            [](TransferEngine& self, size_t size,
               MemoryOptions& options) -> uint64_t {
                py::gil_scoped_release release;
                void* addr = nullptr;
                auto s = self.allocateLocalMemory(&addr, size, options);
                ThrowStatus(s, "allocate_local_memory_ex");
                return PtrToU64(addr);
            },
            py::arg("size"), py::arg("options"))

        .def(
            "free_local_memory",
            [](TransferEngine& self, uint64_t addr) {
                py::gil_scoped_release release;
                auto s = self.freeLocalMemory(U64ToPtr(addr));
                ThrowStatus(s, "free_local_memory");
            },
            py::arg("addr"))

        // ---------------------------------------------------------------------
        // RAII Memory Allocation (Context Manager)
        // ---------------------------------------------------------------------
        .def(
            "allocate_memory_guard",
            [](TransferEngine& self, size_t size,
               const Location& location) -> std::unique_ptr<MemoryGuard> {
                py::gil_scoped_release release;
                void* addr = nullptr;
                auto s = self.allocateLocalMemory(&addr, size, location);
                ThrowStatus(s, "allocate_memory_guard");
                return std::make_unique<MemoryGuard>(&self, addr, size);
            },
            py::arg("size"), py::arg("location") = kWildcardLocation,
            py::keep_alive<0, 1>())

        .def(
            "allocate_memory_guard_ex",
            [](TransferEngine& self, size_t size,
               MemoryOptions& options) -> std::unique_ptr<MemoryGuard> {
                py::gil_scoped_release release;
                void* addr = nullptr;
                auto s = self.allocateLocalMemory(&addr, size, options);
                ThrowStatus(s, "allocate_memory_guard_ex");
                return std::make_unique<MemoryGuard>(&self, addr, size);
            },
            py::arg("size"), py::arg("options"), py::keep_alive<0, 1>())

        // ---------------------------------------------------------------------
        // register/unregister single
        // ---------------------------------------------------------------------
        .def(
            "register_local_memory",
            [](TransferEngine& self, uint64_t addr, size_t size,
               Permission permission) {
                py::gil_scoped_release release;
                auto s =
                    self.registerLocalMemory(U64ToPtr(addr), size, permission);
                ThrowStatus(s, "register_local_memory");
            },
            py::arg("addr"), py::arg("size"),
            py::arg("permission") = Permission::kGlobalReadWrite)

        .def(
            "unregister_local_memory",
            [](TransferEngine& self, uint64_t addr, size_t size) {
                py::gil_scoped_release release;
                auto s = self.unregisterLocalMemory(U64ToPtr(addr), size);
                ThrowStatus(s, "unregister_local_memory");
            },
            py::arg("addr"), py::arg("size") = 0)

        // ---------------------------------------------------------------------
        // register/unregister batch (with helper function)
        // ---------------------------------------------------------------------
        .def(
            "register_local_memory_batch",
            [](TransferEngine& self, const std::vector<uint64_t>& addr_list,
               const std::vector<size_t>& size_list, Permission permission) {
                py::gil_scoped_release release;
                auto ptrs = U64VectorToPtrVector(addr_list);
                auto s = self.registerLocalMemory(ptrs, size_list, permission);
                ThrowStatus(s, "register_local_memory_batch");
            },
            py::arg("addr_list"), py::arg("size_list"),
            py::arg("permission") = Permission::kGlobalReadWrite)

        .def(
            "unregister_local_memory_batch",
            [](TransferEngine& self, const std::vector<uint64_t>& addr_list,
               const std::vector<size_t>& size_list) {
                py::gil_scoped_release release;
                auto ptrs = U64VectorToPtrVector(addr_list);
                auto s = self.unregisterLocalMemory(ptrs, size_list);
                ThrowStatus(s, "unregister_local_memory_batch");
            },
            py::arg("addr_list"), py::arg("size_list") = std::vector<size_t>{})

        // ---------------------------------------------------------------------
        // register memory (advanced options)
        // ---------------------------------------------------------------------
        .def(
            "register_local_memory_ex",
            [](TransferEngine& self, uint64_t addr, size_t size,
               MemoryOptions& options) {
                py::gil_scoped_release release;
                auto s =
                    self.registerLocalMemory(U64ToPtr(addr), size, options);
                ThrowStatus(s, "register_local_memory_ex");
            },
            py::arg("addr"), py::arg("size"), py::arg("options"))

        .def(
            "register_local_memory_batch_ex",
            [](TransferEngine& self, const std::vector<uint64_t>& addr_list,
               const std::vector<size_t>& size_list, MemoryOptions& options) {
                py::gil_scoped_release release;
                auto ptrs = U64VectorToPtrVector(addr_list);
                auto s = self.registerLocalMemory(ptrs, size_list, options);
                ThrowStatus(s, "register_local_memory_batch_ex");
            },
            py::arg("addr_list"), py::arg("size_list"), py::arg("options"))

        // ---------------------------------------------------------------------
        // batch operations
        // ---------------------------------------------------------------------
        .def("allocate_transfer_batch", &TransferEngine::allocateBatch,
             py::arg("batch_size"))

        .def(
            "free_transfer_batch",
            [](TransferEngine& self, uint64_t batch_id) {
                py::gil_scoped_release release;
                auto s = self.freeBatch((BatchID)batch_id);
                ThrowStatus(s, "free_transfer_batch");
            },
            py::arg("batch_id"))

        // RAII Batch Allocation
        .def(
            "allocate_batch_guard",
            [](TransferEngine& self,
               size_t batch_size) -> std::unique_ptr<BatchGuard> {
                py::gil_scoped_release release;
                auto batch_id = self.allocateBatch(batch_size);
                if (batch_id == 0) {
                    throw InternalError(
                        "allocate_batch_guard: failed to allocate batch");
                }
                return std::make_unique<BatchGuard>(&self, batch_id);
            },
            py::arg("batch_size"), py::keep_alive<0, 1>())

        // ---------------------------------------------------------------------
        // submitTransfer overloads
        // ---------------------------------------------------------------------
        .def(
            "submit_transfer",
            [](TransferEngine& self, uint64_t batch_id,
               const std::vector<Request>& request_list) {
                py::gil_scoped_release release;
                auto s = self.submitTransfer((BatchID)batch_id, request_list);
                ThrowStatus(s, "submit_transfer");
            },
            py::arg("batch_id"), py::arg("request_list"))

        .def(
            "submit_transfer",
            [](TransferEngine& self, uint64_t batch_id,
               const std::vector<Request>& request_list,
               const Notification& notifi) {
                py::gil_scoped_release release;
                auto s = self.submitTransfer((BatchID)batch_id, request_list,
                                             notifi);
                ThrowStatus(s, "submit_transfer");
            },
            py::arg("batch_id"), py::arg("request_list"), py::arg("notifi"))

        // C-style sugar
        .def(
            "submit_transfer_notif",
            [](TransferEngine& self, uint64_t batch_id,
               const std::vector<Request>& request_list,
               const std::string& name, const std::string& message) {
                py::gil_scoped_release release;
                Notification n{name, message};
                auto s =
                    self.submitTransfer((BatchID)batch_id, request_list, n);
                ThrowStatus(s, "submit_transfer_notif");
            },
            py::arg("batch_id"), py::arg("request_list"), py::arg("name"),
            py::arg("message"))

        .def(
            "cancel_transfer",
            [](TransferEngine& self, uint64_t batch_id, size_t task_id) {
                py::gil_scoped_release release;
                auto s = self.cancelTransfer((BatchID)batch_id, task_id);
                ThrowStatus(s, "cancel_transfer");
            },
            py::arg("batch_id"), py::arg("task_id"))

        // ---------------------------------------------------------------------
        // blocking wait
        // ---------------------------------------------------------------------
        .def(
            "wait_transfer",
            [](TransferEngine& self, BatchID batch_id,
               uint64_t timeout_ms) -> std::vector<TransferStatus> {
                py::gil_scoped_release release;
                std::vector<TransferStatus> status_list;
                auto s = self.waitTransfer(batch_id, &status_list, timeout_ms);
                ThrowStatus(s, "wait_transfer");
                return status_list;
            },
            py::arg("batch_id"), py::arg("timeout_ms") = 0)

        // ---------------------------------------------------------------------
        // array submit and blocking wait
        // ---------------------------------------------------------------------
        .def(
            "transfer_sync_arrays",
            [](TransferEngine& self, py::array src, py::array dst,
               py::array lengths, uint64_t target_id, Request::OpCode opcode,
               uint64_t timeout_ms) -> py::array_t<uint8_t> {
                const auto count = static_cast<size_t>(src.size());
                const bool well_formed =
                    IsUint64Vector(src) && IsUint64Vector(dst) &&
                    IsUint64Vector(lengths) && src.size() == dst.size() &&
                    src.size() == lengths.size();
                if (!well_formed && count == 0) {
                    ThrowStatus(
                        Status::InvalidArgument(
                            "src, dst and lengths must be one-dimensional "
                            "uint64 arrays of equal length" LOC_MARK),
                        "transfer_sync_arrays");
                }
                py::array_t<uint8_t> result(static_cast<py::ssize_t>(count));
                if (count == 0) {
                    return result;
                }
                auto* states = result.mutable_data();
                std::fill(states, states + count,
                          static_cast<uint8_t>(TransferStatusEnum::INVALID));
                if (!well_formed) {
                    return result;
                }
                const auto* src_ptr = static_cast<const uint64_t*>(src.data());
                const auto* dst_ptr = static_cast<const uint64_t*>(dst.data());
                const auto* len_ptr =
                    static_cast<const uint64_t*>(lengths.data());
                std::string wait_error;
                Status transfer_error;
                {
                    py::gil_scoped_release release;
                    std::vector<Request> request_list(count);
                    for (size_t i = 0; i < count; ++i) {
                        auto& request = request_list[i];
                        request.opcode = opcode;
                        request.source = U64ToPtr(src_ptr[i]);
                        request.target_id = static_cast<SegmentID>(target_id);
                        request.target_offset = dst_ptr[i];
                        request.length = static_cast<size_t>(len_ptr[i]);
                    }
                    const auto batch_id = self.allocateBatch(count);
                    if (!batch_id) {
                        transfer_error = Status::TooManyRequests(
                            "No free batch slot for a transfer_sync_arrays "
                            "call" LOC_MARK);
                    } else {
                        BatchGuard guard(&self,
                                         static_cast<uint64_t>(batch_id));
                        constexpr const char* kUnsafeReuseWarning =
                            "; the batch may still access src and dst, so do "
                            "not reuse them";
                        const auto settle =
                            [&](std::vector<TransferStatus>* out = nullptr,
                                Status* settle_err = nullptr) {
                                std::vector<TransferStatus> scratch;
                                auto* target = out ? out : &scratch;
                                auto status = self.waitTransfer(
                                    batch_id, target, kSettleTimeoutMs);
                                if (settle_err) *settle_err = status;
                                return status.ok() &&
                                       AllTerminal(*target, count);
                            };
                        auto submit_status =
                            self.submitTransfer(batch_id, request_list);
                        if (!submit_status.ok()) {
                            if (!settle()) {
                                wait_error = "submitTransfer failed: " +
                                             submit_status.ToString() +
                                             kUnsafeReuseWarning;
                            }
                        } else {
                            std::vector<TransferStatus> status_list;
                            auto wait_status = self.waitTransfer(
                                batch_id, &status_list, timeout_ms);
                            if (!wait_status.ok()) {
                                wait_error = "waitTransfer failed: " +
                                             wait_status.ToString();
                                if (!settle()) {
                                    wait_error += kUnsafeReuseWarning;
                                }
                            } else if (status_list.size() != count) {
                                wait_error =
                                    "waitTransfer returned " +
                                    std::to_string(status_list.size()) +
                                    " statuses for " + std::to_string(count) +
                                    " descriptors";
                                if (!settle()) {
                                    wait_error += kUnsafeReuseWarning;
                                }
                                wait_error += LOC_MARK;
                            } else {
                                Status settle_err;
                                if (!AllTerminal(status_list, count) &&
                                    !settle(&status_list, &settle_err)) {
                                    wait_error =
                                        timeout_ms != 0
                                            ? "waitTransfer timed out after " +
                                                  std::to_string(timeout_ms) +
                                                  " ms"
                                            : "waitTransfer returned pending "
                                              "descriptors";
                                    if (!settle_err.ok()) {
                                        wait_error += " (settle failed: " +
                                                      settle_err.ToString() +
                                                      ")";
                                    }
                                    wait_error += kUnsafeReuseWarning;
                                    if (settle_err.ok()) {
                                        wait_error += LOC_MARK;
                                    }
                                } else {
                                    for (size_t i = 0; i < count; ++i) {
                                        states[i] = static_cast<uint8_t>(
                                            status_list[i].s);
                                    }
                                }
                            }
                        }
                    }
                }
                if (!wait_error.empty()) {
                    ThrowStatus(Status::InternalError(wait_error),
                                "transfer_sync_arrays");
                }
                if (!transfer_error.ok()) {
                    ThrowStatus(transfer_error, "transfer_sync_arrays");
                }
                return result;
            },
            "Submit src to dst descriptors in one batch and wait until every "
            "descriptor reaches a terminal state. src, dst and lengths are "
            "one-dimensional uint64 arrays of equal length and must not be "
            "modified until the call returns. Malformed non-empty input is "
            "reported as INVALID for every entry; an empty input that is not "
            "three empty uint64 vectors raises InvalidArgumentError; running "
            "out of batch slots raises TooManyRequests. timeout_ms bounds the "
            "wait in milliseconds; 0 waits without a timeout. At timeout_ms, "
            "queued descriptors are canceled and in-flight descriptors are "
            "asked to stop; pending descriptors drain for up to one RDMA retry "
            "budget (600 ms), and settled descriptors return their terminal "
            "states. A failed submit or wait also drains for up to one RDMA "
            "retry budget (600 ms), canceling whatever still runs at the "
            "deadline; if descriptors are still pending after the drain, the "
            "call raises InternalError warning not to reuse src and dst.",
            py::arg("src"), py::arg("dst"), py::arg("lengths"),
            py::arg("target_id"), py::arg("opcode"), py::arg("timeout_ms") = 0)

        // ---------------------------------------------------------------------
        // notification send/receive
        // ---------------------------------------------------------------------
        .def(
            "send_notifi",
            [](TransferEngine& self, uint64_t target_id,
               const Notification& notifi) {
                py::gil_scoped_release release;
                auto s = self.sendNotification((SegmentID)target_id, notifi);
                ThrowStatus(s, "send_notifi");
            },
            py::arg("target_id"), py::arg("notifi"))

        .def("recv_notifi",
             [](TransferEngine& self) -> std::vector<Notification> {
                 py::gil_scoped_release release;
                 std::vector<Notification> notifi_list;
                 auto s = self.receiveNotification(notifi_list);
                 ThrowStatus(s, "recv_notifi");
                 return notifi_list;
             })

        // ---------------------------------------------------------------------
        // status queries
        // ---------------------------------------------------------------------
        .def(
            "get_transfer_status",
            [](TransferEngine& self, uint64_t batch_id,
               size_t task_id) -> TransferStatus {
                py::gil_scoped_release release;
                TransferStatus st;
                auto s = self.getTransferStatus((BatchID)batch_id, task_id, st);
                ThrowStatus(s, "get_transfer_status");
                return st;
            },
            py::arg("batch_id"), py::arg("task_id"))

        .def(
            "get_transfer_status_list",
            [](TransferEngine& self,
               uint64_t batch_id) -> std::vector<TransferStatus> {
                py::gil_scoped_release release;
                std::vector<TransferStatus> status_list;
                auto s = self.getTransferStatus((BatchID)batch_id, status_list);
                ThrowStatus(s, "get_transfer_status_list");
                return status_list;
            },
            py::arg("batch_id"))

        .def(
            "get_transfer_status_overall",
            [](TransferEngine& self, uint64_t batch_id) -> TransferStatus {
                py::gil_scoped_release release;
                TransferStatus overall;
                auto s = self.getTransferStatus((BatchID)batch_id, overall);
                ThrowStatus(s, "get_transfer_status_overall");
                return overall;
            },
            py::arg("batch_id"));
}
