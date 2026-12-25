#include <nanobind/nanobind.h>
#include <nanobind/stl/optional.h>
#include <nanobind/stl/string.h>
#include <nanobind/stl/string_view.h>
#include <nanobind/stl/tuple.h>
#include <nanobind/stl/vector.h>

#include <cstdint>
#include <cstring>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "compression/cpu_int4_codec.h"
#include "python_buffer.h"

namespace py = nanobind;

namespace mooncake::compression::python {
namespace {

struct InvalidFrameError : std::runtime_error {
    using std::runtime_error::runtime_error;
};

struct BufferTooSmallError : std::runtime_error {
    using std::runtime_error::runtime_error;
};

Int4Dtype ParseDtype(std::string_view name) {
    if (name == "bf16" || name == "bfloat16" || name == "torch.bfloat16") {
        return Int4Dtype::BFloat16;
    }
    if (name == "fp32" || name == "float32" || name == "torch.float32") {
        return Int4Dtype::Float32;
    }
    if (name == "fp16" || name == "float16" || name == "torch.float16") {
        return Int4Dtype::Float16;
    }
    throw py::value_error(
        ("CPU INT4 only supports bf16/fp16/fp32, got: " + std::string(name))
            .c_str());
}

Int4Dtype ParseDtypeInt(int code) {
    if (code == 1) return Int4Dtype::BFloat16;
    if (code == 2) return Int4Dtype::Float32;
    if (code == 3) return Int4Dtype::Float16;
    throw py::value_error(
        "Invalid Int4Dtype integer code (expected 1, 2, or 3)");
}

std::string_view DtypeName(Int4Dtype dtype) {
    switch (dtype) {
        case Int4Dtype::BFloat16:
            return "bf16";
        case Int4Dtype::Float32:
            return "fp32";
        case Int4Dtype::Float16:
            return "fp16";
    }
    return "unknown";
}

void EnsureContiguous(const Py_buffer& view, const char* role) {
    if (view.len < 0) {
        throw py::value_error(
            (std::string(role) + " length must be non-negative").c_str());
    }
    if (!PyBuffer_IsContiguous(&view, 'C')) {
        throw py::value_error(
            (std::string(role) + " must be C-contiguous").c_str());
    }
}

void RaiseFromResult(const Int4CodecResult& res) {
    if (res.ok) return;
    if (res.capacity_error) throw BufferTooSmallError(res.error);
    if (res.format_error) throw InvalidFrameError(res.error);
    throw py::value_error(res.error.c_str());
}

class CpuInt4HostCodec {
   public:
    explicit CpuInt4HostCodec(int threads = 0, std::string_view isa = "auto")
        : threads_(threads == 0 ? DefaultInt4Threads() : threads),
          isa_(ParseInt4Isa(isa)) {
        if (threads_ < 1 || threads_ > 256) {
            throw py::value_error("threads must be in [1, 256]");
        }
    }

    int threads() const { return threads_; }
    std::string isa() const { return std::string(Int4IsaName(isa_)); }
    int isa_code() const { return static_cast<int>(isa_); }
    std::string format_id() const { return kCpuInt4FormatId; }

    py::bytes Encode(
        py::handle source, std::string_view dtype_name,
        uint32_t payload_offset = static_cast<uint32_t>(kInt4HeaderBytes),
        bool compute_crc = true) const {
        const Int4Dtype dtype = ParseDtype(dtype_name);
        PythonBuffer src_buf(source, PyBUF_STRIDES);
        EnsureContiguous(src_buf.view(), "source");
        const size_t raw_bytes = static_cast<size_t>(src_buf.view().len);
        const size_t elem_size = Int4ElementBytes(dtype);
        if (raw_bytes % elem_size != 0) {
            throw py::value_error(
                "source byte size is not a multiple of dtype width");
        }
        const uint64_t count = raw_bytes / elem_size;
        const size_t required = Int4EncodedFrameBytes(count, payload_offset);
        PyObject* py_raw = PyBytes_FromStringAndSize(
            nullptr, static_cast<Py_ssize_t>(required));
        if (!py_raw) throw py::python_error();
        py::bytes out_bytes = py::steal<py::bytes>(py_raw);
        char* out_ptr = PyBytes_AsString(out_bytes.ptr());
        Int4CodecResult res;
        {
            py::gil_scoped_release release;
            res = EncodeInt4FrameInto(src_buf.view().buf, raw_bytes, dtype,
                                      out_ptr, required, threads_, isa_,
                                      payload_offset, compute_crc);
        }
        RaiseFromResult(res);
        return out_bytes;
    }

    size_t EncodeInto(
        py::handle source, py::handle dst, std::string_view dtype_name,
        uint32_t payload_offset = static_cast<uint32_t>(kInt4HeaderBytes),
        bool compute_crc = true) const {
        const Int4Dtype dtype = ParseDtype(dtype_name);
        PythonBuffer src_buf(source, PyBUF_STRIDES);
        PythonBuffer dst_buf(dst, PyBUF_WRITABLE | PyBUF_STRIDES);
        EnsureContiguous(src_buf.view(), "source");
        EnsureContiguous(dst_buf.view(), "destination");
        Int4CodecResult res;
        {
            py::gil_scoped_release release;
            res = EncodeInt4FrameInto(
                src_buf.view().buf, static_cast<size_t>(src_buf.view().len),
                dtype, dst_buf.view().buf,
                static_cast<size_t>(dst_buf.view().len), threads_, isa_,
                payload_offset, compute_crc);
        }
        RaiseFromResult(res);
        return res.bytes_written;
    }

    py::bytes Decode(py::handle frame,
                     std::optional<size_t> max_output = std::nullopt,
                     bool validate_crc = true,
                     std::string_view expected_dtype = "",
                     uint64_t expected_element_count = 0) const {
        PythonBuffer frame_buf(frame, PyBUF_STRIDES);
        EnsureContiguous(frame_buf.view(), "frame");
        Int4FrameHeader hdr;
        std::string err;
        if (!ParseInt4FrameHeader(frame_buf.view().buf,
                                  static_cast<size_t>(frame_buf.view().len),
                                  &hdr, &err)) {
            throw InvalidFrameError(err);
        }
        const size_t out_bytes = static_cast<size_t>(hdr.element_count) *
                                 Int4ElementBytes(hdr.dtype);
        if (max_output.has_value() && out_bytes > *max_output) {
            throw BufferTooSmallError("Decoded byte count exceeds max_output");
        }
        const uint8_t exp_dt =
            expected_dtype.empty()
                ? 0
                : static_cast<uint8_t>(ParseDtype(expected_dtype));
        PyObject* py_raw = PyBytes_FromStringAndSize(
            nullptr, static_cast<Py_ssize_t>(out_bytes));
        if (!py_raw) throw py::python_error();
        py::bytes out_bytes_obj = py::steal<py::bytes>(py_raw);
        char* out_ptr = PyBytes_AsString(out_bytes_obj.ptr());
        if (out_bytes > 0) std::memset(out_ptr, 0, out_bytes);
        Int4CodecResult res;
        {
            py::gil_scoped_release release;
            res = DecodeInt4FrameInto(
                frame_buf.view().buf, static_cast<size_t>(frame_buf.view().len),
                out_ptr, out_bytes, threads_, isa_, validate_crc, exp_dt,
                expected_element_count);
        }
        RaiseFromResult(res);
        return out_bytes_obj;
    }

    size_t DecodeInto(py::handle frame, py::handle dst,
                      bool validate_crc = true,
                      std::string_view expected_dtype = "",
                      uint64_t expected_element_count = 0) const {
        PythonBuffer frame_buf(frame, PyBUF_STRIDES);
        PythonBuffer dst_buf(dst, PyBUF_WRITABLE | PyBUF_STRIDES);
        EnsureContiguous(frame_buf.view(), "frame");
        EnsureContiguous(dst_buf.view(), "destination");
        const uint8_t exp_dt =
            expected_dtype.empty()
                ? 0
                : static_cast<uint8_t>(ParseDtype(expected_dtype));
        Int4CodecResult res;
        {
            py::gil_scoped_release release;
            res = DecodeInt4FrameInto(
                frame_buf.view().buf, static_cast<size_t>(frame_buf.view().len),
                dst_buf.view().buf, static_cast<size_t>(dst_buf.view().len),
                threads_, isa_, validate_crc, exp_dt, expected_element_count);
        }
        RaiseFromResult(res);
        return res.bytes_written;
    }

    size_t DecodeIntoPtr(py::handle frame, uint64_t dst_ptr, size_t dst_bytes,
                         bool validate_crc = true,
                         std::string_view expected_dtype = "",
                         uint64_t expected_element_count = 0) const {
        if (dst_bytes > 0 && dst_ptr == 0) {
            throw py::value_error(
                "dst_ptr must be non-null when dst_bytes > 0");
        }
        PythonBuffer frame_buf(frame, PyBUF_STRIDES);
        EnsureContiguous(frame_buf.view(), "frame");
        const uint8_t exp_dt =
            expected_dtype.empty()
                ? 0
                : static_cast<uint8_t>(ParseDtype(expected_dtype));
        Int4CodecResult res;
        {
            py::gil_scoped_release release;
            res = DecodeInt4FrameInto(
                frame_buf.view().buf, static_cast<size_t>(frame_buf.view().len),
                reinterpret_cast<void*>(static_cast<uintptr_t>(dst_ptr)),
                dst_bytes, threads_, isa_, validate_crc, exp_dt,
                expected_element_count);
        }
        RaiseFromResult(res);
        return res.bytes_written;
    }

    py::list EncodeBatch(
        const std::vector<py::object>& sources,
        const std::vector<std::string>& dtypes,
        uint32_t payload_offset = static_cast<uint32_t>(kInt4HeaderBytes),
        bool compute_crc = true) const {
        if (sources.size() != dtypes.size()) {
            throw py::value_error("sources and dtypes lengths must match");
        }
        std::vector<PythonBuffer> pinned;
        pinned.reserve(sources.size());
        std::vector<py::bytes> frame_objs;
        frame_objs.reserve(sources.size());
        std::vector<Int4FrameEncodeItem> items(sources.size());

        for (size_t i = 0; i < sources.size(); ++i) {
            const Int4Dtype dt = ParseDtype(dtypes[i]);
            pinned.emplace_back(sources[i], PyBUF_STRIDES);
            EnsureContiguous(pinned.back().view(), "source");
            const size_t raw_bytes =
                static_cast<size_t>(pinned.back().view().len);
            const size_t elem_size = Int4ElementBytes(dt);
            if (raw_bytes % elem_size != 0) {
                throw py::value_error(
                    "source byte size is not aligned to dtype width");
            }
            const uint64_t count = raw_bytes / elem_size;
            const size_t required =
                Int4EncodedFrameBytes(count, payload_offset);
            PyObject* py_raw = PyBytes_FromStringAndSize(
                nullptr, static_cast<Py_ssize_t>(required));
            if (!py_raw) throw py::python_error();
            frame_objs.push_back(py::steal<py::bytes>(py_raw));
            char* dst_ptr = PyBytes_AsString(frame_objs.back().ptr());
            items[i] = Int4FrameEncodeItem{
                pinned.back().view().buf, raw_bytes,  dst_ptr, required, dt,
                payload_offset,           compute_crc};
        }

        std::vector<Int4CodecResult> results;
        {
            py::gil_scoped_release release;
            results = EncodeInt4FrameBatchInto(items, threads_, isa_);
        }
        for (const auto& res : results) RaiseFromResult(res);

        py::list out;
        for (size_t i = 0; i < frame_objs.size(); ++i) {
            out.append(std::move(frame_objs[i]));
        }
        return out;
    }

    py::list DecodeIntoBatch(
        const std::vector<py::object>& frames,
        const std::vector<py::object>& dsts, bool validate_crc = true,
        const std::vector<std::string>& expected_dtypes = {},
        const std::vector<uint64_t>& expected_element_counts = {}) const {
        if (frames.size() != dsts.size()) {
            throw py::value_error("frames and dsts lengths must match");
        }
        if (!expected_dtypes.empty() &&
            expected_dtypes.size() != frames.size()) {
            throw py::value_error("expected_dtypes length mismatch");
        }
        if (!expected_element_counts.empty() &&
            expected_element_counts.size() != frames.size()) {
            throw py::value_error("expected_element_counts length mismatch");
        }
        std::vector<PythonBuffer> pinned_src;
        std::vector<PythonBuffer> pinned_dst;
        pinned_src.reserve(frames.size());
        pinned_dst.reserve(dsts.size());
        std::vector<Int4FrameDecodeItem> items(frames.size());

        for (size_t i = 0; i < frames.size(); ++i) {
            pinned_src.emplace_back(frames[i], PyBUF_STRIDES);
            pinned_dst.emplace_back(dsts[i], PyBUF_WRITABLE | PyBUF_STRIDES);
            EnsureContiguous(pinned_src.back().view(), "frame");
            EnsureContiguous(pinned_dst.back().view(), "destination");
            const uint8_t exp_dt =
                expected_dtypes.empty() || expected_dtypes[i].empty()
                    ? 0
                    : static_cast<uint8_t>(ParseDtype(expected_dtypes[i]));
            const uint64_t exp_cnt = expected_element_counts.empty()
                                         ? 0
                                         : expected_element_counts[i];
            items[i] = Int4FrameDecodeItem{
                pinned_src.back().view().buf,
                static_cast<size_t>(pinned_src.back().view().len),
                pinned_dst.back().view().buf,
                static_cast<size_t>(pinned_dst.back().view().len),
                validate_crc,
                exp_dt,
                exp_cnt};
        }

        std::vector<Int4CodecResult> results;
        {
            py::gil_scoped_release release;
            results = DecodeInt4FrameBatchInto(items, threads_, isa_);
        }
        py::list out;
        for (const auto& res : results) {
            const int kind =
                res.ok ? 0
                       : (res.capacity_error ? 2 : (res.format_error ? 1 : 3));
            out.append(
                py::make_tuple(res.ok, res.bytes_written, kind, res.error));
        }
        return out;
    }

    void EncodeRawBatchPtrs(
        const std::vector<std::tuple<uint64_t, uint64_t, uint64_t, int>>& jobs)
        const {
        std::vector<Int4RawEncodeItem> items;
        items.reserve(jobs.size());
        for (const auto& [raw_ptr, payload_ptr, count, dtype_code] : jobs) {
            items.push_back(Int4RawEncodeItem{
                reinterpret_cast<const void*>(static_cast<uintptr_t>(raw_ptr)),
                reinterpret_cast<void*>(static_cast<uintptr_t>(payload_ptr)),
                count, ParseDtypeInt(dtype_code)});
        }
        std::string err;
        bool ok = false;
        {
            py::gil_scoped_release release;
            ok = EncodeInt4RawBatch(items, threads_, isa_, &err);
        }
        if (!ok) throw py::value_error(err.c_str());
    }

    void DecodeRawBatchPtrs(
        const std::vector<std::tuple<uint64_t, uint64_t, uint64_t, int>>& jobs)
        const {
        std::vector<Int4RawDecodeItem> items;
        items.reserve(jobs.size());
        for (const auto& [payload_ptr, raw_ptr, count, dtype_code] : jobs) {
            items.push_back(Int4RawDecodeItem{
                reinterpret_cast<const void*>(
                    static_cast<uintptr_t>(payload_ptr)),
                reinterpret_cast<void*>(static_cast<uintptr_t>(raw_ptr)), count,
                ParseDtypeInt(dtype_code)});
        }
        std::string err;
        bool ok = false;
        {
            py::gil_scoped_release release;
            ok = DecodeInt4RawBatch(items, threads_, isa_, &err);
        }
        if (!ok) throw py::value_error(err.c_str());
    }

   private:
    int threads_;
    Int4CpuIsa isa_;
};

py::dict PyParseHeader(py::handle frame) {
    PythonBuffer buf(frame, PyBUF_STRIDES);
    EnsureContiguous(buf.view(), "frame");
    Int4FrameHeader hdr;
    std::string err;
    if (!ParseInt4FrameHeader(
            buf.view().buf, static_cast<size_t>(buf.view().len), &hdr, &err)) {
        throw InvalidFrameError(err);
    }
    py::dict d;
    d["version"] = hdr.version;
    d["dtype"] = std::string(DtypeName(hdr.dtype));
    d["dtype_code"] = static_cast<int>(hdr.dtype);
    d["flags"] = hdr.flags;
    d["group_size"] = hdr.group_size;
    d["element_count"] = hdr.element_count;
    d["payload_bytes"] = hdr.payload_bytes;
    d["payload_offset"] = hdr.payload_offset;
    d["crc32"] = hdr.crc32;
    d["decoded_bytes"] =
        static_cast<uint64_t>(hdr.element_count) * Int4ElementBytes(hdr.dtype);
    return d;
}

}  // namespace
}  // namespace mooncake::compression::python

NB_MODULE(_cpu_int4, m) {
    using namespace mooncake::compression;
    using namespace mooncake::compression::python;

    m.doc() =
        "Built-in SIMD (AVX-512/AVX2/scalar) transform-free Group64 INT4 CPU "
        "codec";

    py::exception<InvalidFrameError>(m, "InvalidFrameError", PyExc_ValueError);
    py::exception<BufferTooSmallError>(m, "BufferTooSmallError",
                                       PyExc_ValueError);

    m.attr("FORMAT_ID") = kCpuInt4FormatId;
    m.attr("GROUP_SIZE") = kInt4GroupSize;
    m.attr("HEADER_BYTES") = kInt4HeaderBytes;

    m.def(
        "supported_isas",
        []() {
            std::vector<std::string> out;
            for (Int4CpuIsa isa : SupportedInt4Isas()) {
                out.emplace_back(Int4IsaName(isa));
            }
            return out;
        },
        "List CPU INT4 ISAs supported on the current host.");
    m.def("default_threads", &DefaultInt4Threads,
          "Return conservative default thread count for CPU INT4.");
    m.def(
        "default_spin_iters", &DefaultInt4SpinIters,
        "Return default worker/caller spin iterations (0 = park immediately).");
    m.def(
        "default_isa",
        []() { return std::string(Int4IsaName(ResolveDefaultInt4Isa())); },
        "Return active default CPU INT4 ISA name.");
    m.def(
        "payload_size",
        [](uint64_t element_count) { return Int4PayloadBytes(element_count); },
        py::arg("element_count"));
    m.def(
        "encoded_size",
        [](uint64_t element_count,
           uint32_t payload_offset = static_cast<uint32_t>(kInt4HeaderBytes)) {
            if (payload_offset < kInt4HeaderBytes) {
                throw py::value_error("payload_offset must be >= 64");
            }
            return Int4EncodedFrameBytes(element_count, payload_offset);
        },
        py::arg("element_count"),
        py::arg("payload_offset") = static_cast<uint32_t>(kInt4HeaderBytes));
    m.def("parse_header", &PyParseHeader, py::arg("frame"));

    py::class_<CpuInt4HostCodec>(m, "CpuInt4HostCodec")
        .def(py::init<int, std::string_view>(), py::arg("threads") = 0,
             py::arg("isa") = "auto")
        .def_prop_ro("threads", &CpuInt4HostCodec::threads)
        .def_prop_ro("isa", &CpuInt4HostCodec::isa)
        .def_prop_ro("isa_code", &CpuInt4HostCodec::isa_code)
        .def("format_id", &CpuInt4HostCodec::format_id)
        .def(
            "encode", &CpuInt4HostCodec::Encode, py::arg("source"),
            py::arg("dtype"),
            py::arg("payload_offset") = static_cast<uint32_t>(kInt4HeaderBytes),
            py::arg("compute_crc") = true)
        .def(
            "encode_into", &CpuInt4HostCodec::EncodeInto, py::arg("source"),
            py::arg("dst"), py::arg("dtype"),
            py::arg("payload_offset") = static_cast<uint32_t>(kInt4HeaderBytes),
            py::arg("compute_crc") = true)
        .def("decode", &CpuInt4HostCodec::Decode, py::arg("frame"),
             py::arg("max_output") = std::nullopt,
             py::arg("validate_crc") = true, py::arg("expected_dtype") = "",
             py::arg("expected_element_count") = 0)
        .def("decode_into", &CpuInt4HostCodec::DecodeInto, py::arg("frame"),
             py::arg("dst"), py::arg("validate_crc") = true,
             py::arg("expected_dtype") = "",
             py::arg("expected_element_count") = 0)
        .def("decode_into_ptr", &CpuInt4HostCodec::DecodeIntoPtr,
             py::arg("frame"), py::arg("dst_ptr"), py::arg("dst_bytes"),
             py::arg("validate_crc") = true, py::arg("expected_dtype") = "",
             py::arg("expected_element_count") = 0)
        .def(
            "encode_batch", &CpuInt4HostCodec::EncodeBatch, py::arg("sources"),
            py::arg("dtypes"),
            py::arg("payload_offset") = static_cast<uint32_t>(kInt4HeaderBytes),
            py::arg("compute_crc") = true)
        .def("decode_into_batch", &CpuInt4HostCodec::DecodeIntoBatch,
             py::arg("frames"), py::arg("dsts"), py::arg("validate_crc") = true,
             py::arg("expected_dtypes") = std::vector<std::string>{},
             py::arg("expected_element_counts") = std::vector<uint64_t>{})
        .def("encode_raw_batch_ptrs", &CpuInt4HostCodec::EncodeRawBatchPtrs,
             py::arg("jobs"))
        .def("decode_raw_batch_ptrs", &CpuInt4HostCodec::DecodeRawBatchPtrs,
             py::arg("jobs"));
}
