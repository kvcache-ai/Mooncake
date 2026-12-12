#pragma once

#include <nanobind/nanobind.h>
#include <nanobind/stl/shared_ptr.h>
#include <nanobind/stl/string.h>
#include <nanobind/stl/vector.h>

#include "range_template.h"

namespace mooncake::reshard::kv_cache {

template <typename Snapshot, typename Store, typename ValidateSnapshot>
void bind_range_templates(nanobind::module_ &module,
                          nanobind::class_<Store> &store,
                          ValidateSnapshot validate) {
    namespace nb = nanobind;
    using Handle = std::shared_ptr<RangeTemplate>;
    nb::class_<RangeTemplate>(module, "RangedReadTemplate",
                              "Immutable address-free ranged-read geometry")
        .def_prop_ro("range_count",
                     [](const RangeTemplate &t) { return t.sizes.size(); });
    store
        .def(
            "prepare_get_into_ranges_template",
            [](Store &, std::vector<size_t> dst, std::vector<size_t> src,
               std::vector<size_t> sizes) {
                nb::gil_scoped_release release;
                return std::make_shared<RangeTemplate>(
                    std::move(dst), std::move(src), std::move(sizes));
            },
            nb::arg("destinations"), nb::arg("sources"), nb::arg("sizes"),
            "Compile relative byte ranges without retaining keys or addresses.")
        .def(
            "get_into_ranges_from_template",
            [validate](Store &owner, const std::shared_ptr<Snapshot> &snapshot,
                       const std::vector<Handle> &templates,
                       const std::vector<uintptr_t> &buffer_ptrs,
                       const std::vector<size_t> &buffer_indices,
                       const std::vector<std::string> &keys,
                       const std::vector<size_t> &translations) {
                validate(owner, snapshot);
                nb::gil_scoped_release release;
                return read_range_templates(
                    [&](const auto &...args) {
                        return snapshot->get_into_ranges(args...);
                    },
                    templates, buffer_ptrs, buffer_indices, keys, translations);
            },
            nb::arg("snapshot"), nb::arg("templates"), nb::arg("buffer_ptrs"),
            nb::arg("buffer_indices"), nb::arg("keys"), nb::arg("translations"),
            "Read translated templates and report exact completion per "
            "object.");
}
}  // namespace mooncake::reshard::kv_cache
