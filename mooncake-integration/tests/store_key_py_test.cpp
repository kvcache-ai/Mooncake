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

#include <iostream>
#include <map>
#include <string>

#include <Python.h>
#include <nanobind/nanobind.h>
#include <nanobind/stl/map.h>
#include <nanobind/stl/string.h>

#include "store/store_key_py.h"

namespace py = nanobind;

// nanobind initializes its internals only when an NB_MODULE is imported.
// An embedded interpreter that never imports one segfaults on nb::bytes /
// cast / isinstance. Register a no-op module and import it after
// Py_Initialize so those APIs are safe — same pattern the real _store
// module gets for free when Python loads it.
NB_MODULE(store_key_py_test_nb, m) { (void)m; }

namespace {

// hashlib.sha256(b"image").digest(). Byte 2 is 0xd6, which is not UTF-8.
std::string Sha256ImageKey() {
    return std::string(
        "\x61\x05\xd6\xcc\x76\xaf\x40\x03"
        "\x25\xe9\x4d\x58\x8c\xe5\x11\xbe"
        "\x5b\xfd\xbb\x73\xb4\x37\xdc\x51"
        "\xec\xa4\x39\x17\xd7\xa4\x3e\x3d",
        32);
}

const char* TypeName(const py::handle& obj) {
    return Py_TYPE(obj.ptr())->tp_name;
}

std::string BytesPayload(const py::handle& obj) {
    char* data = nullptr;
    Py_ssize_t size = 0;
    if (PyBytes_AsStringAndSize(obj.ptr(), &data, &size) != 0) {
        throw py::python_error();
    }
    return std::string(data, static_cast<size_t>(size));
}

bool InitNanobindForEmbed() {
    // Must run before Py_Initialize*.
    if (PyImport_AppendInittab("store_key_py_test_nb",
                               PyInit_store_key_py_test_nb) == -1) {
        std::cerr << "PyImport_AppendInittab failed\n";
        return false;
    }
    Py_InitializeEx(/*initsigs=*/0);
    if (!Py_IsInitialized()) {
        std::cerr << "failed to initialize Python\n";
        return false;
    }
    PyObject* mod = PyImport_ImportModule("store_key_py_test_nb");
    if (mod == nullptr) {
        PyErr_Print();
        std::cerr << "failed to import store_key_py_test_nb (nanobind init)\n";
        return false;
    }
    Py_DECREF(mod);
    return true;
}

}  // namespace

int main() {
    // Unbuffered so a later crash still leaves breadcrumbs in CTest logs.
    std::cout.setf(std::ios::unitbuf);
    std::cerr.setf(std::ios::unitbuf);

    if (!InitNanobindForEmbed()) {
        return 1;
    }

    int failures = 0;
    const auto expect = [&failures](bool condition, const char* message) {
        if (!condition) {
            std::cerr << message << '\n';
            ++failures;
        }
    };

    try {
        const py::object text_key = mooncake::StoreKeyToPy("mooncake_key");
        std::cout << "utf8 key -> " << TypeName(text_key) << '\n';
        expect(py::isinstance<py::str>(text_key), "utf8 key must be str");
        expect(!py::isinstance<py::bytes>(text_key),
               "utf8 key must not be bytes");
        expect(py::cast<std::string>(text_key) == "mooncake_key",
               "utf8 key must round-trip");

        const std::string binary = Sha256ImageKey();
        expect(binary.size() == 32 &&
                   static_cast<unsigned char>(binary[2]) == 0xd6,
               "fixture must be the reported sha256 digest");
        const py::object binary_key = mooncake::StoreKeyToPy(binary);
        std::cout << "sha256 key -> " << TypeName(binary_key) << '\n';
        expect(py::isinstance<py::bytes>(binary_key),
               "binary key must be bytes");
        expect(!py::isinstance<py::str>(binary_key),
               "binary key must not be str");
        // nanobind's std::string caster only accepts str; read bytes via the C
        // API so the payload check does not throw std::bad_cast.
        expect(BytesPayload(binary_key) == binary,
               "binary key must keep its bytes");

        const std::string embedded_nul("a\0b", 3);
        const py::object nul_key = mooncake::StoreKeyToPy(embedded_nul);
        std::cout << "embedded nul -> " << TypeName(nul_key) << '\n';
        expect(py::isinstance<py::str>(nul_key),
               "nul inside utf8 must stay str");
        expect(py::cast<std::string>(nul_key) == embedded_nul,
               "nul inside utf8 must be preserved");

        py::dict batch;
        batch[text_key] = 1;
        batch[binary_key] = 2;
        std::cout << "batch size -> " << batch.size() << '\n';
        expect(batch.size() == 2, "one binary key must not drop the other key");
        expect(py::cast<int>(batch["mooncake_key"]) == 1,
               "str key lookup failed");
        expect(
            py::cast<int>(batch[py::bytes(binary.data(), binary.size())]) == 2,
            "bytes key lookup failed");

        // Returning std::map<std::string, ...> still UTF-8-encodes keys. With
        // nanobind that failure may surface as python_error or cast_error —
        // both mean reject.
        bool map_caster_rejects_binary = false;
        try {
            py::object mapped =
                py::cast(std::map<std::string, int>{{binary, 1}});
            (void)mapped;
        } catch (const py::python_error& error) {
            map_caster_rejects_binary = true;
            std::cout << "map caster -> " << error.what() << '\n';
        } catch (const std::exception& error) {
            map_caster_rejects_binary = true;
            std::cout << "map caster -> " << error.what() << '\n';
        }
        expect(map_caster_rejects_binary,
               "std::map caster must still reject a binary key");
    } catch (const py::python_error& error) {
        std::cerr << "python error: " << error.what() << '\n';
        ++failures;
    } catch (const std::exception& error) {
        std::cerr << "error: " << error.what() << '\n';
        ++failures;
    }

    if (Py_IsInitialized()) {
        Py_FinalizeEx();
    }

    if (failures != 0) {
        std::cerr << failures << " check(s) failed\n";
        return 1;
    }
    std::cout << "ok\n";
    return 0;
}
