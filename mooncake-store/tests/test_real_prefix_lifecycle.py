import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "mooncake-store/src/real_client.cpp"


def extract_function(source, signature):
    start = source.index(signature)
    opening = source.index("{", start)
    depth = 1
    end = opening + 1
    while depth:
        depth += (source[end] == "{") - (source[end] == "}")
        end += 1
    return source[start:end]


HARNESS = r"""
#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <vector>
using namespace std::chrono_literals;
enum class ErrorCode { INTERNAL_ERROR = -1 };
int toInt(ErrorCode code) { return static_cast<int>(code); }
struct Result {
    explicit operator bool() const { return true; }
    ErrorCode error() const { return ErrorCode::INTERNAL_ERROR; }
};
struct Client {
    std::promise<void> entered, resume;
    std::future<void> resumed = resume.get_future();
    Result RegisterKvcsKeyPrefixes(const std::vector<std::string>&) {
        entered.set_value();
        resumed.wait();
        return {};
    }
};
class RealClient {
public:
    std::shared_mutex dummy_client_mutex_;
    std::atomic<bool> closed_{false}, released_{false};
    std::shared_ptr<Client> client_ = std::make_shared<Client>();
    std::shared_ptr<Client> SafeClient();
    int register_key_prefixes(const std::vector<std::string>& prefixes);
    void close() {
        closed_.store(true, std::memory_order_release);
        std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
        client_.reset();
        released_ = true;
    }
};
"""

CASE = r"""
int main() {
    RealClient owner;
    auto client = owner.client_;
    auto registration = std::async(std::launch::async, [&] {
        return owner.register_key_prefixes({"model@group:0@"});
    });
    client->entered.get_future().wait();
    auto closing = std::async(std::launch::async, [&] { owner.close(); });
    while (!owner.closed_.load(std::memory_order_acquire))
        std::this_thread::yield();
    const bool blocked = closing.wait_for(100ms) == std::future_status::timeout;
    const bool retained = !owner.released_.load();
    client->resume.set_value();
    const int result = registration.get();
    closing.get();
    if (!blocked || !retained || result != 0) return 1;
    if (owner.register_key_prefixes({"model@group:0@"}) == 0) return 2;
    return 0;
}
"""


class RealPrefixLifecycleTest(unittest.TestCase):
    def test_registration_holds_teardown_lock_until_rpc_returns(self):
        compiler = shutil.which(os.environ.get("CXX", "c++"))
        if compiler is None:
            self.skipTest("Requires a C++20 compiler")
        source = SOURCE.read_text()
        functions = []
        signature = "std::shared_ptr<Client> RealClient::SafeClient()"
        if signature in source:
            functions.append(extract_function(source, signature))
        functions.append(
            extract_function(source, "int RealClient::register_key_prefixes(")
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            cpp = path / "prefix-lifecycle.cpp"
            binary = path / "prefix-lifecycle"
            cpp.write_text(HARNESS + "\n".join(functions) + CASE)
            subprocess.run(
                [
                    compiler,
                    "-std=c++20",
                    "-pthread",
                    "-fsanitize=address,undefined",
                    "-fno-omit-frame-pointer",
                    str(cpp),
                    "-o",
                    str(binary),
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            result = subprocess.run(
                [str(binary)], capture_output=True, text=True, timeout=20
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
