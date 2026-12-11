// Test-only LD_PRELOAD library for test_s3_cuobject_offload.py. The owner runs
// in a fresh process so neither transport quarantine nor hooks leak across
// tests.
#include <cuobjclient.h>
#include <curl/curl.h>
#include <dlfcn.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>

namespace {
std::atomic<bool> armed{false};
std::string failed_key;
std::string next_key;
std::string loopback_url;
bool fail_fence = false;
std::atomic<int> confirmed_resets{0};
std::atomic<int> next_key_puts{0};

template <typename Fn>
Fn original(void* library, const char* name) {
    auto symbol = dlsym(library, name);
    if (!symbol) {
        std::fprintf(stderr, "cuObject test hook could not resolve %s\n", name);
        std::abort();
    }
    return reinterpret_cast<Fn>(symbol);
}
}  // namespace

// Called once in a fresh test child, before opening its offload owner.
extern "C" void cuobject_test_arm(const char* failed, const char* next,
                                  int port, int unconfirmed) {
    failed_key = failed;
    next_key = next;
    loopback_url = "http://127.0.0.1:" + std::to_string(port) + "/failed-put";
    fail_fence = unconfirmed != 0;
    armed.store(true);
}

extern "C" int cuobject_test_confirmed_resets() {
    return confirmed_resets.load();
}

extern "C" int cuobject_test_next_key_puts() { return next_key_puts.load(); }

extern "C" CURLcode curl_easy_perform(CURL* handle) {
    static auto perform =
        original<decltype(&curl_easy_perform)>(RTLD_NEXT, "curl_easy_perform");
    if (!armed.load()) return perform(handle);
    char* url = nullptr;
    char* method = nullptr;
    if (curl_easy_getinfo(handle, CURLINFO_EFFECTIVE_URL, &url) != CURLE_OK ||
        curl_easy_getinfo(handle, CURLINFO_EFFECTIVE_METHOD, &method) !=
            CURLE_OK ||
        !url || !method || std::string_view(method) != "PUT")
        return perform(handle);

    // The physical filename includes Mooncake's encoded tenant prefix ahead
    // of the unique logical key. Match the UUID-bearing suffix only.
    const std::string_view full_url(url);
    const auto path = full_url.substr(0, full_url.find('?'));
    const auto leaf = path.substr(path.rfind('/') + 1);
    if (leaf.ends_with(next_key)) ++next_key_puts;
    if (!leaf.ends_with(failed_key)) return perform(handle);

    // Only this key's PUT goes to the test's loopback HTTP 503 responder.
    // The real control plane still handles the error and resets the real token.
    const std::string previous_url(url);
    if (curl_easy_setopt(handle, CURLOPT_URL, loopback_url.c_str()) != CURLE_OK)
        return CURLE_FAILED_INIT;
    const auto result = perform(handle);
    if (curl_easy_setopt(handle, CURLOPT_URL, previous_url.c_str()) != CURLE_OK)
        return CURLE_FAILED_INIT;
    return result;
}

cuObjErr_t cuObjClient::cuMemObjPutRDMAToken(char* token, int code) {
    // The NIXL plugin loads the SDK locally. Resolve the overload on the
    // actual SDK shared object used by this test build.
    static void* sdk =
        dlopen(MOONCAKE_TEST_CUOBJECT_SDK, RTLD_LAZY | RTLD_NOLOAD);
    if (!sdk) std::abort();
    using ReturnToken = cuObjErr_t (*)(cuObjClient*, char*, int);
    static auto finish = original<ReturnToken>(
        sdk, "_ZN11cuObjClient20cuMemObjPutRDMATokenEPci");
    const auto result = finish(this, token, code);
    if (armed.load() && code == CU_OBJ_RDMA_RESET_TOKEN &&
        result == CU_OBJ_SUCCESS) {
        ++confirmed_resets;
        // Drain real DMA even when simulating an unconfirmed fence to the
        // owner.
        if (fail_fence) return CU_OBJ_RESET_FAIL;
    }
    return result;
}
