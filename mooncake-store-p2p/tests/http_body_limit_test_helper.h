#pragma once

#include <chrono>
#include <string>

#include <gtest/gtest.h>
#include <ylt/coro_http/coro_http_client.hpp>

#include "http_body_limit.h"

namespace mooncake::testing {

inline void ExpectOversizedPostRejected(const std::string& url) {
    SCOPED_TRACE(url);
    coro_http::coro_http_client client;
    client.set_req_timeout(std::chrono::seconds(3));
    // Send only the headers. The server must reject before reading the body.
    ASSERT_TRUE(client.add_header("Content-Length",
                                  std::to_string(kMaxHttpBodyBytes + 1)));
    const auto resp =
        client.post(url, "", coro_http::req_content_type::octet_stream);
    ASSERT_FALSE(resp.net_err) << resp.net_err.message();
    ASSERT_EQ(resp.status, 400);
    EXPECT_EQ(resp.resp_body, "invalid http content length");
}

}  // namespace mooncake::testing
