#include <brpc/channel.h>
#include <gtest/gtest.h>

#include <memory>
#include <optional>

#include "brpc_fast_smoke.fast.h"

namespace {
using namespace brpc_fast_pb::mooncake::smoke;

TEST(BrpcFastSmoke, OptionalPresenceAndUnknownTags) {
    Reply reply;
    for (auto value : {std::optional<int>{0}, std::optional<int>{}}) {
        ExtendedReply newer;
        newer.error_code = value;
        newer.epoch = 300;
        newer.checksum = 42;
        newer.nested.emplace().error_code = 7;
        newer.numa_node = value;

        butil::IOBuf wire;
        ASSERT_TRUE(brpc_fast::EncodeToIOBuf(newer, &wire));
        ExtendedReply decoded;
        ASSERT_TRUE(brpc_fast::DecodeFromIOBuf(wire, decoded));
        EXPECT_EQ(decoded.epoch, newer.epoch);
        EXPECT_EQ(decoded.checksum, newer.checksum);
        ASSERT_TRUE(decoded.nested);
        EXPECT_EQ(decoded.nested->error_code, 7);

        ASSERT_TRUE(brpc_fast::DecodeFromIOBuf(wire, reply));
        EXPECT_EQ(reply.error_code, value);
        EXPECT_EQ(reply.numa_node, value);
    }
}

class EchoImpl final : public Echo {
    brpc_fast::RpcStatus RoundTrip(const brpc_fast::RpcContext&,
                                   const Reply& request,
                                   Reply& response) override {
        response = request;
        return brpc_fast::RpcStatus::Ok();
    }
};

// Simulate an older server that knows the service but not the new method.
class OldService final : public NewService {
    void RegisterMethods(brpc_fast::detail::FastMethodRegistry&) override {}
};

TEST(BrpcFastSmoke, LoopbackAndUnregisteredMethod) {
    brpc_fast::FastServer server;
    ASSERT_TRUE(server.AddService(std::make_unique<EchoImpl>()).ok());
    ASSERT_TRUE(server.AddService(std::make_unique<OldService>()).ok());
    ASSERT_TRUE(server.Start("127.0.0.1:0").ok());

    brpc::Channel channel;
    brpc::ChannelOptions options;
    options.protocol = brpc::PROTOCOL_BAIDU_STD;
    options.timeout_ms = 5000;
    options.max_retry = 0;
    ASSERT_EQ(channel.Init(server.listen_address(), &options), 0);

    Reply request, response;
    request.error_code = 0;
    ASSERT_TRUE(Echo_Stub(&channel).RoundTrip(request, response).ok());
    EXPECT_EQ(response.error_code, 0);
    EXPECT_EQ(response.numa_node, std::nullopt);
    EXPECT_EQ(NewService_Stub(&channel).NewMethod(request, response).code,
              brpc::ENOMETHOD);
}
}  // namespace
