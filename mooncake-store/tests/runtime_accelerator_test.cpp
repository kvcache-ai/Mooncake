#include "device/runtime_accelerator.h"

#include <cstring>
#include <span>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

namespace mooncake::device {
namespace {

class FakeAcceleratorDevice final : public AcceleratorDevice {
   public:
    FakeAcceleratorDevice(AcceleratorVendor vendor, const void* device_ptr,
                          int32_t device_id)
        : vendor_(vendor), device_ptr_(device_ptr), device_id_(device_id) {}

    AcceleratorVendor Vendor() const override { return vendor_; }

    bool Available(bool ensure = false) const override {
        (void)ensure;
        return true;
    }

    PointerInfo QueryPointer(const void* ptr) const override {
        ++query_count_;
        if (ptr != device_ptr_) {
            return PointerInfo{.kind = MemoryKind::kHost, .device_id = -1};
        }
        return PointerInfo{.kind = MemoryKind::kDevice,
                           .device_id = device_id_};
    }

    int32_t CurrentDeviceId() const override { return current_device_id_; }

    void SetContext(int32_t device_id) const override {
        current_device_id_ = device_id;
    }

    bool Copy(void* dst, const void* src, size_t size,
              CopyDirection direction) const override {
        last_direction_ = direction;
        std::memcpy(dst, src, size);
        return copy_succeeds_;
    }

    bool CopyBatch(std::span<const CopyRange> ranges,
                   CopyDirection direction) const override {
        batches.emplace_back(direction, ranges.size());
        return AcceleratorDevice::CopyBatch(ranges, direction);
    }

    mutable std::vector<std::pair<CopyDirection, size_t>> batches;

    PinnedHostBuffer AllocatePinnedHost(size_t size) const override {
        (void)size;
        return PinnedHostBuffer();
    }

    bool SynchronizeEvent(void* event) const override {
        last_event_ = event;
        return event_succeeds_;
    }
    void set_event_succeeds(bool succeeds) { event_succeeds_ = succeeds; }
    void* last_event() const { return last_event_; }
    void set_copy_succeeds(bool succeeds) { copy_succeeds_ = succeeds; }
    int32_t current_device_id() const { return current_device_id_; }
    CopyDirection last_direction() const { return last_direction_; }
    int query_count() const { return query_count_; }

   private:
    AcceleratorVendor vendor_;
    const void* device_ptr_;
    int32_t device_id_;
    mutable int32_t current_device_id_ = -1;
    mutable CopyDirection last_direction_ = CopyDirection::kAuto;
    mutable bool copy_succeeds_ = true;
    mutable int query_count_ = 0;
    bool event_succeeds_ = false;
    mutable void* last_event_ = nullptr;
};

TEST(RuntimeAcceleratorTest, CopyAutoBatchesConsecutiveRangesByDirection) {
    char device_byte = 0;
    FakeAcceleratorDevice device(AcceleratorVendor::kNvidia, &device_byte, 7);
    RuntimeAccelerator runtime_accelerator({&device});

    char first = 'a', second = 'b', last = 'c';
    char read1 = 0, read2 = 0;
    const std::vector<CopyRange> ranges = {{&device_byte, &first, 1},
                                           {&device_byte, &second, 1},
                                           {&read1, &device_byte, 1},
                                           {&read2, &device_byte, 1},
                                           {&device_byte, &last, 1}};
    ASSERT_TRUE(runtime_accelerator.CopyAuto(ranges));

    // The last write is a run of one and goes through Copy().
    const std::vector<std::pair<CopyDirection, size_t>> expected = {
        {CopyDirection::kHostToDevice, 2}, {CopyDirection::kDeviceToHost, 2}};
    EXPECT_EQ(device.batches, expected);
    EXPECT_EQ(device.last_direction(), CopyDirection::kHostToDevice);
    EXPECT_EQ(device.current_device_id(), 7);
    EXPECT_EQ(read1, 'b');
    EXPECT_EQ(read2, 'b');
    EXPECT_EQ(device_byte, 'c');
}

TEST(RuntimeAcceleratorTest, ProducerEventRequiresARecognizingRuntime) {
    char buffer = 0;
    char event = 0;
    FakeAcceleratorDevice first(AcceleratorVendor::kNvidia, &buffer, 0);
    FakeAcceleratorDevice second(AcceleratorVendor::kAscend, &buffer, 0);
    RuntimeAccelerator runtime({&first, &second});
    EXPECT_FALSE(runtime.SynchronizeEvent(nullptr));
    EXPECT_EQ(first.last_event(), nullptr);
    EXPECT_FALSE(runtime.SynchronizeEvent(&event));
    EXPECT_EQ(first.last_event(), &event);
    EXPECT_EQ(second.last_event(), &event);
    second.set_event_succeeds(true);
    EXPECT_TRUE(runtime.SynchronizeEvent(&event));
    EXPECT_FALSE(RuntimeAccelerator{}.SynchronizeEvent(&event));
}

TEST(RuntimeAcceleratorTest, FindDeviceForPointerReturnsMatchingDevice) {
    char device_byte = 'd';
    FakeAcceleratorDevice device(AcceleratorVendor::kNvidia, &device_byte, 7);
    RuntimeAccelerator runtime_accelerator({&device});

    PointerInfo info;
    auto* found = runtime_accelerator.FindDeviceForPointer(&device_byte, &info);

    EXPECT_EQ(found, &device);
    EXPECT_EQ(info.kind, MemoryKind::kDevice);
    EXPECT_EQ(info.device_id, 7);
}

TEST(RuntimeAcceleratorTest, FindDeviceForPointerSkipsNullPointerQueries) {
    char device_byte = 'd';
    FakeAcceleratorDevice device(AcceleratorVendor::kNvidia, &device_byte, 0);
    RuntimeAccelerator runtime_accelerator({&device});

    EXPECT_EQ(runtime_accelerator.FindDeviceForPointer(nullptr), nullptr);
    EXPECT_EQ(device.query_count(), 0);
}

TEST(RuntimeAcceleratorTest, CopyToHostUsesDeviceToHostCopy) {
    char src[] = "abc";
    char dst[sizeof(src)] = {};
    FakeAcceleratorDevice device(AcceleratorVendor::kNvidia, src, 3);
    RuntimeAccelerator runtime_accelerator({&device});

    EXPECT_TRUE(runtime_accelerator.CopyToHost(dst, src, sizeof(src)));

    EXPECT_STREQ(dst, src);
    EXPECT_EQ(device.current_device_id(), 3);
    EXPECT_EQ(device.last_direction(), CopyDirection::kDeviceToHost);
}

TEST(RuntimeAcceleratorTest, CopyFromHostUsesHostToDeviceCopy) {
    char src[] = "abc";
    char dst[sizeof(src)] = {};
    FakeAcceleratorDevice device(AcceleratorVendor::kNvidia, dst, 4);
    RuntimeAccelerator runtime_accelerator({&device});

    EXPECT_TRUE(runtime_accelerator.CopyFromHost(dst, src, sizeof(src)));

    EXPECT_STREQ(dst, src);
    EXPECT_EQ(device.current_device_id(), 4);
    EXPECT_EQ(device.last_direction(), CopyDirection::kHostToDevice);
}

TEST(RuntimeAcceleratorTest, CopyAutoFallsBackToMemcpyForHostPointers) {
    char src[] = "abc";
    char dst[sizeof(src)] = {};
    RuntimeAccelerator runtime_accelerator;

    EXPECT_TRUE(runtime_accelerator.CopyAuto(dst, src, sizeof(src)));

    EXPECT_STREQ(dst, src);
}

TEST(RuntimeAcceleratorTest, CopyAutoUsesDestinationDeviceContext) {
    char src[] = "abc";
    char dst[sizeof(src)] = {};
    FakeAcceleratorDevice device(AcceleratorVendor::kNvidia, dst, 5);
    RuntimeAccelerator runtime_accelerator({&device});

    EXPECT_TRUE(runtime_accelerator.CopyAuto(dst, src, sizeof(src)));

    EXPECT_STREQ(dst, src);
    EXPECT_EQ(device.current_device_id(), 5);
    EXPECT_EQ(device.last_direction(), CopyDirection::kAuto);
}

TEST(RuntimeAcceleratorTest, CopyAutoUsesSourceDeviceForDeviceToHost) {
    char src[] = "abc";
    char dst[sizeof(src)] = {};
    FakeAcceleratorDevice device(AcceleratorVendor::kNvidia, src, 6);
    RuntimeAccelerator runtime_accelerator({&device});

    EXPECT_TRUE(runtime_accelerator.CopyAuto(dst, src, sizeof(src)));

    EXPECT_STREQ(dst, src);
    EXPECT_EQ(device.current_device_id(), 6);
    EXPECT_EQ(device.last_direction(), CopyDirection::kAuto);
}

TEST(RuntimeAcceleratorTest, CopyAutoReportsDeviceCopyFailure) {
    char src[] = "abc";
    char dst[sizeof(src)] = {};
    FakeAcceleratorDevice device(AcceleratorVendor::kNvidia, dst, 5);
    device.set_copy_succeeds(false);
    RuntimeAccelerator runtime_accelerator({&device});

    EXPECT_FALSE(runtime_accelerator.CopyAuto(dst, src, sizeof(src)));
}

TEST(RuntimeAcceleratorTest, CopyAutoRejectsCrossRuntimeDevicePairs) {
    char src[] = "abc";
    char dst[sizeof(src)] = {};
    FakeAcceleratorDevice src_device(AcceleratorVendor::kNvidia, src, 1);
    FakeAcceleratorDevice dst_device(AcceleratorVendor::kAscend, dst, 2);
    RuntimeAccelerator runtime_accelerator({&src_device, &dst_device});

    EXPECT_FALSE(runtime_accelerator.CopyAuto(dst, src, sizeof(src)));

    // Neither device was asked to copy across runtimes.
    EXPECT_EQ(src_device.current_device_id(), -1);
    EXPECT_EQ(dst_device.current_device_id(), -1);
}

}  // namespace
}  // namespace mooncake::device
