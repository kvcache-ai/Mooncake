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

package tests

import (
	"bytes"
	"os"
	"strconv"
	"testing"
	"unsafe"

	store "github.com/kvcache-ai/Mooncake/mooncake-store/go/mooncakestore"
)

// These tests drive a standalone (dummy) client. They need a master and a
// RealClient service in front of it:
//
//	mooncake_master --port 50051 --enable_http_metadata_server=true
//	mooncake_client --host 127.0.0.1 --port 50052 \
//	  --master_server_address 127.0.0.1:50051 \
//	  --metadata_server http://127.0.0.1:18080/metadata \
//	  --global_segment_size 1GB --protocol tcp
//
// MC_REAL_CLIENT_ADDR=127.0.0.1:50052 go test -v -run TestDummy ./tests/...
//
// Without MC_REAL_CLIENT_ADDR the tests skip, so the embedded-mode tests keep
// working when no RealClient service is running.

func envBytes(key string, fallback uint64) uint64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			return n
		}
	}
	return fallback
}

func setupDummyStore(t *testing.T) *store.Store {
	t.Helper()

	addr := os.Getenv("MC_REAL_CLIENT_ADDR")
	if addr == "" {
		t.Skip("MC_REAL_CLIENT_ADDR not set; skipping standalone client tests")
	}

	s, err := store.New()
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	memPool := envBytes("MC_DUMMY_MEM_POOL_SIZE", 1<<30)      // 1 GB
	localBuf := envBytes("MC_DUMMY_LOCAL_BUFFER_SIZE", 1<<28) // 256 MB
	// An empty path is resolved by the C side: explicit value, then
	// MOONCAKE_IPC_SOCKET_PATH, then @mooncake_client_<port>.sock.
	if err := s.SetupDummy(memPool, localBuf, addr, ""); err != nil {
		s.Close()
		t.Fatalf("SetupDummy(%s) failed: %v", addr, err)
	}
	return s
}

// bytesAt aliases a buffer taken from the shared memory pool. The memory is
// allocated by the C side, not on the Go heap, so the GC never moves it.
func bytesAt(addr uintptr, size uint64) []byte {
	return unsafe.Slice((*byte)(unsafe.Pointer(addr)), int(size))
}

func TestDummyAllocFree(t *testing.T) {
	s := setupDummyStore(t)
	defer s.Close()

	ptr, err := s.Alloc(4096)
	if err != nil {
		t.Fatalf("Alloc() failed: %v", err)
	}
	if ptr == 0 {
		t.Fatal("Alloc() returned null address")
	}

	buf := bytesAt(ptr, 4096)
	copy(buf, []byte("shared memory"))
	if !bytes.HasPrefix(buf, []byte("shared memory")) {
		t.Fatal("writes to the allocated buffer did not land")
	}

	// The pool hands out plain shared memory: it must be registered before a
	// zero-copy put or get can use it.
	if err := s.RegisterBuffer(ptr, 4096); err != nil {
		t.Fatalf("RegisterBuffer() failed: %v", err)
	}

	if err := s.Free(ptr); err != nil {
		t.Fatalf("Free() failed: %v", err)
	}
}

func TestDummyPutGetRoundTrip(t *testing.T) {
	s := setupDummyStore(t)
	defer s.Close()

	key := "test_go_dummy_roundtrip"
	value := []byte("hello from go dummy client")

	src, err := s.Alloc(uint64(len(value)))
	if err != nil {
		t.Fatalf("Alloc(src) failed: %v", err)
	}
	defer func() { _ = s.Free(src) }()
	copy(bytesAt(src, uint64(len(value))), value)
	if err := s.RegisterBuffer(src, uint64(len(value))); err != nil {
		t.Fatalf("RegisterBuffer(src) failed: %v", err)
	}

	if err := s.PutFrom(key, src, uint64(len(value)), nil); err != nil {
		t.Fatalf("PutFrom() failed: %v", err)
	}

	exists, err := s.Exists(key)
	if err != nil {
		t.Fatalf("Exists() failed: %v", err)
	}
	if !exists {
		t.Fatal("expected key to exist after PutFrom")
	}

	size, err := s.GetSize(key)
	if err != nil {
		t.Fatalf("GetSize() failed: %v", err)
	}
	if size != int64(len(value)) {
		t.Fatalf("expected size=%d, got %d", len(value), size)
	}

	dst, err := s.Alloc(uint64(size))
	if err != nil {
		t.Fatalf("Alloc(dst) failed: %v", err)
	}
	defer func() { _ = s.Free(dst) }()
	if err := s.RegisterBuffer(dst, uint64(size)); err != nil {
		t.Fatalf("RegisterBuffer(dst) failed: %v", err)
	}

	n, err := s.GetInto(key, dst, uint64(size))
	if err != nil {
		t.Fatalf("GetInto() failed: %v", err)
	}
	if n != int64(len(value)) {
		t.Fatalf("expected to read %d bytes, got %d", len(value), n)
	}
	if got := bytesAt(dst, uint64(n)); !bytes.Equal(got, value) {
		t.Fatalf("expected %q, got %q", value, got)
	}

	if err := s.Remove(key, true); err != nil {
		t.Fatalf("Remove() failed: %v", err)
	}
}

func TestDummyBatchOps(t *testing.T) {
	s := setupDummyStore(t)
	defer s.Close()

	keys := []string{"dummy_batch_1", "dummy_batch_2", "dummy_batch_3"}
	values := [][]byte{
		[]byte("batch value one"),
		[]byte("batch value two is longer"),
		[]byte("three"),
	}

	ptrs := make([]uintptr, len(keys))
	sizes := make([]uint64, len(keys))
	for i, v := range values {
		ptr, err := s.Alloc(uint64(len(v)))
		if err != nil {
			t.Fatalf("Alloc(%d) failed: %v", i, err)
		}
		ptrs[i] = ptr
		sizes[i] = uint64(len(v))
		copy(bytesAt(ptr, uint64(len(v))), v)
		if err := s.RegisterBuffer(ptr, uint64(len(v))); err != nil {
			t.Fatalf("RegisterBuffer(%d) failed: %v", i, err)
		}
		defer func(p uintptr) { _ = s.Free(p) }(ptr)
	}

	results, err := s.BatchPutFrom(keys, ptrs, sizes, nil)
	if err != nil {
		t.Fatalf("BatchPutFrom() failed: %v", err)
	}
	for i, r := range results {
		if r != 0 {
			t.Fatalf("BatchPutFrom key[%d] returned %d", i, r)
		}
	}

	existsFlags, err := s.BatchExists(keys)
	if err != nil {
		t.Fatalf("BatchExists() failed: %v", err)
	}
	for i, ok := range existsFlags {
		if !ok {
			t.Fatalf("expected key[%d]=%s to exist", i, keys[i])
		}
	}

	dstPtrs := make([]uintptr, len(keys))
	dstSizes := make([]uint64, len(keys))
	for i := range keys {
		size, err := s.GetSize(keys[i])
		if err != nil {
			t.Fatalf("GetSize(%s) failed: %v", keys[i], err)
		}
		ptr, err := s.Alloc(uint64(size))
		if err != nil {
			t.Fatalf("Alloc(dst %d) failed: %v", i, err)
		}
		dstPtrs[i] = ptr
		dstSizes[i] = uint64(size)
		if err := s.RegisterBuffer(ptr, uint64(size)); err != nil {
			t.Fatalf("RegisterBuffer(dst %d) failed: %v", i, err)
		}
		defer func(p uintptr) { _ = s.Free(p) }(ptr)
	}

	counts, err := s.BatchGetInto(keys, dstPtrs, dstSizes)
	if err != nil {
		t.Fatalf("BatchGetInto() failed: %v", err)
	}
	for i, n := range counts {
		if n != int64(len(values[i])) {
			t.Fatalf("key[%d] expected %d bytes, got %d", i, len(values[i]), n)
		}
		if got := bytesAt(dstPtrs[i], uint64(n)); !bytes.Equal(got, values[i]) {
			t.Fatalf("key[%d] expected %q, got %q", i, values[i], got)
		}
	}

	for _, k := range keys {
		if err := s.Remove(k, true); err != nil {
			t.Fatalf("Remove(%s) failed: %v", k, err)
		}
	}
}

// Alloc on a handle that was never set up must fail instead of returning a
// usable address.
func TestDummyAllocBeforeSetup(t *testing.T) {
	s, err := store.New()
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}
	defer s.Close()

	if _, err := s.Alloc(1024); err == nil {
		t.Fatal("expected Alloc to fail before SetupDummy")
	}
}
