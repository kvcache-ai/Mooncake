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

// dummy demonstrates the standalone client: this process is only a lightweight
// client that reaches a RealClient service on the same host over RPC and uses
// shared memory for the data path.
//
// Prerequisites:
//
//	mooncake_master --enable_http_metadata_server=true \
//	  --http_metadata_server_port=8080
//	mooncake_client --host 127.0.0.1 \
//	  --master_server_address 127.0.0.1:50051 --port 50052 --protocol tcp \
//	  --global_segment_size 2GB
package main

import (
	"fmt"
	"log"
	"os"
	"unsafe"

	store "github.com/kvcache-ai/Mooncake/mooncake-store/go/mooncakestore"
)

func main() {
	realClientAddr := envOrDefault("MC_REAL_CLIENT_ADDR", "127.0.0.1:50052")

	s, err := store.New()
	if err != nil {
		log.Fatalf("store.New: %v", err)
	}
	defer s.Close()

	// Empty ipc socket path: resolved by the C side from
	// MOONCAKE_IPC_SOCKET_PATH or @mooncake_client_<port>.sock.
	err = s.SetupDummy(
		1<<30, // 1 GB shared memory pool
		1<<28, // 256 MB local transfer buffer
		realClientAddr,
		"",
	)
	if err != nil {
		log.Fatalf("SetupDummy: %v", err)
	}
	fmt.Println("Connected to standalone RealClient")

	key := "hello_from_go_dummy"
	value := []byte("Hello, standalone Mooncake!")

	src, err := s.Alloc(uint64(len(value)))
	if err != nil {
		log.Fatalf("Alloc(src): %v", err)
	}
	defer func() { _ = s.Free(src) }()
	copy(unsafe.Slice((*byte)(unsafe.Pointer(src)), len(value)), value)
	// A pool buffer must be registered before it can carry zero-copy I/O.
	if err := s.RegisterBuffer(src, uint64(len(value))); err != nil {
		log.Fatalf("RegisterBuffer(src): %v", err)
	}

	if err := s.PutFrom(key, src, uint64(len(value)), nil); err != nil {
		log.Fatalf("PutFrom: %v", err)
	}
	fmt.Printf("PutFrom: %s => %s\n", key, value)

	size, err := s.GetSize(key)
	if err != nil {
		log.Fatalf("GetSize: %v", err)
	}

	dst, err := s.Alloc(uint64(size))
	if err != nil {
		log.Fatalf("Alloc(dst): %v", err)
	}
	defer func() { _ = s.Free(dst) }()
	if err := s.RegisterBuffer(dst, uint64(size)); err != nil {
		log.Fatalf("RegisterBuffer(dst): %v", err)
	}

	n, err := s.GetInto(key, dst, uint64(size))
	if err != nil {
		log.Fatalf("GetInto: %v", err)
	}
	fmt.Printf("GetInto: %s => %s\n", key,
		unsafe.Slice((*byte)(unsafe.Pointer(dst)), int(n)))

	// A read holds a 10 s lease by default, so removing right after GetInto
	// needs force; without it the master returns OBJECT_HAS_LEASE (-706).
	if err := s.Remove(key, true); err != nil {
		log.Fatalf("Remove: %v", err)
	}
	fmt.Println("Done!")
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
