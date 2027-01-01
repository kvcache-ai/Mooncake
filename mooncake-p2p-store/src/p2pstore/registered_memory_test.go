// Copyright 2026 KVCache.AI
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

package p2pstore

import (
	"context"
	"errors"
	"strconv"
	"testing"
)

func TestRegisterRejectsInvalidMaxShardSize(t *testing.T) {
	for _, maxShardSize := range []uint64{0, 3000, 8192} {
		t.Run(strconv.FormatUint(maxShardSize, 10), func(t *testing.T) {
			store, engine := newMetadataRecheckStore(&scriptedMetadata{})

			err := store.Register(context.Background(), "payload",
				[]uintptr{0x1000}, []uint64{4096}, maxShardSize, "cpu:0", false)
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("Register error=%v, want ErrInvalidArgument", err)
			}
			if engine.reg != 0 || len(store.memory.bufferList) != 0 {
				t.Fatalf("memory registered for an invalid shard size: registrations=%d list=%+v",
					engine.reg, store.memory.bufferList)
			}
			if store.catalog.Contains("payload") {
				t.Fatal("payload added to the catalog for an invalid shard size")
			}

			// Invalid sizes are rejected before looking up existing payloads.
			store.catalog.Add("payload", CatalogParams{})
			err = store.Register(context.Background(), "payload",
				[]uintptr{0x1000}, []uint64{4096}, maxShardSize, "cpu:0", false)
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("Register for an existing payload error=%v, want ErrInvalidArgument", err)
			}
		})
	}
}

func TestRegisteredMemoryRejectsZeroMaxChunkSize(t *testing.T) {
	engine := &successfulTransferEngine{}
	memory := &RegisteredMemory{engine: engine}

	if err := memory.Add(0x1000, 4096, "cpu:0"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Add error=%v, want ErrInvalidArgument", err)
	}
	if err := memory.Remove(0x1000, 4096); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Remove error=%v, want ErrInvalidArgument", err)
	}
	if engine.reg != 0 || engine.unreg != 0 || len(memory.bufferList) != 0 {
		t.Fatalf("registrations=%d unregistrations=%d list=%+v, want no memory changes",
			engine.reg, engine.unreg, memory.bufferList)
	}
}
