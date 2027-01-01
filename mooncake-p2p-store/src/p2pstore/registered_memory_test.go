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
	"testing"
)

// Regression test for github.com/kvcache-ai/Mooncake#6418: a zero
// maxShardSize used to reach maxChunkSize%maxShardSize and crash the process
// with "integer divide by zero". All public entry points must reject it with
// ErrInvalidArgument instead.

func TestRegisteredMemoryAddRejectsZeroShardSize(t *testing.T) {
	engine := &successfulTransferEngine{}
	memory := &RegisteredMemory{engine: engine, maxChunkSize: 4096}

	if err := memory.Add(0x1000, 4096, 0, "cpu:0"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Add with maxShardSize=0: got %v, want ErrInvalidArgument", err)
	}
	if got := len(memory.bufferList); got != 0 {
		t.Fatalf("Add with maxShardSize=0 registered %d buffers, want 0", got)
	}
	if engine.reg != 0 {
		t.Fatalf("Add with maxShardSize=0 called registerLocalMemory %d times, want 0", engine.reg)
	}
}

func TestRegisteredMemoryRemoveRejectsZeroShardSize(t *testing.T) {
	engine := &successfulTransferEngine{}
	memory := &RegisteredMemory{engine: engine, maxChunkSize: 4096}

	// A region that is legitimately registered first.
	if err := memory.Add(0x1000, 4096, 4096, "cpu:0"); err != nil {
		t.Fatalf("setup Add failed: %v", err)
	}
	before := engine.unreg

	if err := memory.Remove(0x1000, 4096, 0); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Remove with maxShardSize=0: got %v, want ErrInvalidArgument", err)
	}
	if engine.unreg != before {
		t.Fatalf("Remove with maxShardSize=0 unregistered %d buffers, want 0",
			engine.unreg-before)
	}
	// The region must still be present after the rejected removal.
	if got := len(memory.bufferList); got != 1 {
		t.Fatalf("rejected Remove dropped the region: got %d buffers, want 1", got)
	}
}

func TestRegisterRejectsZeroMaxShardSize(t *testing.T) {
	store, engine := newMetadataRecheckStore(&scriptedMetadata{})

	err := store.Register(context.Background(), "payload",
		[]uintptr{0x1000}, []uint64{4096}, 0, "cpu:0", false)
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Register with maxShardSize=0: got %v, want ErrInvalidArgument", err)
	}
	if store.catalog.Contains("payload") {
		t.Fatal("Register with maxShardSize=0 added an entry to the catalog")
	}
	if engine.reg != 0 {
		t.Fatalf("Register with maxShardSize=0 registered %d buffers, want 0", engine.reg)
	}
}

func TestRegisterValidShardSizeStillWorks(t *testing.T) {
	store, engine := newMetadataRecheckStore(&scriptedMetadata{})

	err := store.Register(context.Background(), "payload",
		[]uintptr{0x1000}, []uint64{4096}, 4096, "cpu:0", false)
	if err != nil {
		t.Fatalf("Register with valid maxShardSize: unexpected error: %v", err)
	}
	if !store.catalog.Contains("payload") {
		t.Fatal("Register with valid maxShardSize did not add a catalog entry")
	}
	if engine.reg == 0 {
		t.Fatal("Register with valid maxShardSize registered no buffers")
	}
}
