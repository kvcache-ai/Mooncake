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

package p2pstore

import (
	"errors"
	"testing"
)

// TestFreeBatchIDErrorAcceptsDeferredCleanup is the regression for completed
// transfers being reported as failed: freeBatchID returns
// BATCH_CLEANUP_DEFERRED when every task is done but a completion callback is
// still unwinding, and that code must not surface as an error.
func TestFreeBatchIDErrorAcceptsDeferredCleanup(t *testing.T) {
	cases := []struct {
		name    string
		ret     int
		wantErr error
	}{
		{"freed", 0, nil},
		{"cleanup deferred", BATCH_CLEANUP_DEFERRED, nil},
		{"generic failure", -1, ErrTransferEngine},
		{"batch busy", 4, ErrTransferEngine},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := freeBatchIDError(tc.ret); !errors.Is(err, tc.wantErr) {
				t.Fatalf("freeBatchIDError(%d) = %v, want %v", tc.ret, err, tc.wantErr)
			}
		})
	}
}

// TestBatchCleanupDeferredMatchesCHeader pins the Go constant to the value of
// BATCH_CLEANUP_DEFERRED in transfer_engine_c.h.
func TestBatchCleanupDeferredMatchesCHeader(t *testing.T) {
	if BATCH_CLEANUP_DEFERRED != 5 {
		t.Fatalf("BATCH_CLEANUP_DEFERRED = %d, want 5 (transfer_engine_c.h)", BATCH_CLEANUP_DEFERRED)
	}
}
