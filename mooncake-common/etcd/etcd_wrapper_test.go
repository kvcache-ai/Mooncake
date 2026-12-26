package main

import (
	"context"
	"math"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

func TestNewMaintenanceSessionCancelsStartup(t *testing.T) {
	original := startMaintenanceSession
	defer func() { startMaintenanceSession = original }()

	started := make(chan struct{})
	startMaintenanceSession = func(ctx context.Context, _ *clientv3.Client,
		_ int) (*concurrency.Session, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}

	result := make(chan error, 1)
	go func() {
		_, err := newMaintenanceSession(nil, 30, 10*time.Millisecond)
		result <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("maintenance session startup was not attempted")
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("expected startup cancellation error")
		}
	case <-time.After(time.Second):
		t.Fatal("maintenance session startup did not cancel")
	}
}

func TestKeepAliveAttemptTimeoutBounds(t *testing.T) {
	cases := []struct {
		name      string
		remaining time.Duration
		ttlSec    int64
		want      time.Duration
	}{
		{name: "zero remaining", remaining: 0, ttlSec: 5, want: 0},
		{name: "negative remaining", remaining: -time.Second, ttlSec: 5, want: 0},
		{name: "capped at one third TTL", remaining: 5 * time.Second, ttlSec: 5, want: 5 * time.Second / 3},
		{name: "clamped by remaining budget", remaining: 500 * time.Millisecond, ttlSec: 5, want: 500 * time.Millisecond},
		{name: "one second TTL", remaining: time.Second, ttlSec: 1, want: time.Second / 3},
		{name: "zero TTL falls back to remaining", remaining: 500 * time.Millisecond, ttlSec: 0, want: 500 * time.Millisecond},
		{name: "negative TTL falls back to remaining", remaining: 500 * time.Millisecond, ttlSec: -5, want: 500 * time.Millisecond},
		{name: "huge TTL does not overflow", remaining: 5 * time.Second, ttlSec: math.MaxInt64, want: 5 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := keepAliveAttemptTimeout(tc.remaining, tc.ttlSec)
			if got != tc.want {
				t.Fatalf("keepAliveAttemptTimeout(%v, %d) = %v, want %v", tc.remaining, tc.ttlSec, got, tc.want)
			}
			if tc.remaining > 0 && got <= 0 {
				t.Fatalf("expected strictly positive attempt timeout, got %v", got)
			}
		})
	}

	for _, badTTL := range []int64{0, -1, math.MaxInt64} {
		var calls atomic.Int32
		code, message := runObservedKeepAlive(
			context.Background(),
			badTTL,
			func(context.Context) (*clientv3.LeaseKeepAliveResponse, error) {
				calls.Add(1)
				return nil, nil
			},
			func(int64, int64) int64 { return 0 },
		)
		if code != -1 || message != "invalid lease TTL" || calls.Load() != 0 {
			t.Fatalf("ttl=%d: got (%d, %q, calls=%d), want (-1, %q, calls=0)",
				badTTL, code, message, calls.Load(), "invalid lease TTL")
		}
	}
}

func TestObservedKeepAliveRetriesAfterHungAttempt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var attempts atomic.Int32
	var observedRenewals atomic.Int32
	var firstAttemptElapsed time.Duration
	var firstAttemptBudget time.Duration

	code, message := runObservedKeepAlive(
		ctx,
		1,
		func(requestCtx context.Context) (*clientv3.LeaseKeepAliveResponse, error) {
			attempt := attempts.Add(1)
			if attempt == 1 {
				deadline, ok := requestCtx.Deadline()
				if !ok {
					t.Error("expected per-attempt deadline on KeepAliveOnce context")
					cancel()
					return nil, context.Canceled
				}
				firstAttemptBudget = time.Until(deadline)
				started := time.Now()
				<-requestCtx.Done()
				firstAttemptElapsed = time.Since(started)
				return nil, requestCtx.Err()
			}
			return &clientv3.LeaseKeepAliveResponse{TTL: 1}, nil
		},
		func(_, ttlMs int64) int64 {
			if ttlMs <= 0 {
				return time.Now().UnixMilli()
			}
			if ttlMs != 1000 {
				t.Errorf("observed ttlMs = %d, want 1000", ttlMs)
			}
			observedRenewals.Add(1)
			cancel()
			return 0
		},
	)

	if code != -2 {
		t.Fatalf("runObservedKeepAlive returned (%d, %q), want (-2, cancelled)", code, message)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("KeepAliveOnce attempts = %d, want 2", got)
	}
	if got := observedRenewals.Load(); got != 1 {
		t.Fatalf("observed renewals = %d, want 1", got)
	}
	if firstAttemptBudget <= 0 || firstAttemptBudget >= 700*time.Millisecond {
		t.Fatalf("first attempt budget = %v, want (0, 700ms)", firstAttemptBudget)
	}
	if firstAttemptElapsed >= 700*time.Millisecond {
		t.Fatalf("first attempt hung for %v, expected timeout near TTL/3 (~333ms)", firstAttemptElapsed)
	}
}
