package main

import (
	"context"
	"testing"
	"time"

	mvccpb "go.etcd.io/etcd/api/v3/mvccpb"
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

// A nil GetResponse with a nil error used to reach the C wrapper and crash the
// process with "invalid memory address or nil pointer dereference" while the
// HA master was promoted and read the oplog range.
func TestRangeAsKvJsonHandlesNilResponse(t *testing.T) {
	if got := rangeAsKvJson(nil); len(got) != 0 {
		t.Fatalf("expected empty range for nil response, got %d entries", len(got))
	}
}

func TestRangeAsKvJsonFlattensKvs(t *testing.T) {
	resp := &clientv3.GetResponse{}
	resp.Kvs = append(resp.Kvs, &mvccpb.KeyValue{
		Key:   []byte("/oplog/c/batches/1"),
		Value: []byte("v1"),
	})

	got := rangeAsKvJson(resp)
	if len(got) != 1 || got[0]["key"] != "/oplog/c/batches/1" ||
		got[0]["value"] != "v1" {
		t.Fatalf("unexpected flattening result: %v", got)
	}
}
