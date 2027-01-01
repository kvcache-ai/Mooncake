package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

// swapClient replaces globalClient and returns the old one.
func swapClient(newClient kubernetes.Interface) kubernetes.Interface {
	clientMutex.Lock()
	defer clientMutex.Unlock()
	old := globalClient
	globalClient = newClient
	return old
}

// swapInitClientFn replaces initClientFn and returns the old one.
func swapInitClientFn(newFn func() error) func() error {
	clientMutex.Lock()
	defer clientMutex.Unlock()
	old := initClientFn
	initClientFn = newFn
	return old
}

// TestGetHolderWithFakeClient tests getHolder using a fake K8s clientset.
func TestGetHolderWithFakeClient(t *testing.T) {
	holderID := "node-1:8080"
	transitions := int32(3)
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-lease",
			Namespace: "default",
		},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:   &holderID,
			LeaseTransitions: &transitions,
		},
	}

	fakeClient := fake.NewSimpleClientset(lease)
	old := swapClient(fakeClient)
	defer swapClient(old)

	holder, trans, err := getHolder("default", "test-lease")
	if err != nil {
		t.Fatalf("getHolder failed: %v", err)
	}
	if holder != holderID {
		t.Errorf("expected holder %q, got %q", holderID, holder)
	}
	if trans != int64(transitions) {
		t.Errorf("expected transitions %d, got %d", transitions, trans)
	}
}

func TestPatchPodLabelAutoInitializesClient(t *testing.T) {
	fakeClient := fake.NewSimpleClientset(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
		},
	})

	oldClient := swapClient(nil)
	defer swapClient(oldClient)

	initCalls := 0
	oldInitFn := swapInitClientFn(func() error {
		initCalls++
		clientMutex.Lock()
		globalClient = fakeClient
		clientMutex.Unlock()
		return nil
	})
	defer swapInitClientFn(oldInitFn)

	const labelKey = "mooncake.io/store-role"
	if err := patchPodLabel("default", "test-pod", labelKey, "leader"); err != nil {
		t.Fatalf("patchPodLabel(set) failed: %v", err)
	}
	if initCalls != 1 {
		t.Fatalf("initClientFn calls = %d, want 1", initCalls)
	}

	pod, err := fakeClient.CoreV1().Pods("default").Get(
		context.Background(), "test-pod", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pod after label set failed: %v", err)
	}
	if got := pod.Labels[labelKey]; got != "leader" {
		t.Fatalf("label %q = %q, want %q", labelKey, got, "leader")
	}

	if err := patchPodLabel("default", "test-pod", labelKey, nil); err != nil {
		t.Fatalf("patchPodLabel(remove) failed: %v", err)
	}
	if initCalls != 1 {
		t.Fatalf("initClientFn calls after second patch = %d, want 1", initCalls)
	}

	pod, err = fakeClient.CoreV1().Pods("default").Get(
		context.Background(), "test-pod", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pod after label removal failed: %v", err)
	}
	if _, exists := pod.Labels[labelKey]; exists {
		t.Fatalf("label %q still present after removal", labelKey)
	}
}

// TestGetHolderNotFound tests getHolder when the Lease does not exist.
func TestGetHolderNotFound(t *testing.T) {
	fakeClient := fake.NewSimpleClientset()
	old := swapClient(fakeClient)
	defer swapClient(old)

	_, _, err := getHolder("default", "nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent lease, got nil")
	}
}

// TestGetHolderEmptyIdentity tests getHolder when holder is nil.
func TestGetHolderEmptyIdentity(t *testing.T) {
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "empty-lease",
			Namespace: "default",
		},
		Spec: coordinationv1.LeaseSpec{},
	}
	fakeClient := fake.NewSimpleClientset(lease)
	old := swapClient(fakeClient)
	defer swapClient(old)

	holder, trans, err := getHolder("default", "empty-lease")
	if err != nil {
		t.Fatalf("getHolder failed: %v", err)
	}
	if holder != "" {
		t.Errorf("expected empty holder, got %q", holder)
	}
	if trans != 0 {
		t.Errorf("expected 0 transitions, got %d", trans)
	}
}

// TestGetHolderReturnsEmptyForExpiredLease verifies that getHolder treats a
// lease whose renewTime + leaseDuration is in the past as having no holder.
// This is critical for failover: when a leader pod dies without releasing the
// lease, standbys must see an empty holder so the supervisor attempts
// acquisition instead of looping in standby.
func TestGetHolderReturnsEmptyForExpiredLease(t *testing.T) {
	holderID := "dead-leader:8080"
	leaseDuration := int32(5)
	transitions := int32(2)
	expiredRenewTime := metav1.NewMicroTime(time.Now().Add(-10 * time.Second))

	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "expired-lease",
			Namespace: "default",
		},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       &holderID,
			LeaseDurationSeconds: &leaseDuration,
			LeaseTransitions:     &transitions,
			RenewTime:            &expiredRenewTime,
		},
	}

	fakeClient := fake.NewSimpleClientset(lease)
	old := swapClient(fakeClient)
	defer swapClient(old)

	holder, trans, err := getHolder("default", "expired-lease")
	if err != nil {
		t.Fatalf("getHolder failed: %v", err)
	}
	if holder != "" {
		t.Errorf("expected empty holder for expired lease, got %q", holder)
	}
	// Transitions should still be reported even for expired leases.
	if trans != int64(transitions) {
		t.Errorf("expected transitions %d, got %d", transitions, trans)
	}
}

// TestGetHolderReturnsHolderForActiveLease verifies that getHolder returns the
// holder identity when the lease is still active (renewTime + leaseDuration is
// in the future).
func TestGetHolderReturnsHolderForActiveLease(t *testing.T) {
	holderID := "active-leader:8080"
	leaseDuration := int32(15)
	transitions := int32(1)
	recentRenewTime := metav1.NewMicroTime(time.Now())

	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "active-lease",
			Namespace: "default",
		},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       &holderID,
			LeaseDurationSeconds: &leaseDuration,
			LeaseTransitions:     &transitions,
			RenewTime:            &recentRenewTime,
		},
	}

	fakeClient := fake.NewSimpleClientset(lease)
	old := swapClient(fakeClient)
	defer swapClient(old)

	holder, trans, err := getHolder("default", "active-lease")
	if err != nil {
		t.Fatalf("getHolder failed: %v", err)
	}
	if holder != holderID {
		t.Errorf("expected holder %q, got %q", holderID, holder)
	}
	if trans != int64(transitions) {
		t.Errorf("expected transitions %d, got %d", transitions, trans)
	}
}

// TestElectionKeyFormat tests the election key construction.
func TestElectionKeyFormat(t *testing.T) {
	tests := []struct {
		ns, name, want string
	}{
		{"default", "leader", "default/leader"},
		{"kube-system", "my-lock", "kube-system/my-lock"},
		{"", "bare", "/bare"},
	}
	for _, tc := range tests {
		got := electionKey(tc.ns, tc.name)
		if got != tc.want {
			t.Errorf("electionKey(%q, %q) = %q, want %q", tc.ns, tc.name, got, tc.want)
		}
	}
}

// TestConcurrentGetHolder tests concurrent calls to getHolder.
func TestConcurrentGetHolder(t *testing.T) {
	holderID := "concurrent-node:8080"
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "concurrent-lease",
			Namespace: "default",
		},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:   &holderID,
			LeaseTransitions: ptr.To(int32(5)),
		},
	}
	fakeClient := fake.NewSimpleClientset(lease)
	old := swapClient(fakeClient)
	defer swapClient(old)

	const n = 10
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			holder, trans, err := getHolder("default", "concurrent-lease")
			if err != nil {
				errCh <- err
				return
			}
			if holder != holderID {
				errCh <- fmt.Errorf("expected holder %q, got %q", holderID, holder)
				return
			}
			if trans != 5 {
				errCh <- fmt.Errorf("expected transitions 5, got %d", trans)
				return
			}
			errCh <- nil
		}()
	}

	for i := 0; i < n; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("concurrent getHolder failed: %v", err)
		}
	}
}

type watchedHolderEvent struct {
	holder      string
	transitions int64
}

func startTrackedWatch(nsStr, ln string, client kubernetes.Interface, onHolder func(holder string, transitions int64)) (context.CancelFunc, <-chan struct{}) {
	key := electionKey(nsStr, ln)
	ctx, cancel := context.WithCancel(context.Background())
	state := &watchState{cancel: cancel}
	watchMutex.Lock()
	watches[key] = state
	watchMutex.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer removeWatchIfOwner(key, state)
		runLeaseWatch(ctx, nsStr, ln, client, onHolder)
	}()
	return cancel, done
}

func TestWatchHolderCleanupPreservesReplacementWatch(t *testing.T) {
	key := electionKey("default", "watch-replace")
	state1 := &watchState{cancel: func() {}}
	state2 := &watchState{cancel: func() {}}

	watchMutex.Lock()
	watches[key] = state2
	watchMutex.Unlock()
	defer func() {
		watchMutex.Lock()
		delete(watches, key)
		watchMutex.Unlock()
	}()

	removeWatchIfOwner(key, state1)

	watchMutex.Lock()
	got := watches[key]
	watchMutex.Unlock()
	if got != state2 {
		t.Fatalf("old watch cleanup removed replacement watch entry: got %p, want %p", got, state2)
	}
}

func TestWatchHolderTreatsExpiredLeaseAsEmptyHolder(t *testing.T) {
	fakeClient := fake.NewSimpleClientset()
	fakeWatcher := watch.NewFake()
	fakeClient.PrependWatchReactor("leases", func(action k8stesting.Action) (bool, watch.Interface, error) {
		return true, fakeWatcher, nil
	})

	eventsCh := make(chan watchedHolderEvent, 4)
	cancel, done := startTrackedWatch("default", "watch-expired-lease", fakeClient, func(holder string, transitions int64) {
		eventsCh <- watchedHolderEvent{holder: holder, transitions: transitions}
	})
	defer func() {
		cancel()
		fakeWatcher.Stop()
		<-done
	}()

	holderID := "dead-leader:8080"
	leaseDuration := int32(5)
	transitions := int32(2)
	expiredRenewTime := metav1.NewMicroTime(time.Now().Add(-10 * time.Second))
	fakeWatcher.Add(&coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "watch-expired-lease",
			Namespace: "default",
		},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       &holderID,
			LeaseDurationSeconds: &leaseDuration,
			LeaseTransitions:     &transitions,
			RenewTime:            &expiredRenewTime,
		},
	})

	select {
	case ev := <-eventsCh:
		if ev.holder != "" {
			t.Fatalf("expected empty holder for expired lease watch event, got %q", ev.holder)
		}
		if ev.transitions != int64(transitions) {
			t.Fatalf("expected transitions %d, got %d", transitions, ev.transitions)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch callback")
	}
}

func TestWatchHolderCancelUnblocksIdleWatch(t *testing.T) {
	fakeClient := fake.NewSimpleClientset()
	watchStarted := make(chan struct{}, 1)
	fakeClient.PrependWatchReactor("leases", func(action k8stesting.Action) (bool, watch.Interface, error) {
		w := watch.NewFake()
		watchStarted <- struct{}{}
		return true, w, nil
	})

	cancel, done := startTrackedWatch("default", "watch-cancel-idle", fakeClient, func(string, int64) {})
	<-watchStarted

	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled idle watch did not exit (blocked on watcher.ResultChan)")
	}
}
