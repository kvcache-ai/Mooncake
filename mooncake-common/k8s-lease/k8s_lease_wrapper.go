package main

/*
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

// Trampoline to invoke C/C++ callback safely from Go via cgo.
typedef void (*holder_change_cb_t)(void* ctx,
                                    const char* holder, size_t holderSize,
                                    int64_t leaseTransitions);

static inline void call_holder_change_cb(holder_change_cb_t func, void* ctx,
                                          const char* holder, size_t holderSize,
                                          int64_t leaseTransitions) {
  func(ctx, holder, holderSize, leaseTransitions);
}
*/
import "C"

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"
	"unsafe"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// electionState holds the runtime state for a single leader election.
type electionState struct {
	cancel      context.CancelFunc
	elected     chan struct{} // closed when OnStartedLeading fires
	lost        chan struct{} // closed when OnStoppedLeading fires
	err         error         // set before lost is closed, if any
	transitions int64         // set before elected is closed
}

// watchState holds the runtime state for a single Lease watch.
type watchState struct {
	cancel context.CancelFunc
}

var (
	globalClient kubernetes.Interface
	clientMutex  sync.Mutex
	initClientFn = initClient

	elections     = make(map[string]*electionState)
	electionMutex sync.Mutex

	watches    = make(map[string]*watchState)
	watchMutex sync.Mutex
)

func electionKey(namespace, leaseName string) string {
	return namespace + "/" + leaseName
}

func ensureClientInitialized() error {
	clientMutex.Lock()
	initialized := globalClient != nil
	clientMutex.Unlock()
	if initialized {
		return nil
	}
	return initClientFn()
}

// initClient creates the K8s clientset from in-cluster config or KUBECONFIG.
func initClient() error {
	clientMutex.Lock()
	defer clientMutex.Unlock()
	if globalClient != nil {
		return nil
	}

	config, err := rest.InClusterConfig()
	if err != nil {
		// Fall back to KUBECONFIG
		kubeconfig := os.Getenv("KUBECONFIG")
		if kubeconfig == "" {
			home := os.Getenv("HOME")
			if home != "" {
				kubeconfig = home + "/.kube/config"
			}
		}
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return fmt.Errorf("failed to build k8s config: %w", err)
		}
	}

	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("failed to create k8s clientset: %w", err)
	}
	globalClient = client
	return nil
}

// runElection starts a leader election goroutine for the given namespace/leaseName.
func runElection(namespace, leaseName, identity string,
	leaseDurationSec, renewDeadlineSec, retryPeriodSec int) error {
	if err := ensureClientInitialized(); err != nil {
		return err
	}

	key := electionKey(namespace, leaseName)

	electionMutex.Lock()
	if _, exists := elections[key]; exists {
		electionMutex.Unlock()
		return fmt.Errorf("election already running for %s", key)
	}

	ctx, cancel := context.WithCancel(context.Background())
	state := &electionState{
		cancel:  cancel,
		elected: make(chan struct{}),
		lost:    make(chan struct{}),
	}
	elections[key] = state
	electionMutex.Unlock()

	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Name:      leaseName,
			Namespace: namespace,
		},
		Client: globalClient.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: identity,
		},
	}

	le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock:            lock,
		LeaseDuration:   time.Duration(leaseDurationSec) * time.Second,
		RenewDeadline:   time.Duration(renewDeadlineSec) * time.Second,
		RetryPeriod:     time.Duration(retryPeriodSec) * time.Second,
		ReleaseOnCancel: true,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(ctx context.Context) {
				_, transitions, err := getHolder(namespace, leaseName)
				if err == nil {
					state.transitions = transitions
				}
				close(state.elected)
				// Block until context is cancelled (leadership lost or explicit cancel)
				<-ctx.Done()
			},
			OnStoppedLeading: func() {
				close(state.lost)
				// Auto-cleanup: remove from map so the same key can be reused.
				electionMutex.Lock()
				if elections[key] == state {
					delete(elections, key)
				}
				electionMutex.Unlock()
			},
		},
	})
	if err != nil {
		electionMutex.Lock()
		delete(elections, key)
		electionMutex.Unlock()
		cancel()
		return fmt.Errorf("failed to create leader elector: %w", err)
	}

	go le.Run(ctx)
	return nil
}

// leaseHolderState extracts holder identity and transitions from a Lease.
// Expired leases (renewTime + leaseDurationSeconds in the past) are reported
// with an empty holder so standbys attempt acquisition instead of staying in
// standby.
func leaseHolderState(lease *coordinationv1.Lease, now time.Time) (string, int64) {
	holder := ""
	if lease.Spec.HolderIdentity != nil {
		holder = *lease.Spec.HolderIdentity
	}
	transitions := int64(0)
	if lease.Spec.LeaseTransitions != nil {
		transitions = int64(*lease.Spec.LeaseTransitions)
	}

	if holder != "" && lease.Spec.RenewTime != nil && lease.Spec.LeaseDurationSeconds != nil {
		expiry := lease.Spec.RenewTime.Time.Add(time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second)
		if now.After(expiry) {
			holder = ""
		}
	}
	return holder, transitions
}

func getClient() kubernetes.Interface {
	clientMutex.Lock()
	defer clientMutex.Unlock()
	return globalClient
}

func removeWatchIfOwner(key string, state *watchState) {
	watchMutex.Lock()
	if watches[key] == state {
		delete(watches, key)
	}
	watchMutex.Unlock()
}

// getHolder reads the current Lease holder identity and transitions.
func getHolder(namespace, leaseName string) (string, int64, error) {
	if err := ensureClientInitialized(); err != nil {
		return "", 0, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	lease, err := getClient().CoordinationV1().Leases(namespace).Get(ctx, leaseName, metav1.GetOptions{})
	if err != nil {
		return "", 0, fmt.Errorf("failed to get lease: %w", err)
	}

	holder, transitions := leaseHolderState(lease, time.Now())
	return holder, transitions, nil
}

//export K8sLeaseInit
func K8sLeaseInit(errMsg **C.char) C.int {
	if err := ensureClientInitialized(); err != nil {
		*errMsg = C.CString(err.Error())
		return -1
	}
	return 0
}

//export K8sLeaseRunElection
func K8sLeaseRunElection(
	ns, leaseName, identity *C.char,
	leaseDurationSec, renewDeadlineSec, retryPeriodSec C.int,
	errMsg **C.char,
) C.int {
	nsStr := C.GoString(ns)
	ln := C.GoString(leaseName)
	id := C.GoString(identity)

	err := runElection(nsStr, ln, id,
		int(leaseDurationSec), int(renewDeadlineSec), int(retryPeriodSec))
	if err != nil {
		*errMsg = C.CString(err.Error())
		return -1
	}
	return 0
}

//export K8sLeaseWaitElected
func K8sLeaseWaitElected(
	ns, leaseName *C.char,
	timeoutSec C.int,
	leaseTransitions *C.longlong,
	errMsg **C.char,
) C.int {
	key := electionKey(C.GoString(ns), C.GoString(leaseName))

	electionMutex.Lock()
	state, exists := elections[key]
	electionMutex.Unlock()

	if !exists {
		*errMsg = C.CString("no election running for " + key)
		return -1
	}

	timeout := time.Duration(timeoutSec) * time.Second

	// Wait for elected, lost, or timeout
	select {
	case <-state.elected:
		*leaseTransitions = C.longlong(state.transitions)
		return 0
	case <-state.lost:
		*errMsg = C.CString("election lost before becoming leader")
		return -1
	case <-time.After(timeout):
		state.cancel()
		<-state.lost
		*errMsg = C.CString("election timed out after " + fmt.Sprintf("%d", int(timeoutSec)) + "s")
		return -1
	}
}

//export K8sLeaseWaitLost
func K8sLeaseWaitLost(
	ns, leaseName *C.char,
	errMsg **C.char,
) C.int {
	key := electionKey(C.GoString(ns), C.GoString(leaseName))

	electionMutex.Lock()
	state, exists := elections[key]
	electionMutex.Unlock()

	if !exists {
		// Already cleaned up by OnStoppedLeading — election is over.
		return 0
	}

	<-state.lost

	if state.err != nil {
		*errMsg = C.CString(state.err.Error())
		return -1
	}
	return 0
}

//export K8sLeaseCancelElection
func K8sLeaseCancelElection(
	ns, leaseName *C.char,
	errMsg **C.char,
) C.int {
	key := electionKey(C.GoString(ns), C.GoString(leaseName))

	electionMutex.Lock()
	state, exists := elections[key]
	electionMutex.Unlock()

	if !exists {
		// Idempotent — no error if no election
		return 0
	}

	state.cancel()
	return 0
}

//export K8sLeaseGetHolder
func K8sLeaseGetHolder(
	ns, leaseName *C.char,
	holderIdentity **C.char,
	leaseTransitions *C.longlong,
	errMsg **C.char,
) C.int {
	nsStr := C.GoString(ns)
	ln := C.GoString(leaseName)

	holder, transitions, err := getHolder(nsStr, ln)
	if err != nil {
		if apierrors.IsNotFound(err) {
			*holderIdentity = nil
			*leaseTransitions = 0
			return 1
		}
		errStr := err.Error()
		*errMsg = C.CString(errStr)
		return -1
	}

	if holder == "" {
		*holderIdentity = nil
	} else {
		*holderIdentity = C.CString(holder)
	}
	*leaseTransitions = C.longlong(transitions)
	return 0
}

//export K8sLeaseWatchHolder
func K8sLeaseWatchHolder(
	ns, leaseName *C.char,
	callbackCtx unsafe.Pointer,
	callbackFunc C.holder_change_cb_t,
	errMsg **C.char,
) C.int {
	nsStr := C.GoString(ns)
	ln := C.GoString(leaseName)
	key := electionKey(nsStr, ln)

	if callbackFunc == nil {
		*errMsg = C.CString("callback function is nil")
		return -1
	}
	if err := ensureClientInitialized(); err != nil {
		*errMsg = C.CString(err.Error())
		return -1
	}

	watchMutex.Lock()
	if _, exists := watches[key]; exists {
		watchMutex.Unlock()
		*errMsg = C.CString("watch already running for " + key)
		return -1
	}

	client := getClient()
	ctx, cancel := context.WithCancel(context.Background())
	state := &watchState{cancel: cancel}
	watchMutex.Lock()
	watches[key] = state
	watchMutex.Unlock()

	go func() {
		defer removeWatchIfOwner(key, state)
		runLeaseWatch(ctx, nsStr, ln, client, func(holder string, transitions int64) {
			var holderPtr *C.char
			var holderSize C.size_t
			if holder != "" {
				holderPtr = C.CString(holder)
				holderSize = C.size_t(len(holder))
			}

			C.call_holder_change_cb(callbackFunc, callbackCtx,
				holderPtr, holderSize, C.int64_t(transitions))

			if holderPtr != nil {
				C.free(unsafe.Pointer(holderPtr))
			}
		})
	}()

	return 0
}

func waitWatchRetry(ctx context.Context) bool {
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func runLeaseWatch(ctx context.Context, nsStr, ln string, client kubernetes.Interface, onHolder func(holder string, transitions int64)) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		watcher, err := client.CoordinationV1().Leases(nsStr).Watch(ctx, metav1.ListOptions{
			FieldSelector: "metadata.name=" + ln,
		})
		if err != nil {
			if !waitWatchRetry(ctx) {
				return
			}
			continue
		}

		stopOnCancel := context.AfterFunc(ctx, watcher.Stop)
		for event := range watcher.ResultChan() {
			if ctx.Err() != nil {
				break
			}

			if event.Type == watch.Modified || event.Type == watch.Added {
				lease, ok := event.Object.(*coordinationv1.Lease)
				if !ok || lease.Name != ln {
					continue
				}
				holder, transitions := leaseHolderState(lease, time.Now())
				onHolder(holder, transitions)
			}
		}
		stopOnCancel()
		watcher.Stop()

		// Watch channel closed — retry unless cancelled.
		if !waitWatchRetry(ctx) {
			return
		}
	}
}

//export K8sLeaseCancelWatch
func K8sLeaseCancelWatch(
	ns, leaseName *C.char,
	errMsg **C.char,
) C.int {
	key := electionKey(C.GoString(ns), C.GoString(leaseName))

	watchMutex.Lock()
	state, exists := watches[key]
	watchMutex.Unlock()

	if !exists {
		// Idempotent
		return 0
	}

	state.cancel()
	return 0
}

// patchPodLabel sets or removes a label on a pod using a JSON merge patch.
// If value is non-nil, the label is set; if nil, the label is removed.
func patchPodLabel(namespace, podName, labelKey string, value interface{}) error {
	if err := ensureClientInitialized(); err != nil {
		return err
	}

	patch := map[string]interface{}{
		"metadata": map[string]interface{}{
			"labels": map[string]interface{}{
				labelKey: value,
			},
		},
	}
	patchBytes, err := json.Marshal(patch)
	if err != nil {
		return fmt.Errorf("failed to marshal label patch: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = globalClient.CoreV1().Pods(namespace).Patch(
		ctx, podName, types.MergePatchType, patchBytes, metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("failed to patch pod label: %w", err)
	}
	return nil
}

//export K8sPatchPodLabel
func K8sPatchPodLabel(
	ns, podName, labelKey, labelValue *C.char,
	errMsg **C.char,
) C.int {
	err := patchPodLabel(C.GoString(ns), C.GoString(podName),
		C.GoString(labelKey), C.GoString(labelValue))
	if err != nil {
		*errMsg = C.CString(err.Error())
		return -1
	}
	return 0
}

//export K8sRemovePodLabel
func K8sRemovePodLabel(
	ns, podName, labelKey *C.char,
	errMsg **C.char,
) C.int {
	err := patchPodLabel(C.GoString(ns), C.GoString(podName),
		C.GoString(labelKey), nil)
	if err != nil {
		*errMsg = C.CString(err.Error())
		return -1
	}
	return 0
}

func main() {}
