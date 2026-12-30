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
	"context"
	"log"
	"net"
	"strconv"
	"sync"
	"time"
)

// When the data size larger than MAX_CHUNK_SIZE bytes, we split them into multiple buffers and registered separately.
// Warning: Memory registration is a SLOW operation.
// MAX_CHUNK_SIZE must be an integer power of 2.
// maxShardSize must be an integer power of 2, divisible by MAX_CHUNK_SIZE.
// i.e. MAX_CHUNK_SIZE % maxShardSize == 0
const MAX_CHUNK_SIZE uint64 = 4096 * 1024 * 1024
const METADATA_KEY_PREFIX string = "mooncake/checkpoint/"

type P2PStore struct {
	metadataConnString string
	localServerName    string
	catalog            *Catalog
	memory             *RegisteredMemory
	metadata           metadataStore
	transfer           transferEngine
}

type metadataStore interface {
	Close() error
	Create(context.Context, string, *Payload) error
	Put(context.Context, string, *Payload) error
	Update(context.Context, string, *Payload, int64) (bool, error)
	Get(context.Context, string) (*Payload, int64, error)
	List(context.Context, string) ([]*Payload, error)
}

type transferEngine interface {
	batchTransport
	Close()
	GetLocalIpAndPort() (string, error)
	registerLocalMemory(uintptr, uint64, string) error
	unregisterLocalMemory(uintptr) error
}

const DEFAULT_PORT int = 12345

func parseServerName(serverName string) (host string, port int) {
	host, portStr, err := net.SplitHostPort(serverName)
	if err != nil {
		log.Println("use default port for server name:", serverName)
		return serverName, DEFAULT_PORT
	}
	port, err = strconv.Atoi(portStr)
	if err != nil {
		port = DEFAULT_PORT
	}
	return host, port
}

func NewP2PStore(metadataConnString string, localServerName string, nicPriorityMatrix string) (*P2PStore, error) {
	metadata, err := NewMetadata(metadataConnString, METADATA_KEY_PREFIX)
	if err != nil {
		return nil, err
	}

	localIpAddressCStr, rpcPort := parseServerName(localServerName)
	transfer, err := NewTransferEngine(metadataConnString, localServerName, localIpAddressCStr, rpcPort)
	if err != nil {
		metadata.Close()
		return nil, err
	}

	if len(nicPriorityMatrix) == 0 {
		err = transfer.installTransport("tcp", nicPriorityMatrix)
	} else {
		err = transfer.installTransport("rdma", nicPriorityMatrix)
	}
	if err != nil {
		metadata.Close()
		return nil, err
	}

	store := &P2PStore{
		metadataConnString: metadataConnString,
		localServerName:    localServerName,
		catalog:            NewCatalog(),
		memory:             NewRegisteredMemory(transfer, MAX_CHUNK_SIZE),
		metadata:           metadata,
		transfer:           transfer,
	}
	return store, nil
}

func (store *P2PStore) Close() error {
	var retErr error = nil
	store.transfer.Close()
	err := store.metadata.Close()
	if err != nil {
		retErr = err
	}
	return retErr
}

// GetLocalServerName returns the local server name (ip:port) that this
// P2PStore instance is registered under. In P2P handshake mode the RPC
// port is allocated dynamically, so callers must use this method to
// discover the actual address after initialization.
func (store *P2PStore) GetLocalServerName() (string, error) {
	return store.transfer.GetLocalIpAndPort()
}

type Buffer struct {
	addr uintptr
	size uint64
}

func (store *P2PStore) unregisterBuffers(bufferList []Buffer) {
	for _, buffer := range bufferList {
		err := store.memory.Remove(buffer.addr, buffer.size)
		if err != nil {
			log.Println("cascading error:", err)
		}
	}
}

func (store *P2PStore) Register(ctx context.Context,
	name string,
	addrList []uintptr,
	sizeList []uint64,
	maxShardSize uint64,
	location string,
	forceCreate bool) error {
	if len(addrList) != len(sizeList) || len(addrList) == 0 {
		return ErrInvalidArgument
	}
	if !store.validShardSize(maxShardSize) {
		return ErrInvalidArgument
	}

	if store.catalog.Contains(name) {
		return ErrPayloadOpened
	}

	var payload Payload
	var bufferList []Buffer
	payload.Name = name
	payload.MaxShardSize = maxShardSize
	payload.SizeList = sizeList
	payload.Size = 0
	for i := 0; i < len(addrList); i++ {
		addr, size := addrList[i], sizeList[i]
		payload.Size += size
		err := store.memory.Add(addr, size, location)
		if err != nil {
			store.unregisterBuffers(bufferList)
			return err
		}
		bufferList = append(bufferList, Buffer{addr: addr, size: size})
		var offset uint64 = 0
		for ; offset < size; offset += maxShardSize {
			shardLength := maxShardSize
			if shardLength > size-offset {
				shardLength = size - offset
			}
			goldLocation := Location{
				SegmentName: store.localServerName,
				Offset:      uint64(addr) + offset,
			}
			shard := Shard{
				Length:      shardLength,
				Gold:        []Location{goldLocation},
				ReplicaList: nil,
			}
			payload.Shards = append(payload.Shards, shard)
		}
	}

	var err error
	if forceCreate {
		err = store.metadata.Put(ctx, name, &payload)
	} else {
		err = store.metadata.Create(ctx, name, &payload)
	}

	if err != nil {
		store.unregisterBuffers(bufferList)
		return err
	}

	params := CatalogParams{
		IsGold:   true,
		AddrList: addrList,
		SizeList: sizeList,
	}
	store.catalog.Add(name, params)
	return nil
}

func (store *P2PStore) Unregister(ctx context.Context, name string) error {
	params, exist := store.catalog.Get(name)
	if !exist {
		return ErrPayloadNotOpened
	}

	for {
		payload, revision, err := store.metadata.Get(ctx, name)
		if err != nil {
			return err
		}

		if payload == nil {
			return ErrPayloadNotFound
		}

		for index := range payload.Shards {
			payload.Shards[index].Gold = nil
		}

		success, err := store.metadata.Update(ctx, name, payload, revision)
		if err != nil {
			return err
		}

		if success {
			store.catalog.Remove(name)
			for index := 0; index < len(params.AddrList); index++ {
				innerErr := store.memory.Remove(params.AddrList[index], params.SizeList[index])
				if innerErr != nil {
					log.Println("cascading error:", innerErr)
				}
			}
			return nil
		}
	}
}

type PayloadInfo struct {
	Name         string
	MaxShardSize uint64
	TotalSize    uint64
	SizeList     []uint64
}

func (store *P2PStore) List(ctx context.Context, namePrefix string) ([]PayloadInfo, error) {
	var result []PayloadInfo
	payloadList, err := store.metadata.List(ctx, namePrefix)
	if err != nil {
		return result, err
	}
	for _, payload := range payloadList {
		payloadInfo := PayloadInfo{
			Name:         payload.Name,
			TotalSize:    payload.Size,
			MaxShardSize: payload.MaxShardSize,
			SizeList:     payload.SizeList,
		}
		result = append(result, payloadInfo)
	}
	return result, nil
}

func (store *P2PStore) doGetReplica(ctx context.Context, payload *Payload, addrList []uintptr, sizeList []uint64) error {
	var wg sync.WaitGroup
	errChan := make(chan error, 1)

	var offset uint64 = 0
	taskID := 0
	maxShardSize := payload.MaxShardSize
	var registered []Buffer

	for i := 0; i < len(addrList); i++ {
		addr, size := addrList[i], sizeList[i]
		err := store.memory.Add(addr, size, "cpu:0")
		if err != nil {
			// Wait for transfers already started in earlier iterations:
			// unregistering memory that in-flight transfers still use is unsafe.
			wg.Wait()
			store.unregisterBuffers(registered)
			return err
		}
		registered = append(registered, Buffer{addr: addr, size: size})
		offset = 0
		for ; offset < size; offset += maxShardSize {
			source := addr + uintptr(offset)
			shard := payload.Shards[taskID]
			taskID++
			wg.Add(1)
			go func() {
				defer wg.Done()
				err := store.performTransfer(ctx, source, shard)
				if err != nil {
					select {
					case errChan <- err:
					default:
					}
				}
			}()
		}
	}

	wg.Wait()
	close(errChan)
	select {
	case err := <-errChan:
		if err != nil {
			store.unregisterBuffers(registered)
			return err
		}
	default:
	}
	return nil
}

func buffersFromLists(addrList []uintptr, sizeList []uint64) []Buffer {
	buffers := make([]Buffer, 0, len(addrList))
	for i := range addrList {
		buffers = append(buffers, Buffer{addr: addrList[i], size: sizeList[i]})
	}
	return buffers
}

func contains(slice []Location, value Location) bool {
	for _, item := range slice {
		if item == value {
			return true
		}
	}
	return false
}

func isSubsetOf(old *Payload, new *Payload) bool {
	if len(old.Shards) != len(new.Shards) {
		return false
	}
	for i := 0; i < len(old.Shards); i += 1 {
		for _, value := range old.Shards[i].Gold {
			if !contains(new.Shards[i].Gold, value) {
				return false
			}
		}
		for _, value := range old.Shards[i].ReplicaList {
			if !contains(new.Shards[i].ReplicaList, value) {
				return false
			}
		}
	}
	return true
}

func hasSameLayout(old *Payload, new *Payload) bool {
	if old.Size != new.Size || old.MaxShardSize != new.MaxShardSize ||
		len(old.SizeList) != len(new.SizeList) || len(old.Shards) != len(new.Shards) {
		return false
	}
	for i := range old.SizeList {
		if old.SizeList[i] != new.SizeList[i] {
			return false
		}
	}
	for i := range old.Shards {
		if old.Shards[i].Length != new.Shards[i].Length {
			return false
		}
	}
	return true
}

// validShardSize reports whether maxShardSize is non-zero and evenly divides
// the chunk size, so chunks never split a shard.
func (store *P2PStore) validShardSize(maxShardSize uint64) bool {
	maxChunkSize := store.memory.maxChunkSize
	return maxChunkSize != 0 && maxShardSize != 0 && maxChunkSize%maxShardSize == 0
}

// validateReplicaLayout checks that the caller's buffers describe exactly the
// registered layout. doGetReplica and updatePayloadMetadata walk the caller's
// sizes in MaxShardSize steps and index payload.Shards by position, so a
// mismatch would run past the shard list or transfer a stored shard length
// into a shorter buffer.
func (store *P2PStore) validateReplicaLayout(payload *Payload, sizeList []uint64) error {
	if !store.validShardSize(payload.MaxShardSize) || len(sizeList) != len(payload.SizeList) {
		return ErrInvalidArgument
	}
	var shardCount uint64
	for i, size := range sizeList {
		if size != payload.SizeList[i] {
			return ErrInvalidArgument
		}
		shardCount += size / payload.MaxShardSize
		if size%payload.MaxShardSize != 0 {
			shardCount++
		}
	}
	if shardCount != uint64(len(payload.Shards)) {
		return ErrInvalidArgument
	}
	return nil
}

// reconcilePayloadAfterTransfer decides whether a transfer must be retried
// after its metadata snapshot changed. A retry is only needed when at least
// one source used by the completed transfer disappeared.
func reconcilePayloadAfterTransfer(payload *Payload, revision int64,
	newPayload *Payload, newRevision int64) (*Payload, int64, bool, error) {
	if newPayload == nil {
		return nil, newRevision, false, ErrPayloadNotFound
	}
	if revision == newRevision {
		return payload, revision, false, nil
	}
	if !hasSameLayout(payload, newPayload) {
		return nil, newRevision, false, ErrInvalidArgument
	}
	// Carry the latest revision forward even when the completed transfer is
	// still valid (for example, another replica was added). This avoids
	// finalizing against a stale CAS revision and preserves concurrent updates.
	return newPayload, newRevision, !isSubsetOf(payload, newPayload), nil
}

func (store *P2PStore) GetReplica(ctx context.Context, name string, addrList []uintptr, sizeList []uint64) error {
	if len(addrList) != len(sizeList) || len(addrList) == 0 {
		return ErrInvalidArgument
	}

	if store.catalog.Contains(name) {
		return ErrPayloadOpened
	}

	payload, revision, err := store.metadata.Get(ctx, name)
	if err != nil {
		return err
	}
	if payload == nil {
		return ErrPayloadNotFound
	}
	if err := store.validateReplicaLayout(payload, sizeList); err != nil {
		return err
	}
	replicaBuffers := buffersFromLists(addrList, sizeList)
	for {
		err = store.doGetReplica(ctx, payload, addrList, sizeList)
		if err != nil {
			// doGetReplica rolls back the current round on failure.
			return err
		}
		newPayload, newRevision, err := store.metadata.Get(ctx, name)
		if err != nil {
			store.unregisterBuffers(replicaBuffers)
			return err
		}
		var retry bool
		payload, revision, retry, err = reconcilePayloadAfterTransfer(
			payload, revision, newPayload, newRevision)
		if err != nil {
			store.unregisterBuffers(replicaBuffers)
			return err
		}
		if !retry {
			break
		}
		// The completed transfer used a source that disappeared. Drop this
		// round's registration before retrying against the latest snapshot.
		store.unregisterBuffers(replicaBuffers)
	}
	err = store.updatePayloadMetadata(ctx, name, addrList, sizeList, payload, revision)
	if err != nil {
		store.unregisterBuffers(replicaBuffers)
		return err
	}
	return nil
}

func (store *P2PStore) performTransfer(ctx context.Context, source uintptr, shard Shard) error {
	retryCount := 0
	maxRetryCount := max(3, shard.Count())
	for retryCount < maxRetryCount {
		location := shard.GetLocation(retryCount)
		if location == nil {
			break
		}

		status, err := performTransferOnce(ctx, store.transfer, source, shard.Length, location, retryCount == 0)
		if err != nil {
			return err
		}

		if status == STATUS_COMPLETED {
			return nil
		}

		retryCount++
	}

	return ErrTooManyRetries
}

// batchTransport is the subset of TransferEngine a single transfer attempt
// needs. It lets the batch lifecycle be exercised without the native engine.
type batchTransport interface {
	allocateBatchID(batchSize int) (BatchID, error)
	openSegment(segmentName string, useCache bool) (int64, error)
	submitTransfer(batchID BatchID, requests []TransferRequest) error
	getTransferStatus(batchID BatchID, taskID int) (int, uint64, error)
	freeBatchID(batchID BatchID) error
}

func isTransferInFlight(status int) bool {
	return status == STATUS_WAITING || status == STATUS_PENDING
}

// performTransferOnce runs a single transfer attempt against the given
// location. The allocated batch ID is released on every return path.
//
// The engine refuses to free a batch while any of its tasks is still in
// flight (BatchBusy), so on context cancellation the task is drained to a
// terminal state before the deferred free runs. Cancellation latency is
// therefore bounded by the engine's own transfer timeout.
func performTransferOnce(ctx context.Context, transport batchTransport, source uintptr, length uint64, location *Location, useCache bool) (status int, err error) {
	batchID, err := transport.allocateBatchID(1)
	if err != nil {
		return STATUS_FAILED, err
	}
	defer func() {
		freeErr := transport.freeBatchID(batchID)
		if freeErr != nil {
			log.Println("cascading error: failed to free batch ID:", freeErr)
			if err == nil {
				err = freeErr
			}
		}
	}()

	targetID, err := transport.openSegment(location.SegmentName, useCache)
	if err != nil {
		return STATUS_FAILED, err
	}

	request := TransferRequest{
		Opcode:       OPCODE_READ,
		Source:       uint64(source),
		TargetID:     targetID,
		TargetOffset: location.Offset,
		Length:       length,
	}

	err = transport.submitTransfer(batchID, []TransferRequest{request})
	if err != nil {
		return STATUS_FAILED, err
	}

	status, err = waitTransfer(ctx, transport, batchID)
	if err != nil {
		return STATUS_FAILED, err
	}
	return status, nil
}

// Polling schedule for waitTransfer. The first pollSpinBudget polls run
// back-to-back so short transfers still complete with no added latency;
// after that the poller backs off exponentially from pollMinInterval to
// pollMaxInterval. The cap stays small because some transports (for example
// the NVLink async transport) only advance completion state when polled.
const (
	pollSpinBudget  = 128
	pollMinInterval = 100 * time.Microsecond
	pollMaxInterval = time.Millisecond
)

// sleepFn is the sleep used between polls. Tests replace it to observe the
// backoff schedule without depending on wall-clock timing.
var sleepFn = time.Sleep

// waitTransfer polls task 0 of batchID until it reaches a terminal state.
// The task is always driven to a terminal state, even if ctx is cancelled
// (the engine refuses to free a batch with in-flight tasks). Cancellation
// is then authoritative: if ctx is done by the time the task is terminal,
// ctx.Err() is returned regardless of the observed status.
//
// doGetReplica starts one goroutine per shard, so for a checkpoint-sized
// payload hundreds of pollers may be active at once. Spinning them all at
// full speed for a transfer that takes seconds buys nothing in completion
// latency and saturates cores; the spin budget plus backoff keeps the
// fast path for small transfers while bounding CPU on large ones.
func waitTransfer(ctx context.Context, transport batchTransport, batchID BatchID) (int, error) {
	status := STATUS_WAITING
	interval := pollMinInterval
	for polls := 0; ; polls++ {
		var err error
		status, _, err = transport.getTransferStatus(batchID, 0)
		if err != nil {
			return STATUS_FAILED, err
		}
		if !isTransferInFlight(status) {
			break
		}
		if polls < pollSpinBudget {
			continue
		}
		sleepFn(interval)
		if interval < pollMaxInterval {
			interval *= 2
			if interval > pollMaxInterval {
				interval = pollMaxInterval
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return STATUS_FAILED, err
	}
	return status, nil
}

func (store *P2PStore) updatePayloadMetadata(ctx context.Context, name string, addrList []uintptr, sizeList []uint64, payload *Payload, revision int64) error {
	for {
		taskID := 0
		maxShardSize := payload.MaxShardSize
		for i := 0; i < len(addrList); i++ {
			addr, size := addrList[i], sizeList[i]
			var offset uint64 = 0
			for ; offset < size; offset += maxShardSize {
				replicaLocation := Location{
					SegmentName: store.localServerName,
					Offset:      uint64(addr) + offset,
				}
				payload.Shards[taskID].ReplicaList = append(payload.Shards[taskID].ReplicaList, replicaLocation)
				taskID++
			}
		}

		success, err := store.metadata.Update(ctx, name, payload, revision)
		if err != nil {
			return err
		}
		if success {
			params := CatalogParams{
				IsGold:   false,
				AddrList: addrList,
				SizeList: sizeList,
			}
			store.catalog.Add(name, params)
			return nil
		} else {
			payload, revision, err = store.metadata.Get(ctx, name)
			if err != nil {
				return err
			}

			if payload == nil {
				return ErrPayloadNotFound
			}
			if err := store.validateReplicaLayout(payload, sizeList); err != nil {
				return err
			}
		}
	}
}

func (store *P2PStore) DeleteReplica(ctx context.Context, name string) error {
	params, exist := store.catalog.Get(name)
	if !exist {
		return ErrPayloadNotOpened
	}

	for {
		payload, revision, err := store.metadata.Get(ctx, name)
		if err != nil {
			return err
		}
		if payload == nil {
			return ErrPayloadNotFound
		}

		for idx, shard := range payload.Shards {
			var newReplicaList []Location
			for _, replica := range shard.ReplicaList {
				if replica.SegmentName != store.localServerName {
					newReplicaList = append(newReplicaList, replica)
				}
			}
			payload.Shards[idx].ReplicaList = newReplicaList
		}
		success, err := store.metadata.Update(ctx, name, payload, revision)
		if err != nil {
			return err
		}
		if success {
			store.catalog.Remove(name)
			for index := 0; index < len(params.AddrList); index++ {
				innerErr := store.memory.Remove(params.AddrList[index], params.SizeList[index])
				if innerErr != nil {
					log.Println("cascading error:", innerErr)
				}
			}
			return nil
		}
	}
}
