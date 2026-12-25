package main

import (
	"context"
	"encoding/json"
	"testing"
	"time"
	"unsafe"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

func TestWatchBatchPreservesTransactions(t *testing.T) {
	events := []*clientv3.Event{
		{Type: clientv3.EventTypePut, Kv: &mvccpb.KeyValue{
			Key: []byte("one"), Value: []byte("ready"), ModRevision: 8,
		}},
		{Type: clientv3.EventTypeDelete, Kv: &mvccpb.KeyValue{
			Key: []byte("two"), ModRevision: 8,
		}},
		{Type: clientv3.EventTypePut, Kv: &mvccpb.KeyValue{
			Key: []byte("three"), ModRevision: 13,
		}},
	}
	var revs []int64
	var rows [][]prefixChange
	save := func(rev int64, body []byte) {
		var batch []prefixChange
		if err := json.Unmarshal(body, &batch); err != nil {
			t.Fatal(err)
		}
		revs = append(revs, rev)
		rows = append(rows, batch)
	}
	if !deliverRevisions(events, save) || !deliverRevisions(nil, save) ||
		len(revs) != 2 || revs[0] != 8 || revs[1] != 13 ||
		len(rows[0]) != 2 || len(rows[1]) != 1 ||
		*rows[0][0].Value != "ready" || rows[0][1].Key != "two" ||
		rows[0][1].Value != nil || *rows[1][0].Value != "" {
		t.Fatalf("unexpected revisions %v, changes %v", revs, rows)
	}
	if deliverRevisions([]*clientv3.Event{nil}, save) {
		t.Fatal("invalid event accepted")
	}
}

func TestBatchWatchCleanupOwnsOnlyItsSubscription(t *testing.T) {
	const prefix = "/moonindex/test/servers/"
	var previous, current byte
	cancelled := make(chan struct{})
	done := make(chan struct{})
	storePrefixWatchMutex.Lock()
	storePrefixWatchCtx[prefix] = prefixWatchInfo{
		callbackContext: unsafe.Pointer(&current),
		cancel:          func() { close(cancelled) },
		done:            done,
	}
	storePrefixWatchMutex.Unlock()
	defer func() {
		storePrefixWatchMutex.Lock()
		delete(storePrefixWatchCtx, prefix)
		storePrefixWatchMutex.Unlock()
	}()

	late := make(chan struct{})
	go func() {
		stopBatchWatch(prefix, unsafe.Pointer(&previous))
		close(late)
	}()
	select {
	case <-cancelled:
		close(done)
		t.Fatal("late cleanup cancelled a newer subscription")
	case <-late:
	case <-time.After(time.Second):
		t.Fatal("late cleanup unexpectedly blocked")
	}
	returned := make(chan struct{})
	go func() {
		stopBatchWatch(prefix, unsafe.Pointer(&current))
		close(returned)
	}()
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("owner failed to cancel")
	}
	select {
	case <-returned:
		t.Fatal("released context before last callback exited")
	default:
	}
	close(done)
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("cleanup failed to drain")
	}
}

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
