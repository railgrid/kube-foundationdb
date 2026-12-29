package fdb

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"github.com/k3s-io/kine/pkg/tls"
	"github.com/stretchr/testify/assert"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"golang.org/x/sync/errgroup"
	"k8s.io/utils/env"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/elliotchance/orderedmap/v3"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

var connectionString = env.GetString("FDB_CONNECTION_STRING", "docker:docker@127.0.0.1:4500")

func TestMain(m *testing.M) {
	CleanDirOnStart = true
	logrus.SetLevel(logrus.WarnLevel)
	logrus.SetFormatter(&logrus.JSONFormatter{
		FieldMap: logrus.FieldMap{
			logrus.FieldKeyLevel: "severity",
			logrus.FieldKeyMsg:   "message",
		},
	})
	forceRetryTransaction = func(i int) bool { return i < 2 }

	code := m.Run()

	CleanDirOnStart = false
	os.Exit(code)
}

func TestFDB(t *testing.T) {
	n := 4
	sameKeyN := 3
	f := NewFDB(connectionString, tls.Config{}, "dir1", &sync.WaitGroup{})
	ctx, cancelCtx := context.WithTimeout(context.Background(), time.Duration(60)*time.Second)
	err := f.Start(ctx)
	require.NoError(t, err)
	createRecords(t, f, ctx, 500, 100) // fill up fdb
	cancelCtx()

	forceRetryTransaction = func(i int) bool { return i < 2 }

	f = NewFDB(connectionString, tls.Config{}, "dir2", &sync.WaitGroup{})
	ctx, cancelCtx = context.WithTimeout(context.Background(), time.Duration(60)*time.Second)
	defer cancelCtx()
	err = f.Start(ctx)
	require.NoError(t, err)

	watchAll := watchRange(ctx, f, "/abc/", 0)
	watchKey := watchRange(ctx, f, fmt.Sprintf("/abc/key%04d", n-1), 0)

	_, result, err := listPrefix(ctx, f, "/", "/registry/health", 0, 0, false)
	require.NoError(t, err)
	require.Empty(t, result)

	_, result, err = listPrefix(ctx, f, "/registry/health", "/registry/health", 0, 0, false)
	require.NoError(t, err)
	require.Len(t, result, 1, "Expected to find /registry/health in the list, but got: %v", result)

	events := orderedmap.NewOrderedMap[string, []*server.KeyValue]()
	history := make([]*server.Event, 0)

	nextRev, err := f.Create(ctx, "/abc/l/", []byte("/xyzV"), 0)
	require.NoError(t, err)

	event := &server.KeyValue{
		Key:            "/abc/l/",
		CreateRevision: nextRev,
		ModRevision:    nextRev,
		Value:          []byte("/xyzV"),
		Lease:          0,
	}

	events.Set("/abc/l/", []*server.KeyValue{event})
	history = append(history, &server.Event{Delete: false, Create: true, KV: event})
	currentRev := nextRev

	_, result, err = listPrefix(ctx, f, "/abc/l/", "/abc/l/", 0, currentRev, false)
	require.NoError(t, err)
	require.Equal(t, valuesAsSlice(events), result)

	for i := 0; i < n; i++ {
		for j := 0; j < sameKeyN; j++ {
			keyName := fmt.Sprintf("/abc/key%04d", i)
			value := []byte(fmt.Sprintf("val%04d", i))

			var event *server.KeyValue
			if j == 0 {
				_, getResult, err := f.Get(ctx, keyName, 0, false)
				require.NoError(t, err)
				require.Empty(t, getResult)

				nextRev, err = f.Create(ctx, keyName, value, 0)
				require.NoError(t, err)
				event = &server.KeyValue{
					Key:            keyName,
					CreateRevision: nextRev,
					ModRevision:    nextRev,
					Value:          value,
					Lease:          0,
				}
			} else {
				keyEvents := events.GetOrDefault(keyName, []*server.KeyValue{})
				prevRev := keyEvents[len(keyEvents)-1].ModRevision
				updatedRev, newKv, updated, err := f.Update(ctx, keyName, value, prevRev, 0)
				nextRev = updatedRev
				event = &server.KeyValue{
					Key:            keyName,
					CreateRevision: keyEvents[0].CreateRevision,
					ModRevision:    nextRev,
					Value:          value,
					Lease:          0,
				}
				require.NoError(t, err)
				require.True(t, updated)
				require.Equal(t, event, newKv)
			}

			_, err = f.Create(ctx, keyName, value, 0)
			require.Error(t, err)

			_, result, err = listPrefix(ctx, f, "/abc/", "/abc/key", 0, currentRev, false)
			require.NoError(t, err)
			require.Equal(t, valuesAsSlice(events), orEmpty(result))

			_, result, err = listPrefix(ctx, f, "/abc/", "", 0, currentRev, false)
			require.NoError(t, err)
			require.Equal(t, valuesAsSlice(events), orEmpty(result))

			_, result, err = listPrefix(ctx, f, "/abc/", "/abc/", 0, currentRev, false)
			require.NoError(t, err)
			require.Equal(t, valuesAsSlice(events), orEmpty(result))

			_, result, err = listPrefix(ctx, f, "/abc/", "/abc", 0, currentRev, false)
			require.NoError(t, err)
			require.Equal(t, valuesAsSlice(events), orEmpty(result))

			_, count, err := countPrefix(ctx, f, "/abc/", "/abc", currentRev)
			require.NoError(t, err)
			require.Equal(t, int64(events.Len()), count)

			rev, result, err := listPrefix(ctx, f, keyName, keyName, 0, 0, false)
			require.NoError(t, err)
			require.LessOrEqual(t, nextRev, rev)
			require.Equal(t, []*server.KeyValue{event}, result)

			_, count, err = countPrefix(ctx, f, keyName, keyName, 0)
			require.NoError(t, err)
			require.Equal(t, int64(1), count)

			rev, result, err = listPrefix(ctx, f, "/", keyName, 0, 0, false)
			require.NoError(t, err)
			require.NotContains(t, result, event)

			keyEvents := events.GetOrDefault(keyName, []*server.KeyValue{})
			var prevKv *server.KeyValue
			if j != 0 {
				prevKv = keyEvents[len(keyEvents)-1]
			}
			history = append(history, &server.Event{Delete: false, Create: j == 0, KV: event, PrevKV: prevKv})
			events.Set(keyName, append(keyEvents, event))
			currentRev = nextRev

			rev, result, err = listPrefix(ctx, f, "/abc/", "/abc/key", 0, currentRev, false)
			require.NoError(t, err)
			require.Equal(t, valuesAsSlice(events), result)
			require.LessOrEqual(t, currentRev, rev)

			_, resultKeysOnly, err := listPrefix(ctx, f, "/abc/", "/abc/key", 0, currentRev, true)
			require.NoError(t, err)
			require.Equal(t, len(result), len(resultKeysOnly))

			_, result, err = listPrefix(ctx, f, "/abc/key", "/abc/key", 0, currentRev, false)
			require.NoError(t, err)
			require.Empty(t, result)

			rev, result, err = listPrefix(ctx, f, keyName, keyName, 0, currentRev, false)
			require.NoError(t, err)
			require.LessOrEqual(t, nextRev, rev)
			require.Equal(t, []*server.KeyValue{event}, result)

			rev, result, err = listPrefix(ctx, f, "/", keyName, 0, currentRev, false)
			require.NoError(t, err)
			require.NotContains(t, result, event)

			rev, result, err = listPrefix(ctx, f, "/abc/", "/registry/health", 0, 1, false)
			require.NoError(t, err)
			require.Empty(t, result)
			require.LessOrEqual(t, nextRev, rev)

			fmt.Printf("%d\n", i)
		}
	}

	keyName := fmt.Sprintf("/abc/key%04d", 0)
	deleteRev, deleteEvent, deletedRet, err := f.Delete(ctx, keyName, 0)
	logrus.Tracef("Deleted %v", deleteEvent)

	require.NoError(t, err)
	require.True(t, deletedRet)

	currentRev = deleteRev

	keyEvents := events.GetOrDefault(keyName, []*server.KeyValue{})
	history = append(history, &server.Event{Delete: true, Create: false, KV: deleteEvent, PrevKV: keyEvents[len(keyEvents)-1]})
	events.Delete(keyName)

	rev, result, err := listPrefix(ctx, f, "/abc/", "/abc/key", 0, currentRev, false)
	require.NoError(t, err)
	require.Equal(t, valuesAsSlice(events), result)
	require.GreaterOrEqual(t, rev, currentRev)

	rev, result, err = listPrefix(ctx, f, "/abc/", "/abc/key", 0, 0, false)
	require.NoError(t, err)
	require.Equal(t, valuesAsSlice(events), result)
	require.GreaterOrEqual(t, rev, currentRev)

	for i := 0; i < len(history); {
		select {
		case watchedEvents := <-watchAll.Events:
			fmt.Printf("Watched %v\n", watchedEvents)
			for _, watchedEvent := range watchedEvents {
				if i == len(history) {
					require.Fail(t, "I: %d", i)
				}
				require.Equal(t, history[i].KV, watchedEvent.KV)
				i++
			}
		case <-ctx.Done():
			require.Fail(t, "context done")
		}
	}

	for i := 0; i < sameKeyN; {
		select {
		case watchedEvents := <-watchKey.Events:
			for _, watchedEvent := range watchedEvents {
				if i == n {
					require.Fail(t, "I: %d", i)
				}
				require.Equal(t, history[n*sameKeyN-sameKeyN+i+1], watchedEvent)
				i++
			}
		case <-ctx.Done():
			require.Fail(t, "context done")
		}
	}

	currentRev, err = f.CurrentRevision(ctx)
	require.NoError(t, err)
	require.LessOrEqual(t, history[len(history)-1].KV.ModRevision, currentRev)
}

func TestFDBLargeRecords(t *testing.T) {
	forceRetryTransaction = func(i int) bool { return i < 1 }

	f := NewFDB(connectionString, tls.Config{}, "dir1", &sync.WaitGroup{})
	ctx, cancelCtx := context.WithTimeout(context.Background(), time.Duration(100)*time.Second)
	defer cancelCtx()

	err := f.Start(ctx)
	require.NoError(t, err)

	watchLarge := watchRange(ctx, f, "/large/", 0)

	// CI runners drive a much smaller FDB than a dev machine; 300 x 2 MiB
	// records (written twice: by-revision + current-value) can back the commit
	// queue up past the transaction timeout there.
	recordCount, _ := env.GetInt("FDB_TEST_LARGE_RECORDS", 300)
	records := createRecords(t, f, ctx, recordCount, maxRecordSize)

	for i := 0; i < recordCount; {
		batch := <-watchLarge.Events
		for _, watchedEvent := range batch {
			i++
			require.Equal(t, records[watchedEvent.KV.Key], watchedEvent.KV.Value, "watched value for key '%s' does not match", watchedEvent.KV.Key)
		}
	}

	// Get record
	_, kv, err := f.Get(ctx, "/large/key42", 0, false)
	require.NoError(t, err)
	require.NotNil(t, kv)
	assert.Equal(t, "/large/key42", kv.Key)
	assert.True(t, bytes.Equal(records["/large/key42"], kv.Value), "value for key '/large/key42' does not match")

	_, kvKeyOnly, err := f.Get(ctx, "/large/key42", 0, true)
	require.NoError(t, err)
	require.NotNil(t, kvKeyOnly)
	assert.Equal(t, "/large/key42", kvKeyOnly.Key)
	kv.Value = nil
	assert.Equal(t, kv, kvKeyOnly)

	// List all records
	_, kvs, err := listPrefix(ctx, f, "/large/", "/large/", 0, 0, false)
	require.NoError(t, err)
	require.Equal(t, recordCount, len(kvs))

	// List all records
	_, kvs2, err := listPrefix(ctx, f, "/large/", "/large/key0", 0, 0, false)
	require.NoError(t, err)
	require.Equal(t, recordCount-1, len(kvs2))

	// Count all records
	_, count, err := countPrefix(ctx, f, "/large/", "/large/", 0)
	require.NoError(t, err)
	require.Equal(t, int64(recordCount), count)

	// Count all records
	_, count, err = countPrefix(ctx, f, "/large/", "/large/key0", 0)
	require.NoError(t, err)
	require.Equal(t, int64(recordCount)-1, count)

	// Verify listed records
	listedRecords := make(map[string][]byte)
	for _, kv := range kvs {
		listedRecords[kv.Key] = kv.Value
	}
	require.Equal(t, records, listedRecords, "listed records do not match created records")

	// Delete one record
	keyToDelete := "/large/key1"
	_, _, deleted, err := f.Delete(ctx, keyToDelete, 0)
	require.NoError(t, err)
	require.True(t, deleted, "record should be deleted")
	delete(records, keyToDelete)

	// Verify it's gone with Get
	_, kv, err = f.Get(ctx, keyToDelete, 0, false)
	require.NoError(t, err)
	require.Nil(t, kv, "deleted record should not be found with Get")

	// Verify it's gone with List
	_, kvsAfterDelete, err := listPrefix(ctx, f, "/large/", "", 0, 0, false)
	require.NoError(t, err)
	require.Len(t, kvsAfterDelete, recordCount-1, "listKeyValue should have one less record after delete")

	listedRecordsAfterDelete := make(map[string][]byte)
	for _, kv := range kvsAfterDelete {
		listedRecordsAfterDelete[kv.Key] = kv.Value
	}
	require.Equal(t, records, listedRecordsAfterDelete, "listed records after delete do not match expected")
}

func TestCompaction(t *testing.T) {
	forceRetryTransaction = func(i int) bool { return i < 2 }

	keyName := "/abc/key123"
	value := []byte("val123")
	newValue := []byte("newVal123")
	updatedLease := int64(123)

	f := NewFDB(connectionString, tls.Config{}, "dir1", &sync.WaitGroup{})
	ctx, cancelCtx := context.WithTimeout(context.Background(), time.Duration(20)*time.Second)
	defer cancelCtx()

	err := f.Start(ctx)
	require.NoError(t, err)

	// Create a key
	nextRev, err := f.Create(ctx, keyName, value, 0)
	require.NoError(t, err)
	require.Greater(t, nextRev, int64(0), "Expected a valid revision after creation")

	// Update the key
	updatedRev, updatedKv, updated, err := f.Update(ctx, keyName, newValue, nextRev, updatedLease)
	require.NoError(t, err)
	require.True(t, updated, "Expected the key to be updated")
	require.Equal(t, nextRev, updatedKv.CreateRevision, "CreateRevision should match the original")
	require.GreaterOrEqual(t, updatedRev, updatedKv.ModRevision, "ModRevision less than or equal to the new revision")
	require.Equal(t, keyName, updatedKv.Key, "Key should match the original key")
	require.Equal(t, newValue, updatedKv.Value, "Value should be updated value")
	require.Equal(t, updatedLease, updatedKv.Lease, "Lease should match the provided lease")

	// Get created value by revision
	_, kv, err := f.Get(ctx, keyName, updatedRev-1, false)
	require.NoError(t, err)
	require.NotNil(t, kv, "Expected to find the key after compaction")
	require.Equal(t, value, kv.Value, "Value should match the updated value")

	// Compact the database
	compactRev, err := f.Compact(ctx, updatedRev)
	require.NoError(t, err)
	require.Greater(t, compactRev, int64(0), "Expected a valid revision after compaction")

	// Get value by revision
	_, _, err = f.Get(ctx, keyName, updatedRev-1, false)
	require.ErrorIs(t, err, server.ErrCompacted)

	// Verify the key still exists after compaction
	_, kv, err = f.Get(ctx, keyName, 0, false)
	require.NoError(t, err)
	require.NotNil(t, kv, "Expected to find the key after compaction")
	require.Equal(t, keyName, kv.Key, "Key should match the original key")
	require.GreaterOrEqual(t, updatedRev, kv.ModRevision, "ModRevision less than or equal to the new revision")
	require.Equal(t, newValue, kv.Value, "Value should match the updated value")

	// Verify the health key exists
	_, kv, err = f.Get(ctx, "/registry/health", 0, false)
	require.NoError(t, err)
	require.NotNil(t, kv, "Expected to find the key after compaction")

	// Verify the key can still be listed
	_, kvs, err := listPrefix(ctx, f, "/abc/", "/abc/key", 0, 0, false)
	require.NoError(t, err)
	require.Len(t, kvs, 1, "Expected to find one key after compaction")
	require.Equal(t, keyName, kvs[0].Key, "Listed key should match the original key")
	require.GreaterOrEqual(t, updatedRev, kvs[0].ModRevision, "Listed key ModRevision should match the updated revision")
	require.Equal(t, newValue, kvs[0].Value, "Listed key Value should match the updated value")

	// Verify the key can still be counted
	_, count, err := countPrefix(ctx, f, "/abc/", "/abc/key", 0)
	require.NoError(t, err)
	require.Equal(t, int64(1), count, "Expected to count one key after compaction")

	// A watch from a compacted revision is refused with the compact revision
	watch := watchRange(ctx, f, keyName, updatedRev)
	require.Equal(t, updatedRev, watch.CompactRevision, "Expected the watch from a compacted revision to report the compact revision")
	require.GreaterOrEqual(t, watch.CurrentRevision, updatedRev)

	// Verify the key can still be watched from past the compaction
	watch = watchRange(ctx, f, keyName, updatedRev+1)
	require.Zero(t, watch.CompactRevision)

	// Verify the key can still be deleted
	deleteRev, deleteKv, deleted, err := f.Delete(ctx, keyName, 0)
	require.NoError(t, err)
	require.True(t, deleted, "Expected the key to be deleted")
	require.GreaterOrEqual(t, deleteRev, updatedRev, "Expected a valid revision after deletion")
	require.Equal(t, keyName, deleteKv.Key, "Deleted key should match the original key")
	require.Equal(t, newValue, deleteKv.Value, "Deleted key Value should match the updated value")
	require.Equal(t, updatedLease, deleteKv.Lease, "Lease should match the provided lease")
	select {
	case events := <-watch.Events:
		require.Len(t, events, 1, "Expected one event after deleting the watched key")
		require.True(t, events[0].Delete)
		require.Equal(t, keyName, events[0].KV.Key, "Watched key should match the original key")
		require.Equal(t, deleteRev, events[0].KV.ModRevision, "Watched key ModRevision should match the delete revision")
	case wRrr := <-watch.Errorc:
		require.NoError(t, wRrr, "Expected no error while watching the key")
	case <-time.After(10 * time.Second):
		require.Fail(t, "Expected the delete to be watched")
	}

	// Verify the key is gone after deletion
	_, kv, err = f.Get(ctx, keyName, 0, false)
	require.NoError(t, err)
	require.Nil(t, kv, "Expected to not find the key after deletion")

	// Verify the key is gone in the list
	_, kvs, err = listPrefix(ctx, f, "/abc/", "/abc/key", 0, 0, false)
	require.NoError(t, err)
	require.Empty(t, kvs, "Expected to not find the key in the list after deletion")

	// Verify the key is gone in the count
	_, count, err = countPrefix(ctx, f, "/abc/", "/abc/key", 0)
	require.NoError(t, err)
	require.Equal(t, int64(0), count, "Expected to count zero keys after deletion")

	// Verify the compact revision is can be done for an empty list
	_, err = f.Compact(ctx, deleteRev)
	require.NoError(t, err)

	// Verify the health key exists
	_, kv, err = f.Get(ctx, "/registry/health", 0, false)
	require.NoError(t, err)
	require.NotNil(t, kv, "Expected to find the key after compaction")

	// Verify the key does not exist
	watch = watchRange(ctx, f, keyName, 0)
	select {
	case events := <-watch.Events:
		require.Lenf(t, events, 0, "Expected no events after watching the deleted key")
	case wRrr := <-watch.Errorc:
		require.NoError(t, wRrr, "Expected no error while watching the key")
	case <-time.After(3 * time.Second):
		// No events as expected
	}

	// Verify the old revision cannot be watched
	watch = watchRange(ctx, f, keyName, updatedRev)
	require.Equal(t, deleteRev, watch.CompactRevision)
	require.GreaterOrEqual(t, watch.CurrentRevision, deleteRev)
}

// Compacting to a revision keeps, per key, the newest revision at or below
// it: a read pinned between the compact revision and the key's next change
// still needs that value.
func TestCompactionKeepsRevisionReadableAfterLaterUpdate(t *testing.T) {
	forceRetryTransaction = func(i int) bool { return false }

	f := NewFDB(connectionString, tls.Config{}, "dir-compact-pinned", &sync.WaitGroup{})
	ctx, cancelCtx := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelCtx()
	require.NoError(t, f.Start(ctx))

	createRev, err := f.Create(ctx, "/pinned/a", []byte("v1"), 0)
	require.NoError(t, err)
	// an unrelated write gives a revision to compact to and to read at
	otherRev, err := f.Create(ctx, "/pinned/b", []byte("other"), 0)
	require.NoError(t, err)
	_, _, updated, err := f.Update(ctx, "/pinned/a", []byte("v2"), createRev, 0)
	require.NoError(t, err)
	require.True(t, updated)

	_, err = f.Compact(ctx, otherRev)
	require.NoError(t, err)

	_, kv, err := f.Get(ctx, "/pinned/a", otherRev, false)
	require.NoError(t, err)
	require.NotNil(t, kv, "the value current at the compact revision must stay readable")
	require.Equal(t, []byte("v1"), kv.Value)
	require.Equal(t, createRev, kv.ModRevision)

	_, kvs, err := listPrefix(ctx, f, "/pinned/", "/pinned/", 0, otherRev, false)
	require.NoError(t, err)
	require.Len(t, kvs, 2)
	require.Equal(t, []byte("v1"), kvs[0].Value)

	_, _, err = f.Get(ctx, "/pinned/a", createRev, false)
	require.ErrorIs(t, err, server.ErrCompacted)
}

// The reported revision is the newest write of the directory: it does not
// move while nothing is written, and reads, write responses, the watch
// cursor and the watch batches all agree on it. kine relies on that to tell
// which watchers are caught up before it sends watch progress.
func TestRevisionOnlyAdvancesOnWrites(t *testing.T) {
	forceRetryTransaction = func(i int) bool { return false }

	f := NewFDB(connectionString, tls.Config{}, "dir-revisions", &sync.WaitGroup{})
	ctx, cancelCtx := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelCtx()
	require.NoError(t, f.Start(ctx))

	w := f.Watch(ctx, 0)
	require.Zero(t, w.CompactRevision)

	createRev, err := f.Create(ctx, "/rev/a", []byte("v"), 0)
	require.NoError(t, err)

	// the first batch reports where the watch starts; the next one the write
	first := <-w.Eventc
	require.Empty(t, first.Events)
	require.Equal(t, w.CurrentRevision, first.CurrentRev)
	require.Less(t, first.CurrentRev, createRev)
	batch := <-w.Eventc
	require.Len(t, batch.Events, 1)
	require.Equal(t, createRev, batch.CurrentRev)

	for range 3 {
		time.Sleep(50 * time.Millisecond)

		rev, kv, err := f.Get(ctx, "/rev/a", 0, false)
		require.NoError(t, err)
		require.NotNil(t, kv)
		require.Equal(t, createRev, rev, "a read reports the newest write")

		rev, _, err = listPrefix(ctx, f, "/rev/", "/rev/", 0, 0, false)
		require.NoError(t, err)
		require.Equal(t, createRev, rev)

		rev, _, err = countPrefix(ctx, f, "/rev/", "/rev/", 0)
		require.NoError(t, err)
		require.Equal(t, createRev, rev)

		rev, err = f.CurrentRevision(ctx)
		require.NoError(t, err)
		require.Equal(t, createRev, rev, "the watch cursor is the newest event")
	}

	// a failed write reports it too
	rev, _, updated, err := f.Update(ctx, "/rev/a", []byte("v2"), createRev-1, 0)
	require.NoError(t, err)
	require.False(t, updated)
	require.Equal(t, createRev, rev)

	_, _, err = f.Get(ctx, "/rev/a", createRev+1, false)
	require.ErrorIs(t, err, server.ErrFutureRev)

	select {
	case batch := <-w.Eventc:
		require.Failf(t, "unexpected batch", "nothing was written, got %v", batch)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestWatchAll(t *testing.T) {
	forceRetryTransaction = func(i int) bool { return i < 2 }

	maxBatchSize = 10
	recordsCount := 53

	f := NewFDB(connectionString, tls.Config{}, "dir1", &sync.WaitGroup{})
	ctx, cancelCtx := context.WithTimeout(context.Background(), time.Duration(3)*time.Second)
	defer cancelCtx()

	err := f.Start(ctx)
	require.NoError(t, err)

	w := watchRange(ctx, f, "/large/", 0)

	createRecords(t, f, ctx, recordsCount, 2)

	totalRecords := 0
	for totalRecords < recordsCount {
		select {
		case events := <-w.Events:
			totalRecords += len(events)
		case <-ctx.Done():
			require.Fail(t, "context done")
		}
	}

	require.Equal(t, recordsCount, totalRecords)
}

func TestExceedSizeLarge(t *testing.T) {
	key := "/large/too_large_key"
	value := make([]byte, maxRecordSize+1)
	_, err := rand.Read(value)
	require.NoError(t, err)

	f := NewFDB(connectionString, tls.Config{}, "dir1", &sync.WaitGroup{})
	ctx, cancelCtx := context.WithTimeout(context.Background(), time.Duration(3)*time.Second)
	defer cancelCtx()

	err = f.Start(ctx)
	require.NoError(t, err)

	_, err = f.Create(ctx, key, value, 0)
	require.ErrorIs(t, err, rpctypes.ErrRequestTooLarge)

	_, _, _, err = f.Update(ctx, key, value, 0, 0)
	require.ErrorIs(t, err, rpctypes.ErrRequestTooLarge)
}

func TestFailUnavailableServer(t *testing.T) {
	transactionTimeout = 1 * time.Second

	f := NewFDB("any:any@1.2.3.4:9999", tls.Config{}, "dir1", &sync.WaitGroup{})
	ctx, cancelCtx := context.WithTimeout(context.Background(), time.Duration(3)*time.Second)
	defer cancelCtx()

	err := f.Start(ctx)
	require.Error(t, err)
}

func createRecords(t *testing.T, f server.Backend, ctx context.Context, recordCount int, recordSize int) map[string][]byte {
	g := errgroup.Group{}
	g.SetLimit(50)
	records := make(map[string][]byte, recordCount)
	for i := 0; i < recordCount; i++ {
		key := fmt.Sprintf("/large/key%d", i)
		value := make([]byte, recordSize)
		_, err := rand.Read(value)
		require.NoError(t, err)
		records[key] = value
		v := func(key string, value []byte) (e error) {
			_, err := f.Create(ctx, key, value, 0)
			return err
		}
		g.Go(func() error { return v(key, value) })
	}
	require.NoError(t, g.Wait())
	return records
}

func orEmpty(result []*server.KeyValue) []*server.KeyValue {
	if result == nil {
		result = make([]*server.KeyValue, 0)
	}
	return result
}

func valuesAsSlice(events *orderedmap.OrderedMap[string, []*server.KeyValue]) []*server.KeyValue {
	flat := make([]*server.KeyValue, 0)
	for _, kvs := range slices.Collect(events.Values()) {
		flat = append(flat, kvs[len(kvs)-1])
	}

	slices.SortFunc(flat, func(a, b *server.KeyValue) int {
		if a.Key < b.Key {
			return -1
		} else {
			return 1
		}
	})

	return flat
}

// kine asks for limit+1 records and trims exactly one to learn whether there
// are more, so a list must never return more than its limit.
func TestListHonoursLimit(t *testing.T) {
	forceRetryTransaction = func(i int) bool { return false }

	f := NewFDB(connectionString, tls.Config{}, "dir-list-limit", &sync.WaitGroup{})
	ctx, cancelCtx := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelCtx()
	require.NoError(t, f.Start(ctx))

	const keys = 7
	for i := range keys {
		_, err := f.Create(ctx, fmt.Sprintf("/limit/key%d", i), []byte("v"), 0)
		require.NoError(t, err)
	}
	// a key with history and a deleted key between the live ones
	_, _, _, err := f.Update(ctx, "/limit/key2", []byte("v2"), mustRev(t, ctx, f, "/limit/key2"), 0)
	require.NoError(t, err)
	_, _, deleted, err := f.Delete(ctx, "/limit/key3", mustRev(t, ctx, f, "/limit/key3"))
	require.NoError(t, err)
	require.True(t, deleted)
	live := []string{"/limit/key0", "/limit/key1", "/limit/key2", "/limit/key4", "/limit/key5", "/limit/key6"}

	for limit := int64(1); limit <= int64(len(live))+1; limit++ {
		for _, keysOnly := range []bool{false, true} {
			_, kvs, err := listPrefix(ctx, f, "/limit/", "/limit/", limit, 0, keysOnly)
			require.NoError(t, err)
			want := live[:min(int(limit), len(live))]
			got := make([]string, 0, len(kvs))
			for _, kv := range kvs {
				got = append(got, kv.Key)
			}
			require.Equal(t, want, got, "limit=%d keysOnly=%v", limit, keysOnly)
		}
	}

	// paging from a start key
	_, kvs, err := listPrefix(ctx, f, "/limit/", "/limit/key1", 2, 0, false)
	require.NoError(t, err)
	require.Len(t, kvs, 2)
	require.Equal(t, "/limit/key2", kvs[0].Key)
	require.Equal(t, []byte("v2"), kvs[0].Value)
	require.Equal(t, "/limit/key4", kvs[1].Key)
}

func mustRev(t *testing.T, ctx context.Context, f server.Backend, key string) int64 {
	t.Helper()
	_, kv, err := f.Get(ctx, key, 0, false)
	require.NoError(t, err)
	require.NotNil(t, kv)
	return kv.ModRevision
}
