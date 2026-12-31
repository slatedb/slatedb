package slatedb_test

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	slatedb "slatedb.io/slatedb-go/uniffi"
)

const testDBPath = "test-db"

const (
	dbRequestCountMetricName = "slatedb.db.request_count"
	dbWriteOpsMetricName     = "slatedb.db.write_ops"
)

type testDB struct {
	db   *slatedb.Db
	open bool
}

type testReader struct {
	reader *slatedb.DbReader
	open   bool
}

func openTestAdmin(t *testing.T, store *slatedb.ObjectStore, configure func(*testing.T, *slatedb.AdminBuilder)) *slatedb.Admin {
	t.Helper()

	builder := slatedb.NewAdminBuilder(testDBPath, store)
	defer builder.Destroy()

	if configure != nil {
		configure(t, builder)
	}

	admin, err := builder.Build()
	if err != nil {
		t.Fatalf("AdminBuilder.Build(): %v", err)
	}

	t.Cleanup(admin.Destroy)
	return admin
}

func newMemoryStore(t *testing.T) *slatedb.ObjectStore {
	t.Helper()

	store, err := slatedb.ObjectStoreResolve("memory:///")
	if err != nil {
		t.Fatalf("ObjectStoreResolve(memory:///): %v", err)
	}
	t.Cleanup(store.Destroy)
	return store
}

// newLocalStore returns a local-filesystem object store rooted at `/` together
// with a fresh temp-directory DB path relative to that root. SlateDB requires
// the resolved store to have an empty path, so the directory is carried as the
// path passed to the builders rather than baked into the store URL.
func newLocalStore(t *testing.T) (*slatedb.ObjectStore, string) {
	t.Helper()

	store, err := slatedb.ObjectStoreResolve("file:///")
	if err != nil {
		t.Fatalf("ObjectStoreResolve(file:///): %v", err)
	}
	t.Cleanup(store.Destroy)
	return store, strings.TrimPrefix(t.TempDir(), "/")
}

func openTestDB(t *testing.T, store *slatedb.ObjectStore, configure func(*testing.T, *slatedb.DbBuilder)) *testDB {
	t.Helper()

	builder := slatedb.NewDbBuilder(testDBPath, store)
	defer builder.Destroy()

	if configure != nil {
		configure(t, builder)
	}

	db, err := builder.Build()
	if err != nil {
		t.Fatalf("Build(): %v", err)
	}

	handle := &testDB{db: db, open: true}
	t.Cleanup(func() {
		if handle.db == nil {
			return
		}
		if handle.open {
			if err := handle.db.Shutdown(); err != nil {
				t.Errorf("Shutdown(): %v", err)
			}
		}
		handle.db.Destroy()
	})

	return handle
}

func openTestReader(t *testing.T, store *slatedb.ObjectStore, configure func(*testing.T, *slatedb.DbReaderBuilder)) *testReader {
	t.Helper()

	builder := slatedb.NewDbReaderBuilder(testDBPath, store)
	defer builder.Destroy()

	if configure != nil {
		configure(t, builder)
	}

	reader, err := builder.Build()
	if err != nil {
		t.Fatalf("DbReaderBuilder.Build(): %v", err)
	}

	handle := &testReader{reader: reader, open: true}
	t.Cleanup(func() {
		if handle.reader == nil {
			return
		}
		if handle.open {
			if err := handle.reader.Shutdown(); err != nil {
				t.Errorf("DbReader.Shutdown(): %v", err)
			}
		}
		handle.reader.Destroy()
	})

	return handle
}

func openTestSlateDbWalReader(t *testing.T, store *slatedb.ObjectStore) *slatedb.SlateDbWalReader {
	t.Helper()

	reader, err := slatedb.NewSlateDbWalReader(testDBPath, store)
	if err != nil {
		t.Fatalf("NewSlateDbWalReader(): %v", err)
	}
	if reader == nil {
		t.Fatal("NewSlateDbWalReader(): got nil reader")
	}

	t.Cleanup(reader.Destroy)
	return reader
}

func bytesPtr(b []byte) *[]byte {
	clone := append([]byte(nil), b...)
	return &clone
}

func uint64Ptr(v uint64) *uint64 {
	return &v
}

func trackWriteHandle(t *testing.T, handle *slatedb.WriteHandle) *slatedb.WriteHandle {
	t.Helper()
	if handle == nil {
		t.Fatal("got nil write handle")
	}
	t.Cleanup(handle.Destroy)
	return handle
}

func awaitDurable(t *testing.T, handle *slatedb.WriteHandle) {
	t.Helper()
	if err := handle.AwaitDurable(); err != nil {
		t.Fatalf("WriteHandle.AwaitDurable(): %v", err)
	}
}

func drainIterator(t *testing.T, iter *slatedb.DbIterator) []slatedb.KeyValue {
	t.Helper()

	var rows []slatedb.KeyValue
	for {
		row, err := iter.Next()
		if err != nil {
			t.Fatalf("iterator Next(): %v", err)
		}
		if row == nil {
			return rows
		}
		rows = append(rows, *row)
	}
}

func readWalBatchesThrough(
	t *testing.T,
	iter *slatedb.SlateDbWalIterator,
	endWalFileID uint64,
) []slatedb.WalRows {
	t.Helper()

	var batches []slatedb.WalRows
	for len(batches) == 0 || batches[len(batches)-1].LastConsumedWalFileId < endWalFileID {
		batch, err := iter.Next()
		if err != nil {
			t.Fatalf("wal iterator Next(): %v", err)
		}
		if batch == nil {
			t.Fatal("live WAL iterator ended unexpectedly")
		}
		batches = append(batches, *batch)
	}
	return batches
}

func requireRows(t *testing.T, got []slatedb.KeyValue, wantKeys []string, wantValues []string) {
	t.Helper()

	if len(got) != len(wantKeys) || len(got) != len(wantValues) {
		t.Fatalf("row expectation mismatch: got=%d wantKeys=%d wantValues=%d", len(got), len(wantKeys), len(wantValues))
	}

	for i, row := range got {
		if string(row.Key) != wantKeys[i] {
			t.Fatalf("row %d key mismatch: got=%q want=%q", i, row.Key, wantKeys[i])
		}
		if !bytes.Equal(row.Value, []byte(wantValues[i])) {
			t.Fatalf("row %d value mismatch: got=%q want=%q", i, row.Value, wantValues[i])
		}
	}
}

func waitUntil(t *testing.T, timeout time.Duration, step time.Duration, check func() (bool, error)) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var lastErr error

	for {
		ok, err := check()
		if err == nil && ok {
			return
		}
		lastErr = err

		if time.Now().After(deadline) {
			if lastErr != nil {
				t.Fatalf("timed out after %s: %v", timeout, lastErr)
			}
			t.Fatalf("timed out after %s", timeout)
		}

		time.Sleep(step)
	}
}

type logCollector struct {
	mu      sync.Mutex
	records []slatedb.LogRecord
}

func (c *logCollector) Log(record slatedb.LogRecord) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.records = append(c.records, cloneLogRecord(record))
}

func (c *logCollector) matchingRecord(predicate func(slatedb.LogRecord) bool) (slatedb.LogRecord, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, record := range c.records {
		if predicate(record) {
			return cloneLogRecord(record), true
		}
	}

	return slatedb.LogRecord{}, false
}

func cloneLogRecord(record slatedb.LogRecord) slatedb.LogRecord {
	return slatedb.LogRecord{
		Level:      record.Level,
		Target:     record.Target,
		Message:    record.Message,
		ModulePath: cloneStringPtr(record.ModulePath),
		File:       cloneStringPtr(record.File),
		Line:       cloneUint32Ptr(record.Line),
	}
}

func cloneStringPtr(value *string) *string {
	if value == nil {
		return nil
	}

	cloned := *value
	return &cloned
}

func cloneUint32Ptr(value *uint32) *uint32 {
	if value == nil {
		return nil
	}

	cloned := *value
	return &cloned
}

type testMetricsRecorder struct {
	mu              sync.Mutex
	counters        map[string]uint64
	gauges          map[string]int64
	upDownCounters  map[string]int64
	histogramValues map[string][]float64
}

func newTestMetricsRecorder() *testMetricsRecorder {
	return &testMetricsRecorder{
		counters:        make(map[string]uint64),
		gauges:          make(map[string]int64),
		upDownCounters:  make(map[string]int64),
		histogramValues: make(map[string][]float64),
	}
}

func (r *testMetricsRecorder) RegisterCounter(name string, _ *string, labels []slatedb.MetricLabel) slatedb.Counter {
	key := metricKey(name, labels)

	r.mu.Lock()
	r.counters[key] = 0
	r.mu.Unlock()

	return testCounterHandle(func(value uint64) {
		r.mu.Lock()
		r.counters[key] += value
		r.mu.Unlock()
	})
}

func (r *testMetricsRecorder) RegisterGauge(name string, _ *string, labels []slatedb.MetricLabel) slatedb.Gauge {
	key := metricKey(name, labels)

	r.mu.Lock()
	r.gauges[key] = 0
	r.mu.Unlock()

	return testGaugeHandle(func(value int64) {
		r.mu.Lock()
		r.gauges[key] = value
		r.mu.Unlock()
	})
}

func (r *testMetricsRecorder) RegisterUpDownCounter(name string, _ *string, labels []slatedb.MetricLabel) slatedb.UpDownCounter {
	key := metricKey(name, labels)

	r.mu.Lock()
	r.upDownCounters[key] = 0
	r.mu.Unlock()

	return testUpDownCounterHandle(func(value int64) {
		r.mu.Lock()
		r.upDownCounters[key] += value
		r.mu.Unlock()
	})
}

func (r *testMetricsRecorder) RegisterHistogram(name string, _ *string, labels []slatedb.MetricLabel, _ []float64) slatedb.Histogram {
	key := metricKey(name, labels)

	r.mu.Lock()
	r.histogramValues[key] = nil
	r.mu.Unlock()

	return testHistogramHandle(func(value float64) {
		r.mu.Lock()
		r.histogramValues[key] = append(r.histogramValues[key], value)
		r.mu.Unlock()
	})
}

func (r *testMetricsRecorder) counterValue(name string, labels []slatedb.MetricLabel) (uint64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	value, ok := r.counters[metricKey(name, labels)]
	return value, ok
}

type testCounterHandle func(uint64)

func (h testCounterHandle) Increment(value uint64) {
	h(value)
}

type testGaugeHandle func(int64)

func (h testGaugeHandle) Set(value int64) {
	h(value)
}

type testUpDownCounterHandle func(int64)

func (h testUpDownCounterHandle) Increment(value int64) {
	h(value)
}

type testHistogramHandle func(float64)

func (h testHistogramHandle) Record(value float64) {
	h(value)
}

func metricKey(name string, labels []slatedb.MetricLabel) string {
	if len(labels) == 0 {
		return name
	}

	parts := make([]string, 0, len(labels))
	for _, label := range labels {
		parts = append(parts, label.Key+"="+label.Value)
	}
	return name + "|" + strings.Join(parts, ",")
}

type concatMergeOperator struct{}

func (concatMergeOperator) Merge(_ []byte, existingValue *[]byte, operand []byte) ([]byte, error) {
	size := len(operand)
	if existingValue != nil {
		size += len(*existingValue)
	}

	merged := make([]byte, 0, size)
	if existingValue != nil {
		merged = append(merged, (*existingValue)...)
	}
	merged = append(merged, operand...)
	return merged, nil
}

func seedWalFiles(t *testing.T, store *slatedb.ObjectStore) {
	t.Helper()

	handle := openTestDB(t, store, func(t *testing.T, builder *slatedb.DbBuilder) {
		t.Helper()
		if err := builder.WithMergeOperator(concatMergeOperator{}); err != nil {
			t.Fatalf("WithMergeOperator(): %v", err)
		}
	})

	if _, err := handle.db.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatalf("Put(a): %v", err)
	}
	if _, err := handle.db.Put([]byte("b"), []byte("2")); err != nil {
		t.Fatalf("Put(b): %v", err)
	}
	if err := handle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeWal}); err != nil {
		t.Fatalf("FlushWithOptions(Wal) for value rows: %v", err)
	}

	if _, err := handle.db.Delete([]byte("a")); err != nil {
		t.Fatalf("Delete(a): %v", err)
	}
	if err := handle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeWal}); err != nil {
		t.Fatalf("FlushWithOptions(Wal) for tombstone row: %v", err)
	}

	if _, err := handle.db.Merge([]byte("m"), []byte("x")); err != nil {
		t.Fatalf("Merge(m): %v", err)
	}
	if err := handle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeWal}); err != nil {
		t.Fatalf("FlushWithOptions(Wal) for merge row: %v", err)
	}
	if err := handle.db.Shutdown(); err != nil {
		t.Fatalf("Shutdown() after seeding WAL files: %v", err)
	}
	handle.open = false
}

func appendWalValue(t *testing.T, store *slatedb.ObjectStore, key, value string) {
	t.Helper()

	handle := openTestDB(t, store, func(t *testing.T, builder *slatedb.DbBuilder) {
		t.Helper()
		if err := builder.WithMergeOperator(concatMergeOperator{}); err != nil {
			t.Fatalf("WithMergeOperator(): %v", err)
		}
	})

	if _, err := handle.db.Put([]byte(key), []byte(value)); err != nil {
		t.Fatalf("Put(%s): %v", key, err)
	}
	if err := handle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeWal}); err != nil {
		t.Fatalf("FlushWithOptions(Wal) for %s: %v", key, err)
	}
	if err := handle.db.Shutdown(); err != nil {
		t.Fatalf("Shutdown() after appending %s: %v", key, err)
	}
	handle.open = false
}

func TestDbLifecycleAndStatus(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, func(t *testing.T, builder *slatedb.DbBuilder) {
		t.Helper()
		blockCache, err := slatedb.DbCacheNewMokaCache(slatedb.MokaCacheOptions{MaxCapacity: 128 * 1024 * 1024})
		if err != nil {
			t.Fatalf("NewMokaCache: %v", err)
		}
		metaCache, err := slatedb.DbCacheNewFoyerCache(slatedb.FoyerCacheOptions{
			MaxCapacity: 256 * 1024 * 1024,
			Shards:      uint64(runtime.NumCPU()),
		})
		if err != nil {
			t.Fatalf("NewFoyerCache: %v", err)
		}
		dbCache, err := slatedb.DbCacheNewSplitCache(blockCache, metaCache)
		if err != nil {
			t.Fatalf("NewSplitCache: %v", err)
		}
		if err := builder.WithDbCache(dbCache, 0); err != nil {
			t.Fatalf("WithMergeOperator(): %v", err)
		}
	})

	status := handle.db.Status()
	if status.CloseReason != nil {
		t.Fatalf("Status() on open db: got close reason %v, want nil", *status.CloseReason)
	}

	if _, err := handle.db.Put([]byte("lifecycle"), []byte("value")); err != nil {
		t.Fatalf("Put(): %v", err)
	}

	if err := handle.db.Shutdown(); err != nil {
		t.Fatalf("Shutdown(): %v", err)
	}
	handle.open = false

	status = handle.db.Status()
	if status.CloseReason == nil {
		t.Fatalf("Status() after Shutdown(): got nil close reason, want %v", slatedb.CloseReasonClean)
	}
	if *status.CloseReason != slatedb.CloseReasonClean {
		t.Fatalf("Status() after Shutdown(): got close reason %v, want %v", *status.CloseReason, slatedb.CloseReasonClean)
	}

	if _, err := handle.db.Put([]byte("after-shutdown"), []byte("value")); !errors.Is(err, slatedb.ErrErrorClosed) {
		t.Fatalf("Put() after Shutdown(): got %v, want closed error", err)
	}
}

func TestDbShutdownWithOptions(t *testing.T) {
	wal := slatedb.FlushTypeWal
	tests := []struct {
		name      string
		flushType *slatedb.FlushType
	}{
		{name: "wal", flushType: &wal},
		{name: "none", flushType: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newMemoryStore(t)
			handle := openTestDB(t, store, nil)

			if _, err := handle.db.Put([]byte("shutdown-options"), []byte("value")); err != nil {
				t.Fatalf("Put(): %v", err)
			}

			if err := handle.db.ShutdownWithOptions(slatedb.CloseOptions{FlushType: tt.flushType}); err != nil {
				t.Fatalf("ShutdownWithOptions(): %v", err)
			}
			handle.open = false

			status := handle.db.Status()
			if status.CloseReason == nil || *status.CloseReason != slatedb.CloseReasonClean {
				t.Fatalf("Status() after ShutdownWithOptions(): got close reason %v, want %v", status.CloseReason, slatedb.CloseReasonClean)
			}
		})
	}
}

type fixedThreeByteSegmentExtractor struct{}

func (fixedThreeByteSegmentExtractor) Name() string { return "fixed_three_byte" }

func (fixedThreeByteSegmentExtractor) PrefixLen(target slatedb.PrefixTarget) *uint64 {
	var key []byte
	switch t := target.(type) {
	case slatedb.PrefixTargetPoint:
		key = t.Key
	case slatedb.PrefixTargetPrefix:
		key = t.Prefix
	}
	if len(key) < 3 {
		return nil
	}
	n := uint64(3)
	return &n
}

func assertSegments(t *testing.T, segments []slatedb.SegmentPrefix, want ...string) {
	t.Helper()

	if len(segments) != len(want) {
		t.Fatalf("Status().Segments: got %d segments %v, want %d %v", len(segments), segments, len(want), want)
	}
	for i, prefix := range want {
		if !bytes.Equal(segments[i].Prefix, []byte(prefix)) {
			t.Fatalf("Status().Segments[%d]: got %q, want %q", i, segments[i].Prefix, prefix)
		}
	}
}

func TestDbStatusSegmentsWithoutExtractor(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, nil)

	if _, err := handle.db.Put([]byte("aaa-1"), []byte("value")); err != nil {
		t.Fatalf("Put(aaa-1): %v", err)
	}

	assertSegments(t, handle.db.Status().Segments)
}

func TestDbStatusSegmentsWithExtractor(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, func(t *testing.T, builder *slatedb.DbBuilder) {
		t.Helper()
		if err := builder.WithSegmentExtractor(fixedThreeByteSegmentExtractor{}); err != nil {
			t.Fatalf("WithSegmentExtractor(): %v", err)
		}
	})

	assertSegments(t, handle.db.Status().Segments)

	if _, err := handle.db.Put([]byte("bbb-1"), []byte("value")); err != nil {
		t.Fatalf("Put(bbb-1): %v", err)
	}
	if _, err := handle.db.Put([]byte("aaa-1"), []byte("value")); err != nil {
		t.Fatalf("Put(aaa-1): %v", err)
	}

	// Unflushed writes are reported from the memtable, sorted by prefix.
	assertSegments(t, handle.db.Status().Segments, "aaa", "bbb")

	// Another write in an existing segment must not produce a duplicate.
	if _, err := handle.db.Put([]byte("aaa-2"), []byte("value")); err != nil {
		t.Fatalf("Put(aaa-2): %v", err)
	}
	assertSegments(t, handle.db.Status().Segments, "aaa", "bbb")

	// Segments survive the flush from memtable to manifest.
	if err := handle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}
	assertSegments(t, handle.db.Status().Segments, "aaa", "bbb")

	// A key the extractor cannot route to a segment is rejected.
	if _, err := handle.db.Put([]byte("xy"), []byte("value")); err == nil {
		t.Fatalf("Put(xy): got nil error, want unroutable-key error")
	}
}

func TestDbCrudAndMetadata(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, nil)

	readOptions := slatedb.ReadOptions{
		DurabilityFilter:     slatedb.DurabilityLevelMemory,
		Dirty:                false,
		CacheBlocks:          true,
		MaxConcurrentSources: 1,
	}

	putOptions := slatedb.PutOptions{Ttl: slatedb.TtlDefault{}}
	writeOptions := slatedb.WriteOptions{Seqnum: 0}

	firstWrite, err := handle.db.Put([]byte("alpha"), []byte("one"))
	if err != nil {
		t.Fatalf("Put(alpha): %v", err)
	}
	firstWrite = trackWriteHandle(t, firstWrite)
	if firstWrite.Seqnum() == 0 {
		t.Fatalf("Put(alpha): Seqnum = 0")
	}
	if firstWrite.CreateTs() == 0 {
		t.Fatalf("Put(alpha): CreateTs = 0")
	}

	value, err := handle.db.Get([]byte("alpha"))
	if err != nil {
		t.Fatalf("Get(alpha): %v", err)
	}
	if value == nil || !bytes.Equal(*value, []byte("one")) {
		t.Fatalf("Get(alpha): got %v, want %q", value, "one")
	}

	value, err = handle.db.GetWithOptions([]byte("alpha"), readOptions)
	if err != nil {
		t.Fatalf("GetWithOptions(alpha): %v", err)
	}
	if value == nil || !bytes.Equal(*value, []byte("one")) {
		t.Fatalf("GetWithOptions(alpha): got %v, want %q", value, "one")
	}

	metadata, err := handle.db.GetKeyValue([]byte("alpha"))
	if err != nil {
		t.Fatalf("GetKeyValue(alpha): %v", err)
	}
	if metadata == nil {
		t.Fatal("GetKeyValue(alpha): got nil metadata")
	}
	if !bytes.Equal(metadata.Key, []byte("alpha")) {
		t.Fatalf("GetKeyValue(alpha): key = %q, want %q", metadata.Key, "alpha")
	}
	if !bytes.Equal(metadata.Value, []byte("one")) {
		t.Fatalf("GetKeyValue(alpha): value = %q, want %q", metadata.Value, "one")
	}
	if metadata.Seq != firstWrite.Seqnum() {
		t.Fatalf("GetKeyValue(alpha): seq = %d, want %d", metadata.Seq, firstWrite.Seqnum())
	}
	if metadata.CreateTs != firstWrite.CreateTs() {
		t.Fatalf("GetKeyValue(alpha): create ts = %d, want %d", metadata.CreateTs, firstWrite.CreateTs())
	}

	metadata, err = handle.db.GetKeyValueWithOptions([]byte("alpha"), readOptions)
	if err != nil {
		t.Fatalf("GetKeyValueWithOptions(alpha): %v", err)
	}
	if metadata == nil || !bytes.Equal(metadata.Value, []byte("one")) {
		t.Fatalf("GetKeyValueWithOptions(alpha): got %v, want value %q", metadata, "one")
	}

	secondWrite, err := handle.db.PutWithOptions([]byte("beta"), []byte("two"), putOptions, writeOptions)
	if err != nil {
		t.Fatalf("PutWithOptions(beta): %v", err)
	}
	secondWrite = trackWriteHandle(t, secondWrite)
	awaitDurable(t, secondWrite)
	if secondWrite.Seqnum() <= firstWrite.Seqnum() {
		t.Fatalf("PutWithOptions(beta): seq = %d, want > %d", secondWrite.Seqnum(), firstWrite.Seqnum())
	}
	if secondWrite.CreateTs() == 0 {
		t.Fatalf("PutWithOptions(beta): CreateTs = 0")
	}

	value, err = handle.db.Get([]byte("beta"))
	if err != nil {
		t.Fatalf("Get(beta): %v", err)
	}
	if value == nil || !bytes.Equal(*value, []byte("two")) {
		t.Fatalf("Get(beta): got %v, want %q", value, "two")
	}

	if _, err := handle.db.Put([]byte("empty"), []byte{}); err != nil {
		t.Fatalf("Put(empty): %v", err)
	}
	value, err = handle.db.Get([]byte("empty"))
	if err != nil {
		t.Fatalf("Get(empty): %v", err)
	}
	if value == nil || len(*value) != 0 {
		t.Fatalf("Get(empty): got %v, want empty slice", value)
	}

	value, err = handle.db.Get([]byte("missing"))
	if err != nil {
		t.Fatalf("Get(missing): %v", err)
	}
	if value != nil {
		t.Fatalf("Get(missing): got %q, want nil", *value)
	}

	deleteWrite, err := handle.db.Delete([]byte("alpha"))
	if err != nil {
		t.Fatalf("Delete(alpha): %v", err)
	}
	deleteWrite = trackWriteHandle(t, deleteWrite)
	if deleteWrite.Seqnum() <= secondWrite.Seqnum() {
		t.Fatalf("Delete(alpha): seq = %d, want > %d", deleteWrite.Seqnum(), secondWrite.Seqnum())
	}

	value, err = handle.db.Get([]byte("alpha"))
	if err != nil {
		t.Fatalf("Get(alpha) after delete: %v", err)
	}
	if value != nil {
		t.Fatalf("Get(alpha) after delete: got %q, want nil", *value)
	}

	deleteWrite, err = handle.db.DeleteWithOptions([]byte("beta"), writeOptions)
	if err != nil {
		t.Fatalf("DeleteWithOptions(beta): %v", err)
	}
	deleteWrite = trackWriteHandle(t, deleteWrite)
	if deleteWrite.Seqnum() <= secondWrite.Seqnum() {
		t.Fatalf("DeleteWithOptions(beta): seq = %d, want > %d", deleteWrite.Seqnum(), secondWrite.Seqnum())
	}

	value, err = handle.db.Get([]byte("beta"))
	if err != nil {
		t.Fatalf("Get(beta) after delete: %v", err)
	}
	if value != nil {
		t.Fatalf("Get(beta) after delete: got %q, want nil", *value)
	}
}

func TestDbScanVariants(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, nil)

	seed := []struct {
		key   string
		value string
	}{
		{key: "item:01", value: "first"},
		{key: "item:02", value: "second"},
		{key: "item:03", value: "third"},
		{key: "other:01", value: "other"},
	}

	for _, entry := range seed {
		if _, err := handle.db.Put([]byte(entry.key), []byte(entry.value)); err != nil {
			t.Fatalf("Put(%q): %v", entry.key, err)
		}
	}

	iter, err := handle.db.Scan(slatedb.KeyRange{})
	if err != nil {
		t.Fatalf("Scan(full): %v", err)
	}
	t.Cleanup(iter.Destroy)
	requireRows(t, drainIterator(t, iter), []string{"item:01", "item:02", "item:03", "other:01"}, []string{"first", "second", "third", "other"})

	rangeStart := bytesPtr([]byte("item:02"))
	rangeEnd := bytesPtr([]byte("item:03"))
	iter, err = handle.db.Scan(slatedb.KeyRange{
		Start:          rangeStart,
		StartInclusive: true,
		End:            rangeEnd,
		EndInclusive:   true,
	})
	if err != nil {
		t.Fatalf("Scan(bounded): %v", err)
	}
	t.Cleanup(iter.Destroy)
	requireRows(t, drainIterator(t, iter), []string{"item:02", "item:03"}, []string{"second", "third"})

	iter, err = handle.db.ScanWithOptions(
		slatedb.KeyRange{
			Start:          bytesPtr([]byte("item:01")),
			StartInclusive: true,
			End:            bytesPtr([]byte("item:99")),
			EndInclusive:   false,
		},
		slatedb.ScanOptions{
			DurabilityFilter: slatedb.DurabilityLevelMemory,
			Dirty:            false,
			ReadAheadBytes:   64,
			CacheBlocks:      true,
			MaxFetchTasks:    2,
		},
	)
	if err != nil {
		t.Fatalf("ScanWithOptions(): %v", err)
	}
	t.Cleanup(iter.Destroy)
	requireRows(t, drainIterator(t, iter), []string{"item:01", "item:02", "item:03"}, []string{"first", "second", "third"})

	iter, err = handle.db.ScanPrefix([]byte("item:"), slatedb.KeyRange{})
	if err != nil {
		t.Fatalf("ScanPrefix(): %v", err)
	}
	t.Cleanup(iter.Destroy)
	requireRows(t, drainIterator(t, iter), []string{"item:01", "item:02", "item:03"}, []string{"first", "second", "third"})

	iter, err = handle.db.ScanPrefix([]byte("item:"), slatedb.KeyRange{
		Start:          bytesPtr([]byte("02")),
		StartInclusive: false,
		End:            bytesPtr([]byte("03")),
		EndInclusive:   true,
	})
	if err != nil {
		t.Fatalf("ScanPrefix(bounded): %v", err)
	}
	t.Cleanup(iter.Destroy)
	requireRows(t, drainIterator(t, iter), []string{"item:03"}, []string{"third"})

	iter, err = handle.db.ScanPrefixWithOptions(
		[]byte("item:"),
		slatedb.KeyRange{},
		slatedb.ScanOptions{
			DurabilityFilter: slatedb.DurabilityLevelMemory,
			Dirty:            false,
			ReadAheadBytes:   32,
			CacheBlocks:      false,
			MaxFetchTasks:    1,
		},
	)
	if err != nil {
		t.Fatalf("ScanPrefixWithOptions(): %v", err)
	}
	t.Cleanup(iter.Destroy)
	requireRows(t, drainIterator(t, iter), []string{"item:01", "item:02", "item:03"}, []string{"first", "second", "third"})
}

func TestDbBatchWriteAndConsumption(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, nil)

	if _, err := handle.db.Put([]byte("remove-me"), []byte("old")); err != nil {
		t.Fatalf("Put(remove-me): %v", err)
	}

	batch := slatedb.NewWriteBatch()
	t.Cleanup(batch.Destroy)

	if err := batch.Put([]byte("batch-put"), []byte("value")); err != nil {
		t.Fatalf("WriteBatch.Put(): %v", err)
	}
	if err := batch.Delete([]byte("remove-me")); err != nil {
		t.Fatalf("WriteBatch.Delete(): %v", err)
	}

	batchWrite, err := handle.db.Write(batch)
	if err != nil {
		t.Fatalf("Write(): %v", err)
	}
	batchWrite = trackWriteHandle(t, batchWrite)
	if batchWrite.Seqnum() == 0 {
		t.Fatalf("Write(): Seqnum = 0")
	}

	value, err := handle.db.Get([]byte("batch-put"))
	if err != nil {
		t.Fatalf("Get(batch-put): %v", err)
	}
	if value == nil || !bytes.Equal(*value, []byte("value")) {
		t.Fatalf("Get(batch-put): got %v, want %q", value, "value")
	}

	value, err = handle.db.Get([]byte("remove-me"))
	if err != nil {
		t.Fatalf("Get(remove-me): %v", err)
	}
	if value != nil {
		t.Fatalf("Get(remove-me): got %q, want nil", *value)
	}

	if _, err := handle.db.Write(batch); !errors.Is(err, slatedb.ErrErrorInvalid) {
		t.Fatalf("Write(consumed batch): got %v, want invalid error", err)
	}

	secondBatch := slatedb.NewWriteBatch()
	t.Cleanup(secondBatch.Destroy)

	if err := secondBatch.PutWithOptions([]byte("batch-put-2"), []byte("value-2"), slatedb.PutOptions{Ttl: slatedb.TtlDefault{}}); err != nil {
		t.Fatalf("WriteBatch.PutWithOptions(): %v", err)
	}

	secondBatchWrite, err := handle.db.WriteWithOptions(secondBatch, slatedb.WriteOptions{Seqnum: 0})
	if err != nil {
		t.Fatalf("WriteWithOptions(): %v", err)
	}
	secondBatchWrite = trackWriteHandle(t, secondBatchWrite)
	awaitDurable(t, secondBatchWrite)

	value, err = handle.db.Get([]byte("batch-put-2"))
	if err != nil {
		t.Fatalf("Get(batch-put-2): %v", err)
	}
	if value == nil || !bytes.Equal(*value, []byte("value-2")) {
		t.Fatalf("Get(batch-put-2): got %v, want %q", value, "value-2")
	}
}

func TestDbBatchExtend(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, func(t *testing.T, builder *slatedb.DbBuilder) {
		t.Helper()
		if err := builder.WithMergeOperator(concatMergeOperator{}); err != nil {
			t.Fatalf("WithMergeOperator(): %v", err)
		}
	})

	if _, err := handle.db.Put([]byte("gone"), []byte("value")); err != nil {
		t.Fatalf("Put(gone): %v", err)
	}

	batch := slatedb.NewWriteBatch()
	t.Cleanup(batch.Destroy)

	if err := batch.Extend([]slatedb.WriteOp{
		slatedb.WriteOpPut{Key: []byte("ext-1"), Val: []byte("value-1")},
		slatedb.WriteOpPut{
			Key:     []byte("ext-2"),
			Val:     []byte("value-2"),
			Options: &slatedb.PutOptions{Ttl: slatedb.TtlNoExpiry{}},
		},
		slatedb.WriteOpDelete{Key: []byte("gone")},
		slatedb.WriteOpPut{Key: []byte("ext-1"), Val: []byte("value-1b")},
		slatedb.WriteOpPut{Key: []byte("ext-merge"), Val: []byte("base")},
		slatedb.WriteOpMerge{Key: []byte("ext-merge"), Operand: []byte(":one")},
		slatedb.WriteOpMerge{
			Key:     []byte("ext-merge"),
			Operand: []byte(":two"),
			Options: &slatedb.MergeOptions{Ttl: slatedb.TtlNoExpiry{}},
		},
	}); err != nil {
		t.Fatalf("WriteBatch.Extend(): %v", err)
	}
	if err := batch.Extend([]slatedb.WriteOp{
		slatedb.WriteOpPut{Key: []byte("rejected"), Val: []byte("value")},
		slatedb.WriteOpDelete{Key: []byte{}},
	}); !errors.Is(err, slatedb.ErrErrorInvalid) {
		t.Fatalf("WriteBatch.Extend(empty key): got %v, want invalid error", err)
	}
	if err := batch.Extend(nil); err != nil {
		t.Fatalf("WriteBatch.Extend(nil): %v", err)
	}

	batchWrite, err := handle.db.Write(batch)
	if err != nil {
		t.Fatalf("Write(): %v", err)
	}
	trackWriteHandle(t, batchWrite)

	for key, want := range map[string]string{
		"ext-1":     "value-1b",
		"ext-2":     "value-2",
		"ext-merge": "base:one:two",
	} {
		value, err := handle.db.Get([]byte(key))
		if err != nil {
			t.Fatalf("Get(%s): %v", key, err)
		}
		if value == nil || !bytes.Equal(*value, []byte(want)) {
			t.Fatalf("Get(%s): got %v, want %q", key, value, want)
		}
	}
	for _, key := range []string{"gone", "rejected"} {
		value, err := handle.db.Get([]byte(key))
		if err != nil {
			t.Fatalf("Get(%s): %v", key, err)
		}
		if value != nil {
			t.Fatalf("Get(%s): got %q, want nil", key, *value)
		}
	}

	if err := batch.Extend([]slatedb.WriteOp{slatedb.WriteOpDelete{Key: []byte("late")}}); !errors.Is(err, slatedb.ErrErrorInvalid) {
		t.Fatalf("WriteBatch.Extend(consumed batch): got %v, want invalid error", err)
	}
}

func TestDbFlush(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, nil)

	if _, err := handle.db.Put([]byte("flush-key"), []byte("value")); err != nil {
		t.Fatalf("Put(flush-key): %v", err)
	}

	if err := handle.db.Flush(); err != nil {
		t.Fatalf("Flush(): %v", err)
	}

	if err := handle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeWal}); err != nil {
		t.Fatalf("FlushWithOptions(Wal): %v", err)
	}

	if err := handle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

}

func TestDbMerge(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, func(t *testing.T, builder *slatedb.DbBuilder) {
		t.Helper()
		if err := builder.WithMergeOperator(concatMergeOperator{}); err != nil {
			t.Fatalf("WithMergeOperator(): %v", err)
		}
	})

	if _, err := handle.db.Put([]byte("merge"), []byte("base")); err != nil {
		t.Fatalf("Put(merge): %v", err)
	}

	if _, err := handle.db.Merge([]byte("merge"), []byte(":one")); err != nil {
		t.Fatalf("Merge(): %v", err)
	}

	value, err := handle.db.Get([]byte("merge"))
	if err != nil {
		t.Fatalf("Get(merge) after Merge(): %v", err)
	}
	if value == nil || !bytes.Equal(*value, []byte("base:one")) {
		t.Fatalf("Get(merge) after Merge(): got %v, want %q", value, "base:one")
	}

	mergeWrite, err := handle.db.MergeWithOptions(
		[]byte("merge"),
		[]byte(":two"),
		slatedb.MergeOptions{Ttl: slatedb.TtlDefault{}},
		slatedb.WriteOptions{Seqnum: 0},
	)
	if err != nil {
		t.Fatalf("MergeWithOptions(): %v", err)
	}
	mergeWrite = trackWriteHandle(t, mergeWrite)
	awaitDurable(t, mergeWrite)

	value, err = handle.db.Get([]byte("merge"))
	if err != nil {
		t.Fatalf("Get(merge) after MergeWithOptions(): %v", err)
	}
	if value == nil || !bytes.Equal(*value, []byte("base:one:two")) {
		t.Fatalf("Get(merge) after MergeWithOptions(): got %v, want %q", value, "base:one:two")
	}
}

func TestDbSnapshot(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, nil)

	if _, err := handle.db.Put([]byte("snapshot"), []byte("old")); err != nil {
		t.Fatalf("Put(snapshot old): %v", err)
	}

	snapshot, err := handle.db.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot(): %v", err)
	}
	t.Cleanup(snapshot.Destroy)

	if _, err := handle.db.Put([]byte("snapshot"), []byte("new")); err != nil {
		t.Fatalf("Put(snapshot new): %v", err)
	}

	snapshotValue, err := snapshot.Get([]byte("snapshot"))
	if err != nil {
		t.Fatalf("Snapshot.Get(): %v", err)
	}
	if snapshotValue == nil || !bytes.Equal(*snapshotValue, []byte("old")) {
		t.Fatalf("Snapshot.Get(): got %v, want %q", snapshotValue, "old")
	}

	liveValue, err := handle.db.Get([]byte("snapshot"))
	if err != nil {
		t.Fatalf("Db.Get(snapshot): %v", err)
	}
	if liveValue == nil || !bytes.Equal(*liveValue, []byte("new")) {
		t.Fatalf("Db.Get(snapshot): got %v, want %q", liveValue, "new")
	}
}

func TestDbTransactions(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, nil)

	tx, err := handle.db.Begin(slatedb.IsolationLevelSnapshot)
	if err != nil {
		t.Fatalf("Begin(): %v", err)
	}
	t.Cleanup(tx.Destroy)

	if tx.Id() == "" {
		t.Fatal("Begin(): transaction id is empty")
	}

	if err := tx.Put([]byte("txn-key"), []byte("pending")); err != nil {
		t.Fatalf("tx.Put(): %v", err)
	}

	txValue, err := tx.Get([]byte("txn-key"))
	if err != nil {
		t.Fatalf("tx.Get(): %v", err)
	}
	if txValue == nil || !bytes.Equal(*txValue, []byte("pending")) {
		t.Fatalf("tx.Get(): got %v, want %q", txValue, "pending")
	}

	liveValue, err := handle.db.Get([]byte("txn-key"))
	if err != nil {
		t.Fatalf("db.Get(txn-key) before commit: %v", err)
	}
	if liveValue != nil {
		t.Fatalf("db.Get(txn-key) before commit: got %q, want nil", *liveValue)
	}

	optionalCommitHandle, err := tx.Commit()
	if err != nil {
		t.Fatalf("tx.Commit(): %v", err)
	}
	if optionalCommitHandle == nil {
		t.Fatal("tx.Commit(): got nil write handle")
	}
	commitHandle := trackWriteHandle(t, *optionalCommitHandle)
	if commitHandle.Seqnum() == 0 {
		t.Fatalf("tx.Commit(): got %v, want non-nil write handle", commitHandle)
	}

	liveValue, err = handle.db.Get([]byte("txn-key"))
	if err != nil {
		t.Fatalf("db.Get(txn-key) after commit: %v", err)
	}
	if liveValue == nil || !bytes.Equal(*liveValue, []byte("pending")) {
		t.Fatalf("db.Get(txn-key) after commit: got %v, want %q", liveValue, "pending")
	}

	rollbackTx, err := handle.db.Begin(slatedb.IsolationLevelSnapshot)
	if err != nil {
		t.Fatalf("Begin() for rollback: %v", err)
	}
	t.Cleanup(rollbackTx.Destroy)

	if err := rollbackTx.Put([]byte("rolled-back"), []byte("value")); err != nil {
		t.Fatalf("rollbackTx.Put(): %v", err)
	}
	if err := rollbackTx.Rollback(); err != nil {
		t.Fatalf("rollbackTx.Rollback(): %v", err)
	}

	liveValue, err = handle.db.Get([]byte("rolled-back"))
	if err != nil {
		t.Fatalf("db.Get(rolled-back): %v", err)
	}
	if liveValue != nil {
		t.Fatalf("db.Get(rolled-back): got %q, want nil", *liveValue)
	}
}

func TestDbInvalidInputsAndErrorMapping(t *testing.T) {
	t.Run("invalid inputs", func(t *testing.T) {
		store := newMemoryStore(t)
		handle := openTestDB(t, store, nil)

		if _, err := handle.db.Put([]byte{}, []byte("value")); !errors.Is(err, slatedb.ErrErrorInvalid) {
			t.Fatalf("Put(empty key): got %v, want invalid error", err)
		}

		if _, err := handle.db.Delete([]byte{}); !errors.Is(err, slatedb.ErrErrorInvalid) {
			t.Fatalf("Delete(empty key): got %v, want invalid error", err)
		}

		if _, err := handle.db.Scan(slatedb.KeyRange{
			Start:          bytesPtr([]byte("z")),
			StartInclusive: true,
			End:            bytesPtr([]byte("a")),
			EndInclusive:   true,
		}); !errors.Is(err, slatedb.ErrErrorInvalid) {
			t.Fatalf("Scan(start > end): got %v, want invalid error", err)
		}

		// Scan with empty start bound should succeed and be treated as unbounded start.
		if _, err := handle.db.Put([]byte("seed"), []byte("value")); err != nil {
			t.Fatalf("Put(seed): %v", err)
		}
		iter, err := handle.db.Scan(slatedb.KeyRange{
			Start:          bytesPtr([]byte{}),
			StartInclusive: true,
		})
		if err != nil {
			t.Fatalf("Scan(empty start): %v", err)
		}
		t.Cleanup(iter.Destroy)
		requireRows(t, drainIterator(t, iter), []string{"seed"}, []string{"value"})

		batch := slatedb.NewWriteBatch()
		t.Cleanup(batch.Destroy)
		if err := batch.Put([]byte("batch"), []byte("value")); err != nil {
			t.Fatalf("WriteBatch.Put(): %v", err)
		}
		if _, err := handle.db.Write(batch); err != nil {
			t.Fatalf("Write(): %v", err)
		}
		if _, err := handle.db.Write(batch); !errors.Is(err, slatedb.ErrErrorInvalid) {
			t.Fatalf("Write(consumed batch): got %v, want invalid error", err)
		}
	})

	t.Run("writer fencing", func(t *testing.T) {
		store := newMemoryStore(t)
		primary := openTestDB(t, store, nil)

		if _, err := primary.db.Put([]byte("primary"), []byte("value")); err != nil {
			t.Fatalf("primary Put(): %v", err)
		}

		secondary := openTestDB(t, store, nil)
		if _, err := secondary.db.Put([]byte("secondary"), []byte("value")); err != nil {
			t.Fatalf("secondary Put(): %v", err)
		}

		write, err := primary.db.Put([]byte("stale"), []byte("value"))
		if err == nil {
			write = trackWriteHandle(t, write)
			err = write.AwaitDurable()
		}
		if !errors.Is(err, slatedb.ErrErrorClosed) {
			t.Fatalf("primary write durability after fencing: got %v, want closed error", err)
		}
		primary.open = false

		var closedErr *slatedb.ErrorClosed
		if !errors.As(err, &closedErr) {
			t.Fatalf("primary write durability after fencing: expected *ErrorClosed, got %T", err)
		}
		if closedErr.Reason != slatedb.CloseReasonFenced {
			t.Fatalf("primary write durability after fencing: got close reason %v, want %v", closedErr.Reason, slatedb.CloseReasonFenced)
		}
	})
}

func TestDbReaderLifecycleAndMissingDb(t *testing.T) {
	t.Run("lifecycle", func(t *testing.T) {
		store := newMemoryStore(t)
		dbHandle := openTestDB(t, store, nil)

		if _, err := dbHandle.db.Put([]byte("reader"), []byte("value")); err != nil {
			t.Fatalf("Put(reader): %v", err)
		}
		if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
			t.Fatalf("FlushWithOptions(MemTable): %v", err)
		}

		readerHandle := openTestReader(t, store, nil)

		value, err := readerHandle.reader.Get([]byte("reader"))
		if err != nil {
			t.Fatalf("DbReader.Get(): %v", err)
		}
		if value == nil || !bytes.Equal(*value, []byte("value")) {
			t.Fatalf("DbReader.Get(): got %v, want %q", value, "value")
		}

		if err := readerHandle.reader.Shutdown(); err != nil {
			t.Fatalf("DbReader.Shutdown(): %v", err)
		}
		readerHandle.open = false

		if _, err := readerHandle.reader.Get([]byte("reader")); !errors.Is(err, slatedb.ErrErrorClosed) {
			t.Fatalf("DbReader.Get() after Shutdown(): got %v, want closed error", err)
		}
	})

	t.Run("missing db", func(t *testing.T) {
		store := newMemoryStore(t)
		builder := slatedb.NewDbReaderBuilder(testDBPath, store)
		defer builder.Destroy()

		_, err := builder.Build()
		if !errors.Is(err, slatedb.ErrErrorData) {
			t.Fatalf("DbReaderBuilder.Build() without db: got %v, want data error", err)
		}
	})
}

func TestDbReaderPointReads(t *testing.T) {
	store := newMemoryStore(t)
	dbHandle := openTestDB(t, store, nil)

	if _, err := dbHandle.db.Put([]byte("alpha"), []byte("one")); err != nil {
		t.Fatalf("Put(alpha): %v", err)
	}
	if _, err := dbHandle.db.Put([]byte("empty"), []byte{}); err != nil {
		t.Fatalf("Put(empty): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	readerHandle := openTestReader(t, store, nil)

	value, err := readerHandle.reader.Get([]byte("alpha"))
	if err != nil {
		t.Fatalf("DbReader.Get(alpha): %v", err)
	}
	if value == nil || !bytes.Equal(*value, []byte("one")) {
		t.Fatalf("DbReader.Get(alpha): got %v, want %q", value, "one")
	}

	value, err = readerHandle.reader.GetWithOptions([]byte("alpha"), slatedb.ReadOptions{
		DurabilityFilter:     slatedb.DurabilityLevelMemory,
		Dirty:                false,
		CacheBlocks:          true,
		MaxConcurrentSources: 1,
	})
	if err != nil {
		t.Fatalf("DbReader.GetWithOptions(alpha): %v", err)
	}
	if value == nil || !bytes.Equal(*value, []byte("one")) {
		t.Fatalf("DbReader.GetWithOptions(alpha): got %v, want %q", value, "one")
	}

	value, err = readerHandle.reader.Get([]byte("empty"))
	if err != nil {
		t.Fatalf("DbReader.Get(empty): %v", err)
	}
	if value == nil || len(*value) != 0 {
		t.Fatalf("DbReader.Get(empty): got %v, want empty slice", value)
	}

	value, err = readerHandle.reader.Get([]byte("missing"))
	if err != nil {
		t.Fatalf("DbReader.Get(missing): %v", err)
	}
	if value != nil {
		t.Fatalf("DbReader.Get(missing): got %q, want nil", *value)
	}
}

func TestDbReaderDbCacheConfiguration(t *testing.T) {
	store := newMemoryStore(t)
	dbHandle := openTestDB(t, store, nil)

	if _, err := dbHandle.db.Put([]byte("cached"), []byte("value")); err != nil {
		t.Fatalf("Put(cached): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	sharedCache, err := slatedb.DbCacheNewMokaCache(slatedb.MokaCacheOptions{MaxCapacity: 1024 * 1024})
	if err != nil {
		t.Fatalf("NewMokaCache: %v", err)
	}
	defer sharedCache.Destroy()

	withSharedCache := func(t *testing.T, builder *slatedb.DbReaderBuilder) {
		t.Helper()
		if err := builder.WithDbCache(sharedCache, 0); err != nil {
			t.Fatalf("DbReaderBuilder.WithDbCache(): %v", err)
		}
	}
	firstReader := openTestReader(t, store, withSharedCache)
	secondReader := openTestReader(t, store, withSharedCache)
	for name, handle := range map[string]*testReader{"first": firstReader, "second": secondReader} {
		value, err := handle.reader.Get([]byte("cached"))
		if err != nil {
			t.Fatalf("%s DbReader.Get(cached): %v", name, err)
		}
		if value == nil || !bytes.Equal(*value, []byte("value")) {
			t.Fatalf("%s DbReader.Get(cached): got %v, want %q", name, value, "value")
		}
	}

	uncachedReader := openTestReader(t, store, func(t *testing.T, builder *slatedb.DbReaderBuilder) {
		t.Helper()
		if err := builder.WithDbCacheDisabled(); err != nil {
			t.Fatalf("DbReaderBuilder.WithDbCacheDisabled(): %v", err)
		}
	})
	value, err := uncachedReader.reader.Get([]byte("cached"))
	if err != nil {
		t.Fatalf("uncached DbReader.Get(cached): %v", err)
	}
	if value == nil || !bytes.Equal(*value, []byte("value")) {
		t.Fatalf("uncached DbReader.Get(cached): got %v, want %q", value, "value")
	}
}

func TestDbReaderScanVariants(t *testing.T) {
	store := newMemoryStore(t)
	dbHandle := openTestDB(t, store, nil)

	seed := []struct {
		key   string
		value string
	}{
		{key: "item:01", value: "first"},
		{key: "item:02", value: "second"},
		{key: "item:03", value: "third"},
		{key: "other:01", value: "other"},
	}

	for _, entry := range seed {
		if _, err := dbHandle.db.Put([]byte(entry.key), []byte(entry.value)); err != nil {
			t.Fatalf("Put(%q): %v", entry.key, err)
		}
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	readerHandle := openTestReader(t, store, nil)

	iter, err := readerHandle.reader.Scan(slatedb.KeyRange{})
	if err != nil {
		t.Fatalf("DbReader.Scan(full): %v", err)
	}
	t.Cleanup(iter.Destroy)
	requireRows(t, drainIterator(t, iter), []string{"item:01", "item:02", "item:03", "other:01"}, []string{"first", "second", "third", "other"})

	iter, err = readerHandle.reader.Scan(slatedb.KeyRange{
		Start:          bytesPtr([]byte("item:02")),
		StartInclusive: true,
		End:            bytesPtr([]byte("item:03")),
		EndInclusive:   true,
	})
	if err != nil {
		t.Fatalf("DbReader.Scan(bounded): %v", err)
	}
	t.Cleanup(iter.Destroy)
	requireRows(t, drainIterator(t, iter), []string{"item:02", "item:03"}, []string{"second", "third"})

	iter, err = readerHandle.reader.ScanWithOptions(
		slatedb.KeyRange{
			Start:          bytesPtr([]byte("item:01")),
			StartInclusive: true,
			End:            bytesPtr([]byte("item:99")),
			EndInclusive:   false,
		},
		slatedb.ScanOptions{
			DurabilityFilter: slatedb.DurabilityLevelMemory,
			Dirty:            false,
			ReadAheadBytes:   64,
			CacheBlocks:      true,
			MaxFetchTasks:    2,
		},
	)
	if err != nil {
		t.Fatalf("DbReader.ScanWithOptions(): %v", err)
	}
	t.Cleanup(iter.Destroy)
	requireRows(t, drainIterator(t, iter), []string{"item:01", "item:02", "item:03"}, []string{"first", "second", "third"})

	iter, err = readerHandle.reader.ScanPrefix([]byte("item:"), slatedb.KeyRange{})
	if err != nil {
		t.Fatalf("DbReader.ScanPrefix(): %v", err)
	}
	t.Cleanup(iter.Destroy)
	requireRows(t, drainIterator(t, iter), []string{"item:01", "item:02", "item:03"}, []string{"first", "second", "third"})

	iter, err = readerHandle.reader.ScanPrefix([]byte("item:"), slatedb.KeyRange{
		Start:          bytesPtr([]byte("02")),
		StartInclusive: false,
		End:            bytesPtr([]byte("03")),
		EndInclusive:   true,
	})
	if err != nil {
		t.Fatalf("DbReader.ScanPrefix(bounded): %v", err)
	}
	t.Cleanup(iter.Destroy)
	requireRows(t, drainIterator(t, iter), []string{"item:03"}, []string{"third"})

	iter, err = readerHandle.reader.ScanPrefixWithOptions(
		[]byte("item:"),
		slatedb.KeyRange{},
		slatedb.ScanOptions{
			DurabilityFilter: slatedb.DurabilityLevelMemory,
			Dirty:            false,
			ReadAheadBytes:   32,
			CacheBlocks:      false,
			MaxFetchTasks:    1,
		},
	)
	if err != nil {
		t.Fatalf("DbReader.ScanPrefixWithOptions(): %v", err)
	}
	t.Cleanup(iter.Destroy)
	requireRows(t, drainIterator(t, iter), []string{"item:01", "item:02", "item:03"}, []string{"first", "second", "third"})
}

func TestDbReaderRefreshBehavior(t *testing.T) {
	store := newMemoryStore(t)
	dbHandle := openTestDB(t, store, nil)

	if _, err := dbHandle.db.Put([]byte("seed"), []byte("value")); err != nil {
		t.Fatalf("Put(seed): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	readerHandle := openTestReader(t, store, func(t *testing.T, builder *slatedb.DbReaderBuilder) {
		t.Helper()
		if err := builder.WithOptions(slatedb.ReaderOptions{
			ManifestPollIntervalMs: 100,
			CheckpointLifetimeMs:   1000,
			MaxMemtableBytes:       64 * 1024 * 1024,
			SkipWalReplay:          false,
		}); err != nil {
			t.Fatalf("DbReaderBuilder.WithOptions(): %v", err)
		}
	})

	if _, err := dbHandle.db.Put([]byte("refresh"), []byte("updated")); err != nil {
		t.Fatalf("Put(refresh): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	waitUntil(t, 60*time.Second, 25*time.Millisecond, func() (bool, error) {
		value, err := readerHandle.reader.Get([]byte("refresh"))
		if err != nil {
			return false, err
		}
		return value != nil && bytes.Equal(*value, []byte("updated")), nil
	})
}

func TestDbReaderWalReplayBehavior(t *testing.T) {
	t.Run("default reader replays new wal data", func(t *testing.T) {
		store := newMemoryStore(t)
		dbHandle := openTestDB(t, store, nil)
		readerHandle := openTestReader(t, store, func(t *testing.T, builder *slatedb.DbReaderBuilder) {
			t.Helper()
			if err := builder.WithOptions(slatedb.ReaderOptions{
				ManifestPollIntervalMs: 100,
				CheckpointLifetimeMs:   1000,
				MaxMemtableBytes:       64 * 1024 * 1024,
				SkipWalReplay:          false,
			}); err != nil {
				t.Fatalf("DbReaderBuilder.WithOptions(): %v", err)
			}
		})

		if _, err := dbHandle.db.Put([]byte("wal-key"), []byte("wal-value")); err != nil {
			t.Fatalf("Put(wal-key): %v", err)
		}
		if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeWal}); err != nil {
			t.Fatalf("FlushWithOptions(Wal): %v", err)
		}

		waitUntil(t, 60*time.Second, 25*time.Millisecond, func() (bool, error) {
			value, err := readerHandle.reader.Get([]byte("wal-key"))
			if err != nil {
				return false, err
			}
			return value != nil && bytes.Equal(*value, []byte("wal-value")), nil
		})
	})

	t.Run("skip wal replay ignores wal-only data", func(t *testing.T) {
		store := newMemoryStore(t)
		dbHandle := openTestDB(t, store, nil)

		if _, err := dbHandle.db.Put([]byte("flushed-key"), []byte("flushed-value")); err != nil {
			t.Fatalf("Put(flushed-key): %v", err)
		}
		if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
			t.Fatalf("FlushWithOptions(MemTable) for flushed-key: %v", err)
		}

		if _, err := dbHandle.db.Put([]byte("wal-only-key"), []byte("wal-only-value")); err != nil {
			t.Fatalf("Put(wal-only-key): %v", err)
		}
		if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeWal}); err != nil {
			t.Fatalf("FlushWithOptions(Wal) for wal-only-key: %v", err)
		}

		readerHandle := openTestReader(t, store, func(t *testing.T, builder *slatedb.DbReaderBuilder) {
			t.Helper()
			if err := builder.WithOptions(slatedb.ReaderOptions{
				ManifestPollIntervalMs: 100,
				CheckpointLifetimeMs:   1000,
				MaxMemtableBytes:       64 * 1024 * 1024,
				SkipWalReplay:          true,
			}); err != nil {
				t.Fatalf("DbReaderBuilder.WithOptions(): %v", err)
			}
		})

		value, err := readerHandle.reader.Get([]byte("flushed-key"))
		if err != nil {
			t.Fatalf("DbReader.Get(flushed-key): %v", err)
		}
		if value == nil || !bytes.Equal(*value, []byte("flushed-value")) {
			t.Fatalf("DbReader.Get(flushed-key): got %v, want %q", value, "flushed-value")
		}

		value, err = readerHandle.reader.Get([]byte("wal-only-key"))
		if err != nil {
			t.Fatalf("DbReader.Get(wal-only-key): %v", err)
		}
		if value != nil {
			t.Fatalf("DbReader.Get(wal-only-key): got %q, want nil", *value)
		}

		if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
			t.Fatalf("FlushWithOptions(MemTable) for wal-only-key: %v", err)
		}

		readerHandle2 := openTestReader(t, store, func(t *testing.T, builder *slatedb.DbReaderBuilder) {
			t.Helper()
			if err := builder.WithOptions(slatedb.ReaderOptions{
				ManifestPollIntervalMs: 100,
				CheckpointLifetimeMs:   1000,
				MaxMemtableBytes:       64 * 1024 * 1024,
				SkipWalReplay:          true,
			}); err != nil {
				t.Fatalf("DbReaderBuilder.WithOptions(): %v", err)
			}
		})

		value, err = readerHandle2.reader.Get([]byte("wal-only-key"))
		if err != nil {
			t.Fatalf("DbReader.Get(wal-only-key) after memtable flush: %v", err)
		}
		if value == nil || !bytes.Equal(*value, []byte("wal-only-value")) {
			t.Fatalf("DbReader.Get(wal-only-key) after memtable flush: got %v, want %q", value, "wal-only-value")
		}
	})
}

func TestDbReaderMergeOperator(t *testing.T) {
	store := newMemoryStore(t)
	dbHandle := openTestDB(t, store, func(t *testing.T, builder *slatedb.DbBuilder) {
		t.Helper()
		if err := builder.WithMergeOperator(concatMergeOperator{}); err != nil {
			t.Fatalf("DbBuilder.WithMergeOperator(): %v", err)
		}
	})

	if _, err := dbHandle.db.Put([]byte("merge"), []byte("base")); err != nil {
		t.Fatalf("Put(merge): %v", err)
	}
	if _, err := dbHandle.db.Merge([]byte("merge"), []byte(":reader")); err != nil {
		t.Fatalf("Merge(merge): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	readerHandle := openTestReader(t, store, func(t *testing.T, builder *slatedb.DbReaderBuilder) {
		t.Helper()
		if err := builder.WithMergeOperator(concatMergeOperator{}); err != nil {
			t.Fatalf("DbReaderBuilder.WithMergeOperator(): %v", err)
		}
	})

	value, err := readerHandle.reader.Get([]byte("merge"))
	if err != nil {
		t.Fatalf("DbReader.Get(merge): %v", err)
	}
	if value == nil || !bytes.Equal(*value, []byte("base:reader")) {
		t.Fatalf("DbReader.Get(merge): got %v, want %q", value, "base:reader")
	}
}

func TestDbReaderBuilderValidationAndErrors(t *testing.T) {
	t.Run("invalid checkpoint id", func(t *testing.T) {
		store := newMemoryStore(t)
		dbHandle := openTestDB(t, store, nil)
		if _, err := dbHandle.db.Put([]byte("seed"), []byte("value")); err != nil {
			t.Fatalf("Put(seed): %v", err)
		}
		if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
			t.Fatalf("FlushWithOptions(MemTable): %v", err)
		}

		builder := slatedb.NewDbReaderBuilder(testDBPath, store)
		defer builder.Destroy()

		err := builder.WithReaderMode(slatedb.ReaderModeCheckpoint{Field0: "not-a-uuid"})
		if !errors.Is(err, slatedb.ErrErrorInvalid) {
			t.Fatalf("DbReaderBuilder.WithReaderMode(invalid checkpoint): got %v, want invalid error", err)
		}
	})

	t.Run("missing checkpoint id", func(t *testing.T) {
		store := newMemoryStore(t)
		dbHandle := openTestDB(t, store, nil)
		if _, err := dbHandle.db.Put([]byte("seed"), []byte("value")); err != nil {
			t.Fatalf("Put(seed): %v", err)
		}
		if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
			t.Fatalf("FlushWithOptions(MemTable): %v", err)
		}

		builder := slatedb.NewDbReaderBuilder(testDBPath, store)
		defer builder.Destroy()

		if err := builder.WithReaderMode(slatedb.ReaderModeCheckpoint{
			Field0: "ffffffff-ffff-ffff-ffff-ffffffffffff",
		}); err != nil {
			t.Fatalf("DbReaderBuilder.WithReaderMode(checkpoint): %v", err)
		}

		_, err := builder.Build()
		if !errors.Is(err, slatedb.ErrErrorData) {
			t.Fatalf("DbReaderBuilder.Build() with missing checkpoint: got %v, want data error", err)
		}
	})

	t.Run("builder consumed after build", func(t *testing.T) {
		store := newMemoryStore(t)
		dbHandle := openTestDB(t, store, nil)
		if _, err := dbHandle.db.Put([]byte("seed"), []byte("value")); err != nil {
			t.Fatalf("Put(seed): %v", err)
		}
		if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
			t.Fatalf("FlushWithOptions(MemTable): %v", err)
		}

		builder := slatedb.NewDbReaderBuilder(testDBPath, store)
		defer builder.Destroy()

		reader, err := builder.Build()
		if err != nil {
			t.Fatalf("DbReaderBuilder.Build(): %v", err)
		}
		defer reader.Destroy()
		if err := reader.Shutdown(); err != nil {
			t.Fatalf("DbReader.Shutdown(): %v", err)
		}

		_, err = builder.Build()
		if !errors.Is(err, slatedb.ErrErrorInvalid) {
			t.Fatalf("second DbReaderBuilder.Build(): got %v, want invalid error", err)
		}
	})

	t.Run("invalid key range", func(t *testing.T) {
		store := newMemoryStore(t)
		dbHandle := openTestDB(t, store, nil)
		if _, err := dbHandle.db.Put([]byte("seed"), []byte("value")); err != nil {
			t.Fatalf("Put(seed): %v", err)
		}
		if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
			t.Fatalf("FlushWithOptions(MemTable): %v", err)
		}

		readerHandle := openTestReader(t, store, nil)

		if _, err := readerHandle.reader.Scan(slatedb.KeyRange{
			Start:          bytesPtr([]byte("z")),
			StartInclusive: true,
			End:            bytesPtr([]byte("a")),
			EndInclusive:   true,
		}); !errors.Is(err, slatedb.ErrErrorInvalid) {
			t.Fatalf("DbReader.Scan(start > end): got %v, want invalid error", err)
		}

		// Scan with empty start bound should succeed and be treated as unbounded start.
		readerIter, err := readerHandle.reader.Scan(slatedb.KeyRange{
			Start:          bytesPtr([]byte{}),
			StartInclusive: true,
		})
		if err != nil {
			t.Fatalf("DbReader.Scan(empty start): %v", err)
		}
		t.Cleanup(readerIter.Destroy)
		requireRows(t, drainIterator(t, readerIter), []string{"seed"}, []string{"value"})
	})
}

func TestAdminBuilderValidationAndErrors(t *testing.T) {
	t.Run("builder consumed after build", func(t *testing.T) {
		store := newMemoryStore(t)
		walStore := newMemoryStore(t)

		builder := slatedb.NewAdminBuilder(testDBPath, store)
		defer builder.Destroy()

		if err := builder.WithSeed(42); err != nil {
			t.Fatalf("AdminBuilder.WithSeed(): %v", err)
		}
		if err := builder.WithWalObjectStore(walStore); err != nil {
			t.Fatalf("AdminBuilder.WithWalObjectStore(): %v", err)
		}

		admin, err := builder.Build()
		if err != nil {
			t.Fatalf("AdminBuilder.Build(): %v", err)
		}
		defer admin.Destroy()

		_, err = builder.Build()
		if !errors.Is(err, slatedb.ErrErrorInvalid) {
			t.Fatalf("second AdminBuilder.Build(): got %v, want invalid error", err)
		}

		var invalidErr *slatedb.ErrorInvalid
		if !errors.As(err, &invalidErr) {
			t.Fatalf("second AdminBuilder.Build(): expected *ErrorInvalid, got %T", err)
		}
		if invalidErr.Message != "builder has already been consumed" {
			t.Fatalf("second AdminBuilder.Build(): message = %q, want %q", invalidErr.Message, "builder has already been consumed")
		}
	})

	t.Run("invalid timestamp seconds", func(t *testing.T) {
		store := newMemoryStore(t)
		admin := openTestAdmin(t, store, nil)

		_, err := admin.GetSequenceForTimestamp(1<<62, false)
		if !errors.Is(err, slatedb.ErrErrorInvalid) {
			t.Fatalf("GetSequenceForTimestamp(invalid): got %v, want invalid error", err)
		}

		var invalidErr *slatedb.ErrorInvalid
		if !errors.As(err, &invalidErr) {
			t.Fatalf("GetSequenceForTimestamp(invalid): expected *ErrorInvalid, got %T", err)
		}
		if !strings.Contains(invalidErr.Message, "invalid timestamp seconds") {
			t.Fatalf("GetSequenceForTimestamp(invalid): message = %q, want substring %q", invalidErr.Message, "invalid timestamp seconds")
		}
	})

	t.Run("invalid compaction id", func(t *testing.T) {
		store := newMemoryStore(t)
		admin := openTestAdmin(t, store, nil)

		_, err := admin.ReadCompaction("not-a-ulid", nil)
		if !errors.Is(err, slatedb.ErrErrorInvalid) {
			t.Fatalf("ReadCompaction(invalid): got %v, want invalid error", err)
		}

		var invalidErr *slatedb.ErrorInvalid
		if !errors.As(err, &invalidErr) {
			t.Fatalf("ReadCompaction(invalid): expected *ErrorInvalid, got %T", err)
		}
		if !strings.Contains(invalidErr.Message, "invalid compaction_id ULID") {
			t.Fatalf("ReadCompaction(invalid): message = %q, want substring %q", invalidErr.Message, "invalid compaction_id ULID")
		}
	})

	t.Run("reversed range returns empty", func(t *testing.T) {
		store := newMemoryStore(t)
		admin := openTestAdmin(t, store, nil)

		manifests, err := admin.ListManifests(uint64Ptr(2), uint64Ptr(1))
		if err != nil {
			t.Fatalf("ListManifests(reversed range): %v", err)
		}
		if len(manifests) != 0 {
			t.Fatalf("ListManifests(reversed range): got %d manifests, want 0", len(manifests))
		}
	})
}

func TestAdminQueries(t *testing.T) {
	store := newMemoryStore(t)
	walStore := newMemoryStore(t)

	dbHandle := openTestDB(t, store, func(t *testing.T, builder *slatedb.DbBuilder) {
		t.Helper()
		if err := builder.WithSeed(7); err != nil {
			t.Fatalf("DbBuilder.WithSeed(): %v", err)
		}
		if err := builder.WithWalObjectStore(walStore); err != nil {
			t.Fatalf("DbBuilder.WithWalObjectStore(): %v", err)
		}
	})

	if _, err := dbHandle.db.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Put(k1): %v", err)
	}
	if _, err := dbHandle.db.Put([]byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("Put(k2): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable #1): %v", err)
	}
	if _, err := dbHandle.db.Put([]byte("k3"), []byte("v3")); err != nil {
		t.Fatalf("Put(k3): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable #2): %v", err)
	}

	admin := openTestAdmin(t, store, func(t *testing.T, builder *slatedb.AdminBuilder) {
		t.Helper()
		if err := builder.WithSeed(7); err != nil {
			t.Fatalf("AdminBuilder.WithSeed(): %v", err)
		}
		if err := builder.WithWalObjectStore(walStore); err != nil {
			t.Fatalf("AdminBuilder.WithWalObjectStore(): %v", err)
		}
	})

	var manifests []slatedb.VersionedManifest
	waitUntil(t, 10*time.Second, 10*time.Millisecond, func() (bool, error) {
		got, err := admin.ListManifests(nil, nil)
		if err != nil {
			return false, err
		}
		manifests = got
		return len(manifests) >= 3, nil
	})

	for i := 1; i < len(manifests); i++ {
		if manifests[i-1].Id >= manifests[i].Id {
			t.Fatalf("ListManifests(): ids not strictly ascending at %d: %d then %d", i, manifests[i-1].Id, manifests[i].Id)
		}
	}

	latestManifest, err := admin.ReadManifest(nil)
	if err != nil {
		t.Fatalf("ReadManifest(nil): %v", err)
	}
	if latestManifest == nil {
		t.Fatal("ReadManifest(nil): got nil manifest")
	}
	if latestManifest.Id != manifests[len(manifests)-1].Id {
		t.Fatalf("ReadManifest(nil): got id %d, want latest id %d", latestManifest.Id, manifests[len(manifests)-1].Id)
	}
	if latestManifest.LastL0Seq < 3 {
		t.Fatalf("ReadManifest(nil): LastL0Seq = %d, want at least 3", latestManifest.LastL0Seq)
	}
	// ManifestV2 is now written universally and never persists wal_object_store_uri
	if latestManifest.WalObjectStoreUri != nil {
		t.Fatalf("ReadManifest(nil): WalObjectStoreUri = %v, want nil (dropped by ManifestV2)", *latestManifest.WalObjectStoreUri)
	}

	firstManifest, err := admin.ReadManifest(uint64Ptr(manifests[0].Id))
	if err != nil {
		t.Fatalf("ReadManifest(first): %v", err)
	}
	if firstManifest == nil {
		t.Fatal("ReadManifest(first): got nil manifest")
	}
	if firstManifest.Id != manifests[0].Id {
		t.Fatalf("ReadManifest(first): got id %d, want %d", firstManifest.Id, manifests[0].Id)
	}

	boundedManifests, err := admin.ListManifests(uint64Ptr(manifests[1].Id), uint64Ptr(latestManifest.Id))
	if err != nil {
		t.Fatalf("ListManifests(bounded): %v", err)
	}
	if len(boundedManifests) == 0 {
		t.Fatal("ListManifests(bounded): got empty result")
	}
	for _, manifest := range boundedManifests {
		if manifest.Id < manifests[1].Id || manifest.Id >= latestManifest.Id {
			t.Fatalf("ListManifests(bounded): got id %d outside [%d, %d)", manifest.Id, manifests[1].Id, latestManifest.Id)
		}
	}

	checkpoints, err := admin.ListCheckpoints(nil)
	if err != nil {
		t.Fatalf("ListCheckpoints(nil): %v", err)
	}
	if len(checkpoints) != 0 {
		t.Fatalf("ListCheckpoints(nil): got %d checkpoints, want 0", len(checkpoints))
	}

	checkpointName := "named-checkpoint"
	filteredCheckpoints, err := admin.ListCheckpoints(&checkpointName)
	if err != nil {
		t.Fatalf("ListCheckpoints(name): %v", err)
	}
	if len(filteredCheckpoints) != 0 {
		t.Fatalf("ListCheckpoints(name): got %d checkpoints, want 0", len(filteredCheckpoints))
	}

	compactions, err := admin.ListCompactions(nil, nil)
	if err != nil {
		t.Fatalf("ListCompactions(): %v", err)
	}
	if len(compactions) == 0 {
		t.Fatal("ListCompactions(): got empty result")
	}
	for i := 1; i < len(compactions); i++ {
		if compactions[i-1].Id >= compactions[i].Id {
			t.Fatalf("ListCompactions(): ids not strictly ascending at %d: %d then %d", i, compactions[i-1].Id, compactions[i].Id)
		}
	}

	latestCompactions, err := admin.ReadCompactions(nil)
	if err != nil {
		t.Fatalf("ReadCompactions(nil): %v", err)
	}
	if latestCompactions == nil {
		t.Fatal("ReadCompactions(nil): got nil compactions")
	}
	if latestCompactions.Id != compactions[len(compactions)-1].Id {
		t.Fatalf("ReadCompactions(nil): got id %d, want latest id %d", latestCompactions.Id, compactions[len(compactions)-1].Id)
	}

	compaction, err := admin.ReadCompaction("01ARZ3NDEKTSV4RRFFQ69G5FAV", nil)
	if err != nil {
		t.Fatalf("ReadCompaction(missing): %v", err)
	}
	if compaction != nil {
		t.Fatalf("ReadCompaction(missing): got %+v, want nil", compaction)
	}

	stateView, err := admin.ReadCompactorStateView()
	if err != nil {
		t.Fatalf("ReadCompactorStateView(): %v", err)
	}
	if stateView.Compactions == nil {
		t.Fatal("ReadCompactorStateView(): got nil compactions")
	}
	if stateView.Compactions.Id != latestCompactions.Id {
		t.Fatalf("ReadCompactorStateView(): compactions id = %d, want %d", stateView.Compactions.Id, latestCompactions.Id)
	}
	if stateView.Manifest.Id != latestManifest.Id {
		t.Fatalf("ReadCompactorStateView(): manifest id = %d, want %d", stateView.Manifest.Id, latestManifest.Id)
	}

	firstTimestamp, err := admin.GetTimestampForSequence(0, true)
	if err != nil {
		t.Fatalf("GetTimestampForSequence(0, true): %v", err)
	}
	if firstTimestamp == nil {
		t.Fatal("GetTimestampForSequence(0, true): got nil timestamp")
	}

	afterLastTimestamp, err := admin.GetTimestampForSequence(^uint64(0), true)
	if err != nil {
		t.Fatalf("GetTimestampForSequence(after last, true): %v", err)
	}
	if afterLastTimestamp != nil {
		t.Fatalf("GetTimestampForSequence(after last, true): got %v, want nil", *afterLastTimestamp)
	}

	beforeFirstSequence, err := admin.GetSequenceForTimestamp(1, false)
	if err != nil {
		t.Fatalf("GetSequenceForTimestamp(before first, false): %v", err)
	}
	if beforeFirstSequence != nil {
		t.Fatalf("GetSequenceForTimestamp(before first, false): got %v, want nil", *beforeFirstSequence)
	}

	sequenceAtFirstTimestamp, err := admin.GetSequenceForTimestamp(*firstTimestamp, true)
	if err != nil {
		t.Fatalf("GetSequenceForTimestamp(first timestamp, true): %v", err)
	}
	if sequenceAtFirstTimestamp == nil {
		t.Fatal("GetSequenceForTimestamp(first timestamp, true): got nil sequence")
	}
	if *sequenceAtFirstTimestamp == 0 || *sequenceAtFirstTimestamp > latestManifest.LastL0Seq {
		t.Fatalf("GetSequenceForTimestamp(first timestamp, true): got %d, want range [1, %d]", *sequenceAtFirstTimestamp, latestManifest.LastL0Seq)
	}
}

func TestAdminRunGcOnce(t *testing.T) {
	store := newMemoryStore(t)
	admin := openTestAdmin(t, store, nil)
	dbHandle := openTestDB(t, store, nil)

	if _, err := dbHandle.db.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatalf("Put(key): %v", err)
	}
	if err := dbHandle.db.Flush(); err != nil {
		t.Fatalf("Flush(): %v", err)
	}

	if err := admin.RunGcOnce(nil); err != nil {
		t.Fatalf("RunGcOnce(nil): %v", err)
	}

	directoryOptions := &slatedb.GarbageCollectorDirectoryOptions{
		IntervalMs: nil,
		MinAgeMs:   0,
		DryRun:     true,
	}
	options := &slatedb.GarbageCollectorOptions{
		ManifestOptions:      nil,
		WalOptions:           directoryOptions,
		WalFenceOptions:      directoryOptions,
		CompactedOptions:     nil,
		CompactionsOptions:   nil,
		DetachOptions:        &slatedb.GarbageCollectorScheduleOptions{IntervalMs: nil},
		DisableBoundaryFiles: true,
	}

	if err := admin.RunGcOnce(options); err != nil {
		t.Fatalf("RunGcOnce(custom): %v", err)
	}
}

func TestAdminClone(t *testing.T) {
	store := newMemoryStore(t)

	sources := make([]slatedb.CloneSourceSpec, 3)
	for i := range sources {
		path := fmt.Sprintf("admin-clone-original-%d", i)
		builder := slatedb.NewDbBuilder(path, store)
		db, err := builder.Build()
		builder.Destroy()
		if err != nil {
			t.Fatalf("Build() source %d: %v", i, err)
		}
		if _, err := db.Put([]byte(fmt.Sprintf("k%d", i)), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatalf("Put() source %d: %v", i, err)
		}
		if err := db.Flush(); err != nil {
			t.Fatalf("Flush() source %d: %v", i, err)
		}
		if err := db.Shutdown(); err != nil {
			t.Fatalf("Shutdown() source %d: %v", i, err)
		}
		db.Destroy()
		sources[i] = slatedb.CloneSourceSpec{Path: path}
	}

	clonePath := "admin-clone-clone"
	builder := slatedb.NewAdminBuilder(clonePath, store)
	admin, err := builder.Build()
	builder.Destroy()
	if err != nil {
		t.Fatalf("AdminBuilder.Build(): %v", err)
	}
	defer admin.Destroy()

	cloneBuilder, err := admin.CreateCloneBuilderFromSource(sources[0])
	if err != nil {
		t.Fatalf("CreateCloneBuilderFromSource(): %v", err)
	}
	defer cloneBuilder.Destroy()

	for _, source := range sources[1:] {
		if err := cloneBuilder.WithSource(source); err != nil {
			t.Fatalf("WithSource(): %v", err)
		}
	}
	if err := cloneBuilder.Build(); err != nil {
		t.Fatalf("CloneBuilder.Build(): %v", err)
	}

	cloneBuilder2 := slatedb.NewDbBuilder(clonePath, store)
	cloneDb, err := cloneBuilder2.Build()
	cloneBuilder2.Destroy()
	if err != nil {
		t.Fatalf("Build() clone: %v", err)
	}
	defer func() {
		if err := cloneDb.Shutdown(); err != nil {
			t.Errorf("clone Shutdown(): %v", err)
		}
		cloneDb.Destroy()
	}()

	for i := range sources {
		got, err := cloneDb.Get([]byte(fmt.Sprintf("k%d", i)))
		if err != nil {
			t.Fatalf("Get(k%d): %v", i, err)
		}
		if got == nil {
			t.Fatalf("Get(k%d): got nil", i)
		}
		want := []byte(fmt.Sprintf("v%d", i))
		if !bytes.Equal(*got, want) {
			t.Fatalf("Get(k%d): got %q, want %q", i, *got, want)
		}
	}
}

func TestAdminDeleteDb(t *testing.T) {
	store := newMemoryStore(t)

	parentPath := "admin-delete-parent"
	parentBuilder := slatedb.NewDbBuilder(parentPath, store)
	parent, err := parentBuilder.Build()
	parentBuilder.Destroy()
	if err != nil {
		t.Fatalf("Build() parent: %v", err)
	}
	if _, err := parent.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatalf("Put(key): %v", err)
	}
	if err := parent.Flush(); err != nil {
		t.Fatalf("Flush(): %v", err)
	}
	if err := parent.Shutdown(); err != nil {
		t.Fatalf("Shutdown() parent: %v", err)
	}
	parent.Destroy()

	openAdmin := func(path string) *slatedb.Admin {
		builder := slatedb.NewAdminBuilder(path, store)
		defer builder.Destroy()
		admin, err := builder.Build()
		if err != nil {
			t.Fatalf("AdminBuilder.Build(%s): %v", path, err)
		}
		t.Cleanup(admin.Destroy)
		return admin
	}
	parentAdmin := openAdmin(parentPath)
	cloneAdmin := openAdmin("admin-delete-clone")

	cloneBuilder, err := cloneAdmin.CreateCloneBuilderFromSource(slatedb.CloneSourceSpec{Path: parentPath})
	if err != nil {
		t.Fatalf("CreateCloneBuilderFromSource(): %v", err)
	}
	defer cloneBuilder.Destroy()
	if err := cloneBuilder.Build(); err != nil {
		t.Fatalf("CloneBuilder.Build(): %v", err)
	}

	manifest, err := cloneAdmin.ReadManifest(nil)
	if err != nil || manifest == nil || len(manifest.ExternalDbs) != 1 || manifest.ExternalDbs[0].FinalCheckpointId == nil {
		t.Fatalf("ReadManifest() of the clone: %+v, %v; want one external db with a final checkpoint", manifest, err)
	}
	pin := *manifest.ExternalDbs[0].FinalCheckpointId
	pinned := func() bool {
		checkpoints, err := parentAdmin.ListCheckpoints(nil)
		if err != nil {
			t.Fatalf("ListCheckpoints(): %v", err)
		}
		for _, checkpoint := range checkpoints {
			if checkpoint.Id == pin {
				return true
			}
		}
		return false
	}
	if !pinned() {
		t.Fatalf("the parent does not list the clone's checkpoint %s", pin)
	}

	listed, err := cloneAdmin.DeleteDb(false)
	if err != nil {
		t.Fatalf("DeleteDb(false): %v", err)
	}
	if len(listed) == 0 {
		t.Fatalf("DeleteDb(false): listed no paths")
	}
	if !pinned() {
		t.Fatalf("a dry run released the clone's checkpoint %s", pin)
	}

	deleted, err := cloneAdmin.DeleteDb(true)
	if err != nil {
		t.Fatalf("DeleteDb(true): %v", err)
	}
	if len(deleted) < len(listed) {
		t.Fatalf("DeleteDb(true): deleted %d paths, the dry run listed %d", len(deleted), len(listed))
	}
	if pinned() {
		t.Fatalf("the parent still lists the deleted clone's checkpoint %s", pin)
	}

	remaining, err := cloneAdmin.DeleteDb(false)
	if err != nil {
		t.Fatalf("DeleteDb(false) after delete: %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("DeleteDb(false) after delete: %d paths remain: %v", len(remaining), remaining)
	}
	if _, err := cloneAdmin.DeleteDb(true); err != nil {
		t.Fatalf("second DeleteDb(true): %v", err)
	}
}

func TestAdminCreateDetachedCheckpointWithoutOptions(t *testing.T) {
	store := newMemoryStore(t)
	admin := openTestAdmin(t, store, nil)
	dbHandle := openTestDB(t, store, nil)

	if _, err := dbHandle.db.Put([]byte("key1"), []byte("value1")); err != nil {
		t.Fatalf("Put(key1): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	options := slatedb.CheckpointOptions{
		LifetimeMs: nil,
		Source:     nil,
		Name:       nil,
	}
	result, err := admin.CreateDetachedCheckpoint(options)
	if err != nil {
		t.Fatalf("CreateDetachedCheckpoint(): %v", err)
	}

	if result.Id == "" {
		t.Fatal("CreateDetachedCheckpoint(): got empty id")
	}
	if result.ManifestId == 0 {
		t.Fatal("CreateDetachedCheckpoint(): got ManifestId = 0")
	}

	checkpoints, err := admin.ListCheckpoints(nil)
	if err != nil {
		t.Fatalf("ListCheckpoints(nil): %v", err)
	}
	if len(checkpoints) != 1 {
		t.Fatalf("ListCheckpoints(nil): got %d checkpoints, want 1", len(checkpoints))
	}
	if checkpoints[0].Id != result.Id {
		t.Fatalf("checkpoint id: got %q, want %q", checkpoints[0].Id, result.Id)
	}
	if checkpoints[0].ManifestId != result.ManifestId {
		t.Fatalf("checkpoint manifest_id: got %d, want %d", checkpoints[0].ManifestId, result.ManifestId)
	}
	if checkpoints[0].Name != nil {
		t.Fatalf("checkpoint name: got %v, want nil", *checkpoints[0].Name)
	}
	if checkpoints[0].ExpireTimeSecs != nil {
		t.Fatalf("checkpoint expire_time_secs: got %v, want nil", *checkpoints[0].ExpireTimeSecs)
	}
}

func TestAdminCreateDetachedCheckpointWithLifetime(t *testing.T) {
	store := newMemoryStore(t)
	admin := openTestAdmin(t, store, nil)
	dbHandle := openTestDB(t, store, nil)

	if _, err := dbHandle.db.Put([]byte("key1"), []byte("value1")); err != nil {
		t.Fatalf("Put(key1): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	lifetimeMs := uint64(60_000)
	options := slatedb.CheckpointOptions{
		LifetimeMs: &lifetimeMs,
		Source:     nil,
		Name:       nil,
	}
	result, err := admin.CreateDetachedCheckpoint(options)
	if err != nil {
		t.Fatalf("CreateDetachedCheckpoint(): %v", err)
	}

	if result.Id == "" {
		t.Fatal("CreateDetachedCheckpoint(): got empty id")
	}

	checkpoints, err := admin.ListCheckpoints(nil)
	if err != nil {
		t.Fatalf("ListCheckpoints(nil): %v", err)
	}
	if len(checkpoints) != 1 {
		t.Fatalf("ListCheckpoints(nil): got %d checkpoints, want 1", len(checkpoints))
	}

	checkpoint := checkpoints[0]
	if checkpoint.Id != result.Id {
		t.Fatalf("checkpoint id: got %q, want %q", checkpoint.Id, result.Id)
	}
	if checkpoint.ExpireTimeSecs == nil {
		t.Fatal("checkpoint expire_time_secs: got nil, want non-nil")
	}
	if *checkpoint.ExpireTimeSecs <= checkpoint.CreateTimeSecs {
		t.Fatalf("checkpoint expire_time_secs: got %d, want > %d", *checkpoint.ExpireTimeSecs, checkpoint.CreateTimeSecs)
	}

	expectedExpireSecs := checkpoint.CreateTimeSecs + int64(lifetimeMs/1000)
	delta := *checkpoint.ExpireTimeSecs - expectedExpireSecs
	if delta < -2 || delta > 2 {
		t.Fatalf("checkpoint expire_time_secs: got %d, want approximately %d", *checkpoint.ExpireTimeSecs, expectedExpireSecs)
	}
}

func TestAdminCreateDetachedCheckpointWithName(t *testing.T) {
	store := newMemoryStore(t)
	admin := openTestAdmin(t, store, nil)
	dbHandle := openTestDB(t, store, nil)

	if _, err := dbHandle.db.Put([]byte("key1"), []byte("value1")); err != nil {
		t.Fatalf("Put(key1): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	checkpointName := "backup-2026-06-25"
	options := slatedb.CheckpointOptions{
		LifetimeMs: nil,
		Source:     nil,
		Name:       &checkpointName,
	}
	result, err := admin.CreateDetachedCheckpoint(options)
	if err != nil {
		t.Fatalf("CreateDetachedCheckpoint(): %v", err)
	}

	if result.Id == "" {
		t.Fatal("CreateDetachedCheckpoint(): got empty id")
	}

	checkpoints, err := admin.ListCheckpoints(nil)
	if err != nil {
		t.Fatalf("ListCheckpoints(nil): %v", err)
	}
	if len(checkpoints) != 1 {
		t.Fatalf("ListCheckpoints(nil): got %d checkpoints, want 1", len(checkpoints))
	}
	if checkpoints[0].Id != result.Id {
		t.Fatalf("checkpoint id: got %q, want %q", checkpoints[0].Id, result.Id)
	}
	if checkpoints[0].Name == nil || *checkpoints[0].Name != checkpointName {
		t.Fatalf("checkpoint name: got %v, want %q", checkpoints[0].Name, checkpointName)
	}

	filteredByName, err := admin.ListCheckpoints(&checkpointName)
	if err != nil {
		t.Fatalf("ListCheckpoints(name): %v", err)
	}
	if len(filteredByName) != 1 {
		t.Fatalf("ListCheckpoints(name): got %d checkpoints, want 1", len(filteredByName))
	}
	if filteredByName[0].Id != result.Id {
		t.Fatalf("filtered checkpoint id: got %q, want %q", filteredByName[0].Id, result.Id)
	}

	otherName := "other-name"
	filteredOther, err := admin.ListCheckpoints(&otherName)
	if err != nil {
		t.Fatalf("ListCheckpoints(other-name): %v", err)
	}
	if len(filteredOther) != 0 {
		t.Fatalf("ListCheckpoints(other-name): got %d checkpoints, want 0", len(filteredOther))
	}
}

func TestAdminDrainSegment(t *testing.T) {
	store := newMemoryStore(t)
	admin := openTestAdmin(t, store, nil)
	dbHandle := openTestDB(t, store, func(t *testing.T, builder *slatedb.DbBuilder) {
		t.Helper()
		if err := builder.WithSegmentExtractor(fixedThreeByteSegmentExtractor{}); err != nil {
			t.Fatalf("WithSegmentExtractor(): %v", err)
		}
	})

	// Write to two segments and flush so they land in the manifest as L0.
	if _, err := dbHandle.db.Put([]byte("aaa-1"), []byte("value")); err != nil {
		t.Fatalf("Put(aaa-1): %v", err)
	}
	if _, err := dbHandle.db.Put([]byte("bbb-1"), []byte("value")); err != nil {
		t.Fatalf("Put(bbb-1): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	// Locate the "aaa" segment in the manifest and enumerate its sources.
	view, err := admin.ReadCompactorStateView()
	if err != nil {
		t.Fatalf("ReadCompactorStateView(): %v", err)
	}
	sources := collectSegmentSources(view.Manifest.Segments, []byte("aaa"))
	if len(sources) == 0 {
		t.Fatal("segment aaa: got 0 sources, want its L0 SSTs")
	}

	// Submitting a drain spec retires the segment.
	compaction, err := admin.SubmitCompaction(slatedb.CompactionSpecDrainSegment{
		Segment: []byte("aaa"),
		Sources: sources,
	})
	if err != nil {
		t.Fatalf("SubmitCompaction(drain aaa): %v", err)
	}
	spec, ok := compaction.Spec.(slatedb.CompactionSpecDrainSegment)
	if !ok {
		t.Fatalf("submitted spec: got %T, want CompactionSpecDrainSegment", compaction.Spec)
	}
	if !bytes.Equal(spec.Segment, []byte("aaa")) {
		t.Fatalf("drain spec segment: got %q, want %q", spec.Segment, "aaa")
	}
	if len(spec.Sources) != len(sources) {
		t.Fatalf("drain spec sources: got %d, want %d", len(spec.Sources), len(sources))
	}
}

// collectSegmentSources returns every L0 SST and sorted run of the segment with
// the given prefix as drain/compaction sources.
func collectSegmentSources(segments []slatedb.Segment, prefix []byte) []slatedb.SourceId {
	var sources []slatedb.SourceId
	for i := range segments {
		if !bytes.Equal(segments[i].Prefix, prefix) {
			continue
		}
		for _, v := range segments[i].L0 {
			sources = append(sources, slatedb.SourceIdSstView{Field0: v.Id})
		}
		for _, r := range segments[i].Compacted {
			sources = append(sources, slatedb.SourceIdSortedRun{Field0: r.Id})
		}
	}
	return sources
}

// segmentDrained reports whether the segment with the given prefix has been
// retired: either absent from the manifest, or reduced to an empty drain marker.
func segmentDrained(segments []slatedb.Segment, prefix []byte) bool {
	for i := range segments {
		if bytes.Equal(segments[i].Prefix, prefix) {
			return len(segments[i].L0) == 0 && len(segments[i].Compacted) == 0
		}
	}
	return true
}

// TestAdminDrainSegmentEndToEnd exercises the full drain lifecycle against a
// local-filesystem object store: write two segments, submit a drain for one,
// and let the embedded compactor retire it while the other is left intact.
func TestAdminDrainSegmentEndToEnd(t *testing.T) {
	store, dbPath := newLocalStore(t)

	// Writer with a segment extractor and a fast compactor poll so the
	// submitted drain is executed promptly by the embedded compactor.
	dbBuilder := slatedb.NewDbBuilder(dbPath, store)
	defer dbBuilder.Destroy()
	if err := dbBuilder.WithSegmentExtractor(fixedThreeByteSegmentExtractor{}); err != nil {
		t.Fatalf("WithSegmentExtractor(): %v", err)
	}
	settings := slatedb.SettingsDefault()
	defer settings.Destroy()
	if err := settings.Set("compactor_options.poll_interval", `"200ms"`); err != nil {
		t.Fatalf("Set(compactor_options.poll_interval): %v", err)
	}
	if err := dbBuilder.WithSettings(settings); err != nil {
		t.Fatalf("WithSettings(): %v", err)
	}
	db, err := dbBuilder.Build()
	if err != nil {
		t.Fatalf("DbBuilder.Build(): %v", err)
	}
	defer func() {
		if err := db.Shutdown(); err != nil {
			t.Errorf("Shutdown(): %v", err)
		}
		db.Destroy()
	}()

	// Two segments, flushed to L0 so they are visible in the manifest.
	if _, err := db.Put([]byte("aaa-1"), []byte("value")); err != nil {
		t.Fatalf("Put(aaa-1): %v", err)
	}
	if _, err := db.Put([]byte("bbb-1"), []byte("value")); err != nil {
		t.Fatalf("Put(bbb-1): %v", err)
	}
	if err := db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	adminBuilder := slatedb.NewAdminBuilder(dbPath, store)
	defer adminBuilder.Destroy()
	admin, err := adminBuilder.Build()
	if err != nil {
		t.Fatalf("AdminBuilder.Build(): %v", err)
	}
	defer admin.Destroy()

	// Build the drain from the segment's current L0s and sorted runs.
	view, err := admin.ReadCompactorStateView()
	if err != nil {
		t.Fatalf("ReadCompactorStateView(): %v", err)
	}
	sources := collectSegmentSources(view.Manifest.Segments, []byte("aaa"))
	if len(sources) == 0 {
		t.Fatal("segment aaa: got 0 sources before drain")
	}
	if _, err := admin.SubmitCompaction(slatedb.CompactionSpecDrainSegment{
		Segment: []byte("aaa"),
		Sources: sources,
	}); err != nil {
		t.Fatalf("SubmitCompaction(drain aaa): %v", err)
	}

	// The embedded compactor picks up the drain and retires "aaa". Poll the
	// manifest until it is drained, and confirm "bbb" is left intact.
	deadline := time.Now().Add(30 * time.Second)
	for {
		view, err := admin.ReadCompactorStateView()
		if err != nil {
			t.Fatalf("ReadCompactorStateView(): %v", err)
		}
		if segmentDrained(view.Manifest.Segments, []byte("aaa")) {
			if len(collectSegmentSources(view.Manifest.Segments, []byte("bbb"))) == 0 {
				t.Fatal("segment bbb was retired by a drain targeting aaa")
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for segment aaa to drain")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestAdminCreateDetachedCheckpointFromSource(t *testing.T) {
	store := newMemoryStore(t)
	admin := openTestAdmin(t, store, nil)
	dbHandle := openTestDB(t, store, nil)

	if _, err := dbHandle.db.Put([]byte("key1"), []byte("value1")); err != nil {
		t.Fatalf("Put(key1): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	firstCheckpointName := "first-checkpoint"
	firstOptions := slatedb.CheckpointOptions{
		LifetimeMs: nil,
		Source:     nil,
		Name:       &firstCheckpointName,
	}
	firstResult, err := admin.CreateDetachedCheckpoint(firstOptions)
	if err != nil {
		t.Fatalf("CreateDetachedCheckpoint(first): %v", err)
	}

	secondCheckpointName := "second-checkpoint"
	lifetimeMs := uint64(120_000)
	secondOptions := slatedb.CheckpointOptions{
		LifetimeMs: &lifetimeMs,
		Source:     &firstResult.Id,
		Name:       &secondCheckpointName,
	}
	secondResult, err := admin.CreateDetachedCheckpoint(secondOptions)
	if err != nil {
		t.Fatalf("CreateDetachedCheckpoint(second): %v", err)
	}

	if secondResult.Id == "" {
		t.Fatal("CreateDetachedCheckpoint(second): got empty id")
	}
	if secondResult.ManifestId != firstResult.ManifestId {
		t.Fatalf("second checkpoint manifest_id: got %d, want %d", secondResult.ManifestId, firstResult.ManifestId)
	}

	checkpoints, err := admin.ListCheckpoints(nil)
	if err != nil {
		t.Fatalf("ListCheckpoints(nil): %v", err)
	}
	if len(checkpoints) != 2 {
		t.Fatalf("ListCheckpoints(nil): got %d checkpoints, want 2", len(checkpoints))
	}
}

func TestAdminRefreshCheckpointUpdatesLifetime(t *testing.T) {
	store := newMemoryStore(t)
	admin := openTestAdmin(t, store, nil)
	dbHandle := openTestDB(t, store, nil)

	if _, err := dbHandle.db.Put([]byte("key1"), []byte("value1")); err != nil {
		t.Fatalf("Put(key1): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	initialLifetimeMs := uint64(30_000)
	checkpointName := "refresh-test"
	options := slatedb.CheckpointOptions{
		LifetimeMs: &initialLifetimeMs,
		Source:     nil,
		Name:       &checkpointName,
	}
	result, err := admin.CreateDetachedCheckpoint(options)
	if err != nil {
		t.Fatalf("CreateDetachedCheckpoint(): %v", err)
	}

	checkpoints, err := admin.ListCheckpoints(nil)
	if err != nil {
		t.Fatalf("ListCheckpoints(nil): %v", err)
	}
	initial := checkpoints[0]
	if initial.ExpireTimeSecs == nil {
		t.Fatal("initial checkpoint expire_time_secs: got nil")
	}
	initialExpireTime := *initial.ExpireTimeSecs

	time.Sleep(1 * time.Second)

	newLifetimeMs := uint64(90_000)
	if err := admin.RefreshCheckpoint(result.Id, &newLifetimeMs); err != nil {
		t.Fatalf("RefreshCheckpoint(): %v", err)
	}

	updatedCheckpoints, err := admin.ListCheckpoints(nil)
	if err != nil {
		t.Fatalf("ListCheckpoints(nil) after refresh: %v", err)
	}
	refreshed := updatedCheckpoints[0]
	if refreshed.ExpireTimeSecs == nil {
		t.Fatal("refreshed checkpoint expire_time_secs: got nil")
	}
	if *refreshed.ExpireTimeSecs <= initialExpireTime {
		t.Fatalf("refreshed expire_time_secs: got %d, want > %d", *refreshed.ExpireTimeSecs, initialExpireTime)
	}
}

func TestAdminRefreshCheckpointWithoutLifetime(t *testing.T) {
	store := newMemoryStore(t)
	admin := openTestAdmin(t, store, nil)
	dbHandle := openTestDB(t, store, nil)

	if _, err := dbHandle.db.Put([]byte("key1"), []byte("value1")); err != nil {
		t.Fatalf("Put(key1): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	options := slatedb.CheckpointOptions{
		LifetimeMs: nil,
		Source:     nil,
		Name:       nil,
	}
	result, err := admin.CreateDetachedCheckpoint(options)
	if err != nil {
		t.Fatalf("CreateDetachedCheckpoint(): %v", err)
	}

	if err := admin.RefreshCheckpoint(result.Id, nil); err != nil {
		t.Fatalf("RefreshCheckpoint(nil lifetime): %v", err)
	}

	checkpoints, err := admin.ListCheckpoints(nil)
	if err != nil {
		t.Fatalf("ListCheckpoints(nil): %v", err)
	}
	if len(checkpoints) != 1 {
		t.Fatalf("ListCheckpoints(nil): got %d checkpoints, want 1", len(checkpoints))
	}
	if checkpoints[0].Id != result.Id {
		t.Fatalf("checkpoint id: got %q, want %q", checkpoints[0].Id, result.Id)
	}
}

func TestAdminRefreshCheckpointWithInvalidIdFails(t *testing.T) {
	store := newMemoryStore(t)
	admin := openTestAdmin(t, store, nil)
	dbHandle := openTestDB(t, store, nil)

	if _, err := dbHandle.db.Put([]byte("key1"), []byte("value1")); err != nil {
		t.Fatalf("Put(key1): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	lifetimeMs := uint64(60_000)
	err := admin.RefreshCheckpoint("invalid-uuid", &lifetimeMs)
	if !errors.Is(err, slatedb.ErrErrorInvalid) {
		t.Fatalf("RefreshCheckpoint(invalid-uuid): got %v, want invalid error", err)
	}
	var invalidErr *slatedb.ErrorInvalid
	if !errors.As(err, &invalidErr) {
		t.Fatalf("RefreshCheckpoint(invalid-uuid): expected *ErrorInvalid, got %T", err)
	}
	if !strings.Contains(invalidErr.Message, "invalid checkpoint_id") {
		t.Fatalf("RefreshCheckpoint(invalid-uuid): message = %q, want substring %q", invalidErr.Message, "invalid checkpoint_id")
	}
}

func TestAdminDeleteCheckpointRemovesCheckpoint(t *testing.T) {
	store := newMemoryStore(t)
	admin := openTestAdmin(t, store, nil)
	dbHandle := openTestDB(t, store, nil)

	if _, err := dbHandle.db.Put([]byte("key1"), []byte("value1")); err != nil {
		t.Fatalf("Put(key1): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	checkpointName := "delete-test"
	options := slatedb.CheckpointOptions{
		LifetimeMs: nil,
		Source:     nil,
		Name:       &checkpointName,
	}
	result, err := admin.CreateDetachedCheckpoint(options)
	if err != nil {
		t.Fatalf("CreateDetachedCheckpoint(): %v", err)
	}

	checkpoints, err := admin.ListCheckpoints(nil)
	if err != nil {
		t.Fatalf("ListCheckpoints(nil): %v", err)
	}
	if len(checkpoints) != 1 {
		t.Fatalf("ListCheckpoints(nil): got %d checkpoints, want 1", len(checkpoints))
	}
	if checkpoints[0].Id != result.Id {
		t.Fatalf("checkpoint id: got %q, want %q", checkpoints[0].Id, result.Id)
	}

	if err := admin.DeleteCheckpoint(result.Id); err != nil {
		t.Fatalf("DeleteCheckpoint(): %v", err)
	}

	waitUntil(t, 60*time.Second, 25*time.Millisecond, func() (bool, error) {
		remaining, err := admin.ListCheckpoints(nil)
		if err != nil {
			return false, err
		}
		return len(remaining) == 0, nil
	})
}

func TestAdminDeleteCheckpointWithInvalidIdFails(t *testing.T) {
	store := newMemoryStore(t)
	admin := openTestAdmin(t, store, nil)
	dbHandle := openTestDB(t, store, nil)

	if _, err := dbHandle.db.Put([]byte("key1"), []byte("value1")); err != nil {
		t.Fatalf("Put(key1): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	err := admin.DeleteCheckpoint("invalid-uuid")
	if !errors.Is(err, slatedb.ErrErrorInvalid) {
		t.Fatalf("DeleteCheckpoint(invalid-uuid): got %v, want invalid error", err)
	}
	var invalidErr *slatedb.ErrorInvalid
	if !errors.As(err, &invalidErr) {
		t.Fatalf("DeleteCheckpoint(invalid-uuid): expected *ErrorInvalid, got %T", err)
	}
	if !strings.Contains(invalidErr.Message, "invalid checkpoint_id") {
		t.Fatalf("DeleteCheckpoint(invalid-uuid): message = %q, want substring %q", invalidErr.Message, "invalid checkpoint_id")
	}
}

func TestAdminDeleteMultipleCheckpoints(t *testing.T) {
	store := newMemoryStore(t)
	admin := openTestAdmin(t, store, nil)
	dbHandle := openTestDB(t, store, nil)

	if _, err := dbHandle.db.Put([]byte("key1"), []byte("value1")); err != nil {
		t.Fatalf("Put(key1): %v", err)
	}
	if err := dbHandle.db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}

	var results []slatedb.CheckpointCreateResult
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("checkpoint-%d", i)
		options := slatedb.CheckpointOptions{
			LifetimeMs: nil,
			Source:     nil,
			Name:       &name,
		}
		result, err := admin.CreateDetachedCheckpoint(options)
		if err != nil {
			t.Fatalf("CreateDetachedCheckpoint(%d): %v", i, err)
		}
		results = append(results, result)
	}

	checkpoints, err := admin.ListCheckpoints(nil)
	if err != nil {
		t.Fatalf("ListCheckpoints(nil): %v", err)
	}
	if len(checkpoints) != 3 {
		t.Fatalf("ListCheckpoints(nil): got %d checkpoints, want 3", len(checkpoints))
	}

	if err := admin.DeleteCheckpoint(results[0].Id); err != nil {
		t.Fatalf("DeleteCheckpoint(first): %v", err)
	}
	checkpoints, err = admin.ListCheckpoints(nil)
	if err != nil {
		t.Fatalf("ListCheckpoints(nil) after first delete: %v", err)
	}
	for _, c := range checkpoints {
		if c.Id == results[0].Id {
			t.Fatalf("found deleted checkpoint %q", results[0].Id)
		}
	}

	if err := admin.DeleteCheckpoint(results[1].Id); err != nil {
		t.Fatalf("DeleteCheckpoint(second): %v", err)
	}
	if err := admin.DeleteCheckpoint(results[2].Id); err != nil {
		t.Fatalf("DeleteCheckpoint(third): %v", err)
	}

	waitUntil(t, 60*time.Second, 25*time.Millisecond, func() (bool, error) {
		remaining, err := admin.ListCheckpoints(nil)
		if err != nil {
			return false, err
		}
		return len(remaining) == 0, nil
	})
}

func flattenWalRows(batches []slatedb.WalRows) []slatedb.RowEntry {
	var rows []slatedb.RowEntry
	for _, batch := range batches {
		rows = append(rows, batch.Rows...)
	}
	return rows
}

func TestWalReaderReportsNoNewFilesAfterCursor(t *testing.T) {
	store := newMemoryStore(t)
	seedWalFiles(t, store)
	reader := openTestSlateDbWalReader(t, store)

	cursor, err := reader.LastWalFileId(0)
	if err != nil {
		t.Fatalf("LastWalFileId(0): %v", err)
	}
	tail, err := reader.LastWalFileId(cursor)
	if err != nil {
		t.Fatalf("LastWalFileId(cursor): %v", err)
	}
	if tail != cursor {
		t.Fatalf("LastWalFileId(cursor): got %d, want %d", tail, cursor)
	}
}

func TestWalReaderStreamsNewWalsThroughOneIterator(t *testing.T) {
	store := newMemoryStore(t)
	seedWalFiles(t, store)
	reader := openTestSlateDbWalReader(t, store)

	firstTail, err := reader.LastWalFileId(0)
	if err != nil {
		t.Fatalf("LastWalFileId(0): %v", err)
	}
	iter, err := reader.Iterator(1)
	if err != nil {
		t.Fatalf("SlateDbWalReader.Iterator(1): %v", err)
	}
	t.Cleanup(iter.Destroy)
	firstBatches := readWalBatchesThrough(t, iter, firstTail)
	if len(firstBatches) == 0 {
		t.Fatal("initial WAL stream returned no batches")
	}

	var previous uint64
	foundEmptyFence := false
	foundDataBatch := false
	for i, batch := range firstBatches {
		if len(batch.Rows) == 0 {
			foundEmptyFence = true
			if batch.WriterEpoch != nil {
				t.Fatalf("empty fence batch had writer epoch %d, want nil", *batch.WriterEpoch)
			}
		} else {
			foundDataBatch = true
			if batch.WriterEpoch == nil || *batch.WriterEpoch != 1 {
				t.Fatalf("first writer batch had writer epoch %v, want 1", batch.WriterEpoch)
			}
		}
		if i > 0 && batch.LastConsumedWalFileId <= previous {
			t.Fatalf("WAL cursors did not increase: previous=%d current=%d", previous, batch.LastConsumedWalFileId)
		}
		previous = batch.LastConsumedWalFileId
	}
	if !foundEmptyFence {
		t.Fatal("initial WAL stream did not return the empty fence WAL batch")
	}
	if !foundDataBatch {
		t.Fatal("initial WAL stream did not return any data WAL batch")
	}
	if previous != firstTail {
		t.Fatalf("initial WAL stream ended at %d, want %d", previous, firstTail)
	}
	if tail, err := reader.LastWalFileId(firstTail); err != nil || tail != firstTail {
		t.Fatalf("LastWalFileId(firstTail): got tail=%d err=%v, want %d", tail, err, firstTail)
	}

	appendWalValue(t, store, "next", "3")
	secondTail, err := reader.LastWalFileId(firstTail)
	if err != nil {
		t.Fatalf("LastWalFileId(firstTail) after append: %v", err)
	}
	if secondTail <= firstTail {
		t.Fatalf("second tail did not advance: first=%d second=%d", firstTail, secondTail)
	}
	secondBatches := readWalBatchesThrough(t, iter, secondTail)
	if len(secondBatches) == 0 {
		t.Fatal("continued WAL stream returned no batches")
	}
	foundSecondFence := false
	foundSecondData := false
	for _, batch := range secondBatches {
		if len(batch.Rows) == 0 {
			foundSecondFence = true
			if batch.WriterEpoch != nil {
				t.Fatalf("second writer fence batch had writer epoch %d, want nil", *batch.WriterEpoch)
			}
		} else {
			foundSecondData = true
			if batch.WriterEpoch == nil || *batch.WriterEpoch != 2 {
				t.Fatalf("second writer batch had writer epoch %v, want 2", batch.WriterEpoch)
			}
		}
	}
	if !foundSecondFence || !foundSecondData {
		t.Fatalf("continued WAL stream missing fence or data batch: fence=%v data=%v", foundSecondFence, foundSecondData)
	}
	if got := secondBatches[len(secondBatches)-1].LastConsumedWalFileId; got != secondTail {
		t.Fatalf("continued WAL stream ended at %d, want %d", got, secondTail)
	}
	secondRows := flattenWalRows(secondBatches)
	if len(secondRows) != 1 || string(secondRows[0].Key) != "next" {
		t.Fatalf("continued WAL stream returned rows=%v, want one next row", secondRows)
	}
	if tail, err := reader.LastWalFileId(secondTail); err != nil || tail != secondTail {
		t.Fatalf("LastWalFileId(secondTail): got tail=%d err=%v, want %d", tail, err, secondTail)
	}
}

func TestWalReaderDecodesValueTombstoneAndMergeRows(t *testing.T) {
	store := newMemoryStore(t)
	seedWalFiles(t, store)
	reader := openTestSlateDbWalReader(t, store)

	tail, err := reader.LastWalFileId(0)
	if err != nil {
		t.Fatalf("LastWalFileId(0): %v", err)
	}
	iter, err := reader.Iterator(1)
	if err != nil {
		t.Fatalf("SlateDbWalReader.Iterator(1): %v", err)
	}
	t.Cleanup(iter.Destroy)
	batches := readWalBatchesThrough(t, iter, tail)
	if got := batches[len(batches)-1].LastConsumedWalFileId; got != tail {
		t.Fatalf("WAL stream ended at %d, want %d", got, tail)
	}
	rows := flattenWalRows(batches)
	if len(rows) != 4 {
		t.Fatalf("unexpected total WAL row count: got %d, want 4", len(rows))
	}

	if rows[0].Kind != slatedb.RowEntryKindValue || string(rows[0].Key) != "a" {
		t.Fatalf("row 0: got kind=%v key=%q, want value/a", rows[0].Kind, rows[0].Key)
	}
	if rows[0].Value == nil || !bytes.Equal(*rows[0].Value, []byte("1")) {
		t.Fatalf("row 0: got value %v, want %q", rows[0].Value, "1")
	}
	if rows[1].Kind != slatedb.RowEntryKindValue || string(rows[1].Key) != "b" {
		t.Fatalf("row 1: got kind=%v key=%q, want value/b", rows[1].Kind, rows[1].Key)
	}
	if rows[1].Value == nil || !bytes.Equal(*rows[1].Value, []byte("2")) {
		t.Fatalf("row 1: got value %v, want %q", rows[1].Value, "2")
	}
	if rows[2].Kind != slatedb.RowEntryKindTombstone || string(rows[2].Key) != "a" {
		t.Fatalf("row 2: got kind=%v key=%q, want tombstone/a", rows[2].Kind, rows[2].Key)
	}
	if rows[2].Value != nil {
		t.Fatalf("row 2: got value %q, want nil", *rows[2].Value)
	}
	if rows[3].Kind != slatedb.RowEntryKindMerge || string(rows[3].Key) != "m" {
		t.Fatalf("row 3: got kind=%v key=%q, want merge/m", rows[3].Kind, rows[3].Key)
	}
	if rows[3].Value == nil || !bytes.Equal(*rows[3].Value, []byte("x")) {
		t.Fatalf("row 3: got value %v, want %q", rows[3].Value, "x")
	}
}

func TestWalReaderCanStartAtTheNextWal(t *testing.T) {
	store := newMemoryStore(t)
	seedWalFiles(t, store)
	reader := openTestSlateDbWalReader(t, store)

	tail, err := reader.LastWalFileId(0)
	if err != nil {
		t.Fatalf("LastWalFileId(0): %v", err)
	}
	iter, err := reader.Iterator(tail + 1)
	if err != nil {
		t.Fatalf("Iterator(next WAL): %v", err)
	}
	t.Cleanup(iter.Destroy)

	appendWalValue(t, store, "resumed", "4")
	newTail, err := reader.LastWalFileId(tail)
	if err != nil {
		t.Fatalf("LastWalFileId(tail) after append: %v", err)
	}
	rows := flattenWalRows(readWalBatchesThrough(t, iter, newTail))
	if len(rows) != 1 || string(rows[0].Key) != "resumed" {
		t.Fatalf("resumed WAL stream returned rows=%v, want one resumed row", rows)
	}
}

// Logging is process-global in the UniFFI bindings. Keep all Go logging
// assertions in this single in-process test because InitLogging succeeds only
// once per process.
func TestLoggingCallback(t *testing.T) {
	store := newMemoryStore(t)

	collector := &logCollector{}
	var callback slatedb.LogCallback = collector

	if err := slatedb.InitLogging(slatedb.LogLevelInfo, &callback); err != nil {
		t.Fatalf("InitLogging(first): %v", err)
	}

	err := slatedb.InitLogging(slatedb.LogLevelInfo, &callback)
	if !errors.Is(err, slatedb.ErrErrorInvalid) {
		t.Fatalf("InitLogging(second): got %v, want invalid error", err)
	}

	var invalidErr *slatedb.ErrorInvalid
	if !errors.As(err, &invalidErr) {
		t.Fatalf("InitLogging(second): expected *ErrorInvalid, got %T", err)
	}
	if invalidErr.Message != "logging already initialized" {
		t.Fatalf("InitLogging(second): message = %q, want %q", invalidErr.Message, "logging already initialized")
	}

	path := fmt.Sprintf("test-db-logging-%d", time.Now().UnixNano())
	builder := slatedb.NewDbBuilder(path, store)
	defer builder.Destroy()

	db, err := builder.Build()
	if err != nil {
		t.Fatalf("Build(): %v", err)
	}

	destroyed := false
	defer func() {
		if !destroyed {
			db.Destroy()
		}
	}()

	var openRecord slatedb.LogRecord
	waitUntil(t, 60*time.Second, 10*time.Millisecond, func() (bool, error) {
		record, found := collector.matchingRecord(func(record slatedb.LogRecord) bool {
			return record.Level == slatedb.LogLevelInfo &&
				strings.Contains(record.Message, "opening SlateDB database") &&
				strings.Contains(record.Message, path)
		})
		if !found {
			return false, nil
		}

		openRecord = record
		return true, nil
	})

	if openRecord.Target == "" {
		t.Fatal("open log target is empty")
	}
	if openRecord.ModulePath == nil || *openRecord.ModulePath == "" {
		t.Fatalf("open log module_path = %v, want non-empty value", openRecord.ModulePath)
	}
	if openRecord.File == nil || *openRecord.File == "" {
		t.Fatalf("open log file = %v, want non-empty value", openRecord.File)
	}
	if openRecord.Line == nil || *openRecord.Line == 0 {
		t.Fatalf("open log line = %v, want non-zero value", openRecord.Line)
	}

	if err := db.Shutdown(); err != nil {
		t.Fatalf("Shutdown(): %v", err)
	}

	db.Destroy()
	destroyed = true
}

func TestDefaultMetricsRecorderSnapshot(t *testing.T) {
	recorder := slatedb.NewDefaultMetricsRecorder()
	t.Cleanup(recorder.Destroy)

	counterDesc, gaugeDesc := "counter", "gauge"
	upDownDesc, histogramDesc := "up/down counter", "histogram"
	counter := recorder.RegisterCounter("test.counter", &counterDesc, nil)
	gauge := recorder.RegisterGauge("test.gauge", &gaugeDesc, nil)
	upDownCounter := recorder.RegisterUpDownCounter("test.up_down_counter", &upDownDesc, nil)
	histogram := recorder.RegisterHistogram("test.histogram", &histogramDesc, nil, []float64{1.0, 2.0})

	counter.Increment(3)
	gauge.Set(-7)
	upDownCounter.Increment(5)
	upDownCounter.Increment(-2)
	histogram.Record(1.5)
	histogram.Record(3.0)

	if got := recorder.MetricsByName("test.counter"); len(got) != 1 {
		t.Fatalf("MetricsByName(test.counter): got %d metrics, want 1", len(got))
	}

	counterMetric := recorder.MetricByNameAndLabels("test.counter", nil)
	if counterMetric == nil {
		t.Fatal("MetricByNameAndLabels(test.counter): got nil metric")
	}
	counterValue, ok := counterMetric.Value.(slatedb.MetricValueCounter)
	if !ok {
		t.Fatalf("MetricByNameAndLabels(test.counter): got %T, want MetricValueCounter", counterMetric.Value)
	}
	if counterValue.Field0 != 3 {
		t.Fatalf("counter metric value: got %d, want 3", counterValue.Field0)
	}

	histogramMetric := recorder.MetricByNameAndLabels("test.histogram", nil)
	if histogramMetric == nil {
		t.Fatal("MetricByNameAndLabels(test.histogram): got nil metric")
	}
	histogramValue, ok := histogramMetric.Value.(slatedb.MetricValueHistogram)
	if !ok {
		t.Fatalf("MetricByNameAndLabels(test.histogram): got %T, want MetricValueHistogram", histogramMetric.Value)
	}
	if histogramValue.Field0.Count != 2 {
		t.Fatalf("histogram count: got %d, want 2", histogramValue.Field0.Count)
	}
	if histogramValue.Field0.Sum != 4.5 {
		t.Fatalf("histogram sum: got %f, want 4.5", histogramValue.Field0.Sum)
	}

	if got := recorder.Snapshot(); len(got) < 4 {
		t.Fatalf("Snapshot(): got %d metrics, want at least 4", len(got))
	}
}

func TestDbBuilderWithCustomMetricsRecorder(t *testing.T) {
	store := newMemoryStore(t)
	recorder := newTestMetricsRecorder()
	handle := openTestDB(t, store, func(t *testing.T, builder *slatedb.DbBuilder) {
		t.Helper()
		if err := builder.WithMetricsRecorder(recorder); err != nil {
			t.Fatalf("WithMetricsRecorder(): %v", err)
		}
	})

	if _, err := handle.db.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Put(k1): %v", err)
	}
	if _, err := handle.db.Put([]byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("Put(k2): %v", err)
	}

	value, ok := recorder.counterValue(dbWriteOpsMetricName, nil)
	if !ok {
		t.Fatalf("counter %q was never registered", dbWriteOpsMetricName)
	}
	if value != 2 {
		t.Fatalf("counter %q: got %d, want 2", dbWriteOpsMetricName, value)
	}
}

func TestDbReaderBuilderWithDefaultMetricsRecorder(t *testing.T) {
	store := newMemoryStore(t)
	writer := openTestDB(t, store, nil)

	if _, err := writer.db.Put([]byte("key1"), []byte("value1")); err != nil {
		t.Fatalf("Put(key1): %v", err)
	}
	if err := writer.db.Flush(); err != nil {
		t.Fatalf("Flush(): %v", err)
	}
	if err := writer.db.Shutdown(); err != nil {
		t.Fatalf("writer Shutdown(): %v", err)
	}
	writer.open = false

	recorder := slatedb.NewDefaultMetricsRecorder()
	t.Cleanup(recorder.Destroy)

	reader := openTestReader(t, store, func(t *testing.T, builder *slatedb.DbReaderBuilder) {
		t.Helper()
		if err := builder.WithMetricsRecorder(recorder); err != nil {
			t.Fatalf("WithMetricsRecorder(): %v", err)
		}
	})

	value, err := reader.reader.Get([]byte("key1"))
	if err != nil {
		t.Fatalf("Get(key1): %v", err)
	}
	if value == nil || !bytes.Equal(*value, []byte("value1")) {
		t.Fatalf("Get(key1): got %v, want value1", value)
	}

	metric := recorder.MetricByNameAndLabels(dbRequestCountMetricName, []slatedb.MetricLabel{
		{Key: "op", Value: "get"},
	})
	if metric == nil {
		t.Fatalf("MetricByNameAndLabels(%q): got nil metric", dbRequestCountMetricName)
	}
	counterValue, ok := metric.Value.(slatedb.MetricValueCounter)
	if !ok {
		t.Fatalf("MetricByNameAndLabels(%q): got %T, want MetricValueCounter", dbRequestCountMetricName, metric.Value)
	}
	if counterValue.Field0 != 1 {
		t.Fatalf("counter %q: got %d, want 1", dbRequestCountMetricName, counterValue.Field0)
	}
}

func TestDbTtl(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, nil)

	key, value := []byte("alpha"), []byte("one")

	putOptions := slatedb.PutOptions{Ttl: slatedb.TtlExpireAtMillis{Field0: 1}}
	writeOptions := slatedb.WriteOptions{Seqnum: 0}
	write, err := handle.db.PutWithOptions(key, value, putOptions, writeOptions)
	if err != nil {
		t.Fatalf("Put(alpha): %v", err)
	}
	write = trackWriteHandle(t, write)
	awaitDurable(t, write)

	readerHandle := openTestReader(t, store, nil)

	type getKeyValue interface {
		GetKeyValue([]byte) (*slatedb.KeyValue, error)
	}

	for _, tc := range []struct {
		name string
		db   getKeyValue
	}{{"db", handle.db}, {"reader", readerHandle.reader}} {
		t.Run(tc.name, func(t *testing.T) {
			kv, err := tc.db.GetKeyValue(key)
			if err != nil {
				t.Fatalf("Get(alpha): %v", err)
			}
			if kv == nil {
				t.Fatalf("Get(alpha): got nil kv")
			}
			if !bytes.Equal(value, kv.Value) {
				t.Fatalf("Get(alpha): got %v, want %v", kv.Value, value)
			}
		})
	}
}

// batchSeedRow describes one row written by seedBatchRows.
type batchSeedRow struct {
	key   string
	value string
	ttl   slatedb.Ttl
}

// batchSeedRows mixes rows with and without a TTL so that both the Some and the
// None case of KeyValue.ExpireTs round trip through NextBatch. Six rows lets a
// batch size of 3 or 6 exercise the exact-multiple case, where the drain loop
// needs one extra call returning an empty slice to detect exhaustion.
var batchSeedRows = []batchSeedRow{
	{key: "batch:01", value: "one", ttl: slatedb.TtlNoExpiry{}},
	{key: "batch:02", value: "two", ttl: slatedb.TtlExpireAfterMillis{Field0: batchSeedTtlMillis}},
	{key: "batch:03", value: "three", ttl: slatedb.TtlNoExpiry{}},
	{key: "batch:04", value: "four", ttl: slatedb.TtlExpireAfterMillis{Field0: batchSeedTtlMillis}},
	{key: "batch:05", value: "five", ttl: slatedb.TtlNoExpiry{}},
	{key: "batch:06", value: "six", ttl: slatedb.TtlExpireAfterMillis{Field0: batchSeedTtlMillis}},
}

// batchSeedTtlMillis is far enough in the future that TTL'd seed rows never
// expire mid-test, while still producing a non-nil ExpireTs.
const batchSeedTtlMillis = 3_600_000

func seedBatchRows(t *testing.T, db *slatedb.Db) {
	t.Helper()

	writeOptions := slatedb.WriteOptions{Seqnum: 0}
	for _, row := range batchSeedRows {
		putOptions := slatedb.PutOptions{Ttl: row.ttl}
		write, err := db.PutWithOptions([]byte(row.key), []byte(row.value), putOptions, writeOptions)
		if err != nil {
			t.Fatalf("PutWithOptions(%q): %v", row.key, err)
		}
		write = trackWriteHandle(t, write)
		awaitDurable(t, write)
	}
}

// scanBatchRows opens a full scan, which covers exactly the seed rows written
// by seedBatchRows. An unbounded range keeps Seek keys unambiguous: they are
// whole keys rather than suffixes relative to a prefix.
func scanBatchRows(t *testing.T, db *slatedb.Db) *slatedb.DbIterator {
	t.Helper()

	iter, err := db.Scan(slatedb.KeyRange{})
	if err != nil {
		t.Fatalf("Scan(): %v", err)
	}
	t.Cleanup(iter.Destroy)
	return iter
}

// drainBatch drains iter with NextBatch(max), applying the documented
// exhaustion rule: a batch shorter than max (including an empty one) ends the
// scan. When the row count is an exact multiple of max this performs one extra
// call that returns an empty slice.
func drainBatch(t *testing.T, iter *slatedb.DbIterator, max uint32) []slatedb.KeyValue {
	t.Helper()

	if max == 0 {
		t.Fatalf("drainBatch requires max > 0; NextBatch(0) never advances")
	}

	var rows []slatedb.KeyValue
	for {
		batch, err := iter.NextBatch(max)
		if err != nil {
			t.Fatalf("NextBatch(%d): %v", max, err)
		}
		rows = append(rows, batch...)
		if len(batch) < int(max) {
			return rows
		}
	}
}

func int64PtrString(value *int64) string {
	if value == nil {
		return "<nil>"
	}
	return fmt.Sprintf("%d", *value)
}

// requireKeyValuesEqual asserts two row slices are identical across every
// KeyValue field, not just key and value.
func requireKeyValuesEqual(t *testing.T, context string, got []slatedb.KeyValue, want []slatedb.KeyValue) {
	t.Helper()

	if len(got) != len(want) {
		t.Fatalf("%s: got %d rows, want %d", context, len(got), len(want))
	}

	for i := range want {
		gotRow, wantRow := got[i], want[i]
		if !bytes.Equal(gotRow.Key, wantRow.Key) {
			t.Fatalf("%s: row %d key: got %q, want %q", context, i, gotRow.Key, wantRow.Key)
		}
		if !bytes.Equal(gotRow.Value, wantRow.Value) {
			t.Fatalf("%s: row %d value: got %q, want %q", context, i, gotRow.Value, wantRow.Value)
		}
		if gotRow.Seq != wantRow.Seq {
			t.Fatalf("%s: row %d seq: got %d, want %d", context, i, gotRow.Seq, wantRow.Seq)
		}
		if gotRow.CreateTs != wantRow.CreateTs {
			t.Fatalf("%s: row %d create_ts: got %d, want %d", context, i, gotRow.CreateTs, wantRow.CreateTs)
		}
		if (gotRow.ExpireTs == nil) != (wantRow.ExpireTs == nil) ||
			(gotRow.ExpireTs != nil && *gotRow.ExpireTs != *wantRow.ExpireTs) {
			t.Fatalf("%s: row %d expire_ts: got %s, want %s",
				context, i, int64PtrString(gotRow.ExpireTs), int64PtrString(wantRow.ExpireTs))
		}
	}
}

func TestDbIteratorNextBatchMatchesNext(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, nil)
	seedBatchRows(t, handle.db)

	// Row-by-row Next() is the oracle every batch size is compared against.
	want := drainIterator(t, scanBatchRows(t, handle.db))
	if len(want) != len(batchSeedRows) {
		t.Fatalf("oracle drain: got %d rows, want %d", len(want), len(batchSeedRows))
	}

	// Guard against the differential assertion going vacuous on expire_ts: the
	// seed set must actually produce both Some and None.
	var withTTL, withoutTTL int
	for _, row := range want {
		if row.ExpireTs != nil {
			withTTL++
		} else {
			withoutTTL++
		}
	}
	if withTTL == 0 || withoutTTL == 0 {
		t.Fatalf("seed rows must cover both expire_ts states: with=%d without=%d", withTTL, withoutTTL)
	}

	// 3 and 6 divide the row count exactly; 4, 5 and 7 leave a short final
	// batch; 1 must behave exactly like repeated Next(); 1000 exceeds the row
	// count entirely.
	for _, max := range []uint32{1, 2, 3, 4, 5, 6, 7, 1000} {
		t.Run(fmt.Sprintf("max=%d", max), func(t *testing.T) {
			got := drainBatch(t, scanBatchRows(t, handle.db), max)
			requireKeyValuesEqual(t, fmt.Sprintf("NextBatch(%d) drain", max), got, want)
		})
	}
}

func TestDbIteratorNextBatchLargerThanRowCount(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, nil)
	seedBatchRows(t, handle.db)

	want := drainIterator(t, scanBatchRows(t, handle.db))

	iter := scanBatchRows(t, handle.db)
	first, err := iter.NextBatch(1000)
	if err != nil {
		t.Fatalf("NextBatch(1000): %v", err)
	}
	requireKeyValuesEqual(t, "single oversized NextBatch", first, want)

	second, err := iter.NextBatch(1000)
	if err != nil {
		t.Fatalf("NextBatch(1000) after exhaustion: %v", err)
	}
	if len(second) != 0 {
		t.Fatalf("NextBatch(1000) after exhaustion: got %d rows, want 0", len(second))
	}
}

func TestDbIteratorNextBatchEmptyRange(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, nil)
	seedBatchRows(t, handle.db)

	// A range that starts past every seeded key.
	iter, err := handle.db.Scan(slatedb.KeyRange{
		Start:          bytesPtr([]byte("zzz:")),
		StartInclusive: true,
	})
	if err != nil {
		t.Fatalf("Scan(empty range): %v", err)
	}
	t.Cleanup(iter.Destroy)

	batch, err := iter.NextBatch(16)
	if err != nil {
		t.Fatalf("NextBatch(16) on empty range: %v", err)
	}
	if len(batch) != 0 {
		t.Fatalf("NextBatch(16) on empty range: got %d rows, want 0", len(batch))
	}
}

func TestDbIteratorNextBatchZeroMaxDoesNotAdvance(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, nil)
	seedBatchRows(t, handle.db)

	want := drainIterator(t, scanBatchRows(t, handle.db))

	iter := scanBatchRows(t, handle.db)
	for i := 0; i < 3; i++ {
		batch, err := iter.NextBatch(0)
		if err != nil {
			t.Fatalf("NextBatch(0) call %d: %v", i, err)
		}
		if len(batch) != 0 {
			t.Fatalf("NextBatch(0) call %d: got %d rows, want 0", i, len(batch))
		}
	}

	// The zero-max calls must not have consumed anything.
	got, err := iter.NextBatch(1000)
	if err != nil {
		t.Fatalf("NextBatch(1000) after NextBatch(0): %v", err)
	}
	requireKeyValuesEqual(t, "NextBatch(1000) after NextBatch(0)", got, want)
}

func TestDbIteratorNextBatchAfterSeek(t *testing.T) {
	store := newMemoryStore(t)
	handle := openTestDB(t, store, nil)
	seedBatchRows(t, handle.db)

	seekKey := []byte("batch:04")

	oracle := scanBatchRows(t, handle.db)
	if err := oracle.Seek(seekKey); err != nil {
		t.Fatalf("Seek(%q) on oracle iterator: %v", seekKey, err)
	}
	want := drainIterator(t, oracle)
	if len(want) != 3 {
		t.Fatalf("oracle drain after seek: got %d rows, want 3", len(want))
	}

	t.Run("seek then batch drain", func(t *testing.T) {
		iter := scanBatchRows(t, handle.db)
		if err := iter.Seek(seekKey); err != nil {
			t.Fatalf("Seek(%q): %v", seekKey, err)
		}
		requireKeyValuesEqual(t, "NextBatch(2) after seek", drainBatch(t, iter, 2), want)
	})

	t.Run("seek mid batch drain", func(t *testing.T) {
		iter := scanBatchRows(t, handle.db)
		if _, err := iter.NextBatch(2); err != nil {
			t.Fatalf("NextBatch(2) before seek: %v", err)
		}
		if err := iter.Seek(seekKey); err != nil {
			t.Fatalf("Seek(%q) mid-drain: %v", seekKey, err)
		}
		requireKeyValuesEqual(t, "NextBatch(2) after mid-drain seek", drainBatch(t, iter, 2), want)
	})
}

// benchScanRows is the number of rows each scan benchmark drains.
const benchScanRows = 1000

func openBenchDB(b *testing.B) *slatedb.Db {
	b.Helper()

	store, err := slatedb.ObjectStoreResolve("memory:///")
	if err != nil {
		b.Fatalf("ObjectStoreResolve(memory:///): %v", err)
	}
	b.Cleanup(store.Destroy)

	builder := slatedb.NewDbBuilder(testDBPath, store)
	defer builder.Destroy()

	db, err := builder.Build()
	if err != nil {
		b.Fatalf("Build(): %v", err)
	}
	b.Cleanup(func() {
		if err := db.Shutdown(); err != nil {
			b.Errorf("Shutdown(): %v", err)
		}
		db.Destroy()
	})

	writeOptions := slatedb.WriteOptions{Seqnum: 0}
	putOptions := slatedb.PutOptions{Ttl: slatedb.TtlDefault{}}
	for i := 0; i < benchScanRows; i++ {
		key := []byte(fmt.Sprintf("bench:%06d", i))
		value := []byte(fmt.Sprintf("value-%06d", i))
		if _, err := db.PutWithOptions(key, value, putOptions, writeOptions); err != nil {
			b.Fatalf("PutWithOptions(%q): %v", key, err)
		}
	}
	if err := db.Flush(); err != nil {
		b.Fatalf("Flush(): %v", err)
	}

	return db
}

func benchScanIterator(b *testing.B, db *slatedb.Db) *slatedb.DbIterator {
	b.Helper()

	iter, err := db.Scan(slatedb.KeyRange{})
	if err != nil {
		b.Fatalf("Scan(): %v", err)
	}
	return iter
}

// BenchmarkScanNext measures the row-at-a-time drain: one async FFI call, and
// the RustBuffer decode that comes with it, per row.
func BenchmarkScanNext(b *testing.B) {
	db := openBenchDB(b)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		iter := benchScanIterator(b, db)
		rows := 0
		for {
			row, err := iter.Next()
			if err != nil {
				b.Fatalf("Next(): %v", err)
			}
			if row == nil {
				break
			}
			rows++
		}
		iter.Destroy()
		if rows != benchScanRows {
			b.Fatalf("drained %d rows, want %d", rows, benchScanRows)
		}
	}
}

// BenchmarkScanNextBatch measures the same drain amortized over batches, which
// is the point of NextBatch: the per-call cost is paid once per batch instead
// of once per row.
func BenchmarkScanNextBatch(b *testing.B) {
	db := openBenchDB(b)

	for _, max := range []uint32{16, 64, 256, 1024} {
		b.Run(fmt.Sprintf("max=%d", max), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				iter := benchScanIterator(b, db)
				rows := 0
				for {
					batch, err := iter.NextBatch(max)
					if err != nil {
						b.Fatalf("NextBatch(%d): %v", max, err)
					}
					rows += len(batch)
					if len(batch) < int(max) {
						break
					}
				}
				iter.Destroy()
				if rows != benchScanRows {
					b.Fatalf("drained %d rows, want %d", rows, benchScanRows)
				}
			}
		})
	}
}
