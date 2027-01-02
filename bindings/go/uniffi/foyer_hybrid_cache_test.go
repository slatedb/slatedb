package slatedb_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	slatedb "slatedb.io/slatedb-go/uniffi"
)

func hybridCacheOptions(diskPath string) slatedb.FoyerHybridCacheOptions {
	return slatedb.FoyerHybridCacheOptions{
		DiskPath:       diskPath,
		MemoryCapacity: 8 << 20,
		DiskCapacity:   64 << 20,
		WritePolicy:    slatedb.FoyerWritePolicyOnEviction,
	}
}

func openHybridCacheDB(t *testing.T, store *slatedb.ObjectStore, path string, cacheDir string) (*slatedb.Db, *slatedb.DbCache) {
	t.Helper()

	cache, err := slatedb.DbCacheNewFoyerHybridCache(hybridCacheOptions(cacheDir))
	if err != nil {
		t.Fatalf("NewFoyerHybridCache: %v", err)
	}
	t.Cleanup(cache.Destroy)

	builder := slatedb.NewDbBuilder(path, store)
	defer builder.Destroy()
	if err := builder.WithDbCache(cache, 1); err != nil {
		t.Fatalf("WithDbCache(): %v", err)
	}
	db, err := builder.Build()
	if err != nil {
		t.Fatalf("Build(): %v", err)
	}
	t.Cleanup(db.Destroy)
	return db, cache
}

func requireHybridCacheValue(t *testing.T, db *slatedb.Db) {
	t.Helper()

	value, err := db.Get([]byte("key"))
	if err != nil {
		t.Fatalf("Get(key): %v", err)
	}
	if value == nil || !bytes.Equal(*value, []byte("value")) {
		t.Fatalf("Get(key): got %v, want %q", value, "value")
	}
}

func TestFoyerHybridCacheServesReadsFromDiskAfterReopen(t *testing.T) {
	cacheDir := t.TempDir()
	store, path := newLocalStore(t)

	db, cache := openHybridCacheDB(t, store, path, cacheDir)
	if _, err := db.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatalf("Put(key): %v", err)
	}
	if err := db.FlushWithOptions(slatedb.FlushOptions{FlushType: slatedb.FlushTypeMemTable}); err != nil {
		t.Fatalf("FlushWithOptions(MemTable): %v", err)
	}
	requireHybridCacheValue(t, db)
	if err := db.Shutdown(); err != nil {
		t.Fatalf("Shutdown(): %v", err)
	}
	if err := cache.Shutdown(); err != nil {
		t.Fatalf("DbCache.Shutdown(): %v", err)
	}

	// Without the SSTs, only the disk tier can serve the read.
	ssts, err := filepath.Glob(filepath.Join("/", path, "compacted", "*.sst"))
	if err != nil || len(ssts) == 0 {
		t.Fatalf("Glob(*.sst): got %v, %v", ssts, err)
	}
	for _, sst := range ssts {
		if err := os.Remove(sst); err != nil {
			t.Fatalf("Remove(%s): %v", sst, err)
		}
	}

	db, cache = openHybridCacheDB(t, store, path, cacheDir)
	requireHybridCacheValue(t, db)
	if err := db.Shutdown(); err != nil {
		t.Fatalf("Shutdown(): %v", err)
	}
	if err := cache.Shutdown(); err != nil {
		t.Fatalf("DbCache.Shutdown(): %v", err)
	}
}

func TestFoyerHybridCacheRejectsSmallDisk(t *testing.T) {
	options := hybridCacheOptions(t.TempDir())
	options.DiskCapacity--

	cache, err := slatedb.DbCacheNewFoyerHybridCache(options)
	if err == nil {
		cache.Destroy()
	}
	if !errors.Is(err, slatedb.ErrErrorInvalid) {
		t.Fatalf("NewFoyerHybridCache: got %v, want an invalid error", err)
	}
}
