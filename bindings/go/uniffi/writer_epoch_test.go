package slatedb_test

import (
	"errors"
	"sync"
	"testing"

	slatedb "slatedb.io/slatedb-go/uniffi"
)

func epochBuilder(t *testing.T, store *slatedb.ObjectStore, claim slatedb.EpochClaim) *slatedb.DbBuilder {
	t.Helper()
	b := slatedb.NewDbBuilder(testDBPath, store)
	t.Cleanup(b.Destroy)
	if err := b.WithEpochClaim(claim); err != nil {
		t.Fatalf("WithEpochClaim(%v): %v", claim, err)
	}
	return b
}

type openResult struct {
	db  *slatedb.Db
	err error
}

func tryOpen(t *testing.T, b *slatedb.DbBuilder) openResult {
	t.Helper()
	db, err := b.Build()
	if db != nil {
		t.Cleanup(func() {
			defer db.Destroy()
			if err := db.Shutdown(); err != nil {
				t.Errorf("Shutdown(): %v", err)
			}
		})
	}
	return openResult{db, err}
}

func (r openResult) requireFenced(t *testing.T) {
	t.Helper()
	var closed *slatedb.ErrorClosed
	if r.db != nil || !errors.As(r.err, &closed) || closed.Reason != slatedb.CloseReasonFenced {
		t.Fatalf("Build(): got (%v, %v), want nil database and a fencing error", r.db, r.err)
	}
}

func TestDbBuilderEpochClaim(t *testing.T) {
	store := newMemoryStore(t)
	delayed := epochBuilder(t, store, slatedb.EpochClaimExpectCurrent{Epoch: 0})
	winner := openTestDB(t, store, func(t *testing.T, b *slatedb.DbBuilder) {
		if err := b.WithEpochClaim(slatedb.EpochClaimAssignIfGreater{Epoch: 7}); err != nil {
			t.Fatal(err)
		}
	})

	tryOpen(t, delayed).requireFenced(t)
	for _, claim := range []slatedb.EpochClaim{
		slatedb.EpochClaimAssignIfGreater{Epoch: 6},
		slatedb.EpochClaimAssignIfGreater{Epoch: 7},
		slatedb.EpochClaimExpectCurrent{Epoch: 8},
	} {
		tryOpen(t, epochBuilder(t, store, claim)).requireFenced(t)
	}

	// A rejected claim must leave the current writer able to commit.
	key := []byte("key")
	write, err := winner.db.Put(key, []byte("value"))
	if err != nil {
		t.Fatal(err)
	}
	awaitDurable(t, trackWriteHandle(t, write))
	if err := winner.db.Shutdown(); err != nil {
		t.Fatal(err)
	}
	winner.open = false

	next := tryOpen(t, epochBuilder(t, store, slatedb.EpochClaimExpectCurrent{Epoch: 7}))
	if next.err != nil {
		t.Fatal(next.err)
	}
	value, err := next.db.Get(key)
	if err != nil || value == nil || string(*value) != "value" {
		t.Fatalf("Get after reopen: missing or incorrect value, error %v", err)
	}
}

func TestDbBuilderCompetingEpochClaims(t *testing.T) {
	store := newMemoryStore(t)
	seed := openTestDB(t, store, func(t *testing.T, b *slatedb.DbBuilder) {
		if err := b.WithEpochClaim(slatedb.EpochClaimIncrement{}); err != nil {
			t.Fatal(err)
		}
	})
	if err := seed.db.Shutdown(); err != nil {
		t.Fatal(err)
	}
	seed.open = false

	// Both writers expect the same epoch on an existing database.
	var results [2]openResult
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range results {
		b := epochBuilder(t, store, slatedb.EpochClaimExpectCurrent{Epoch: 1})
		wg.Go(func() {
			<-start
			results[i] = tryOpen(t, b)
		})
	}
	close(start)
	wg.Wait()

	winner, loser := results[0], results[1]
	if winner.err != nil {
		winner, loser = loser, winner
	}
	if winner.err != nil {
		t.Fatalf("both claims failed: %v, %v", winner.err, loser.err)
	}
	loser.requireFenced(t)
	write, err := winner.db.Put([]byte("key"), []byte("value"))
	if err != nil {
		t.Fatal(err)
	}
	awaitDurable(t, trackWriteHandle(t, write))
	manifest, err := openTestAdmin(t, store, nil).ReadManifest(nil)
	if err != nil || manifest == nil || manifest.WriterEpoch != 2 {
		t.Fatalf("ReadManifest(): got (%v, %v), want writer epoch 2", manifest, err)
	}
}
