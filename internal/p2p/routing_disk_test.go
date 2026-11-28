package p2p

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deepinthebuild/bushel/internal/cas"
	ds "github.com/ipfs/go-datastore"
	dsq "github.com/ipfs/go-datastore/query"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"pgregory.net/rapid"
)

func diskTimestamp(t time.Time) []byte {
	var b [binary.MaxVarintLen64]byte
	n := binary.PutVarint(b[:], t.UnixNano())
	return b[:n]
}

type cancelAfterChecks struct {
	context.Context
	cancel context.CancelFunc
	checks atomic.Int32
}

func (c *cancelAfterChecks) Err() error {
	if c.checks.Add(1) == 20 {
		c.cancel()
	}
	return c.Context.Err()
}

func TestDiskRoutingRestartResolvesAddresslessProvider(t *testing.T) {
	ctx := testContext(t)
	owner, source := routingNode(t)
	locator, _ := routingNode(t)
	requester, destination := routingNode(t)
	data := []byte("persisted provider ID with a separately routable address")
	digest := cas.Sum(data)
	if err := source.Put(ctx, digest, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	store, err := cas.NewStore(t.TempDir(), 64<<20, testBackend())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	key, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "routing.sqlite")
	newBridge := func() *Node {
		t.Helper()
		n, err := newNode(ctx, Config{Store: store, PrivateKey: key, RoutingPath: path, Listen: []string{"/ip4/127.0.0.1/tcp/0"}, MaxPeers: 16, RequestTimeout: 3 * time.Second, disableRoutingRefresh: true}, loopbackRoutingAddresses)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	bridge := newBridge()
	content, err := blobProviderCID(digest)
	if err != nil {
		t.Fatal(err)
	}
	if err := bridge.overlay.ProviderStore().AddProvider(ctx, content.Hash(), peerInfo(owner)); err != nil {
		t.Fatal(err)
	}
	if err := bridge.Close(); err != nil {
		t.Fatal(err)
	}
	bridge = newBridge()
	defer bridge.Close()
	infos, err := bridge.overlay.ProviderStore().GetProviders(ctx, content.Hash())
	if err != nil || len(infos) != 1 || infos[0].ID != owner.ID() || len(infos[0].Addrs) != 0 {
		t.Fatalf("restart provider: %+v %v", infos, err)
	}
	if err := requester.Connect(ctx, peerInfo(bridge)); err != nil {
		t.Fatal(err)
	}
	awaitRouting(t, func() bool { return requester.overlay.RoutingTable().Find(bridge.ID()) == bridge.ID() })
	var referred peer.AddrInfo
	probeCtx, stopProbe := context.WithCancel(ctx)
	for candidate := range requester.overlay.FindProvidersAsync(probeCtx, content, 16) {
		if candidate.ID == owner.ID() && len(candidate.Addrs) == 0 {
			referred = candidate
			break
		}
	}
	stopProbe()
	if referred.ID == "" {
		t.Fatal("overlay did not return the addressless persisted provider")
	}
	if err := owner.Connect(ctx, peerInfo(locator)); err != nil {
		t.Fatal(err)
	}
	if err := bridge.Connect(ctx, peerInfo(locator)); err != nil {
		t.Fatal(err)
	}
	if err := requester.Connect(ctx, peerInfo(locator)); err != nil {
		t.Fatal(err)
	}
	awaitRouting(t, func() bool {
		return requester.overlay.RoutingTable().Find(locator.ID()) == locator.ID() && locator.overlay.RoutingTable().Find(owner.ID()) == owner.ID()
	})
	requester.host.Peerstore().ClearAddrs(owner.ID())
	// Preserve the exact addressless referral obtained over the real DHT so
	// later provider responses cannot supply an address before FindPeer runs.
	requester.blobRouter = &routingSpy{providers: []peer.AddrInfo{referred}}
	if err := requester.Fetch(ctx, digest); err != nil {
		t.Fatal(err)
	}
	if ok, err := destination.Has(ctx, digest); err != nil || !ok {
		t.Fatalf("routed download not retained: %v %v", ok, err)
	}
}

func TestDiskRoutingSaturationRestartUsesMembershipFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	stale, _ := routingNode(t)
	healthy, source := routingNode(t)
	data := []byte("direct fallback after persistent index saturation")
	digest := cas.Sum(data)
	if err := source.Put(ctx, digest, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	store, err := cas.NewStore(t.TempDir(), 64<<20, testBackend())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	key, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "routing.sqlite")
	newDestination := func() *Node {
		t.Helper()
		n, err := newNode(ctx, Config{Store: store, PrivateKey: key, RoutingPath: path, RoutingRecords: 64, RoutingRecordsPerPeer: 64, Listen: []string{"/ip4/127.0.0.1/tcp/0"}, MaxPeers: 16, RequestTimeout: 3 * time.Second, disableRoutingRefresh: true}, loopbackRoutingAddresses)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	destination := newDestination()
	for i := range 65 {
		if err := destination.providerData.Put(ctx, capacityKey(i, 0), diskTimestamp(time.Now())); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := destination.providerData.Has(ctx, capacityKey(0, 0)); err != nil || ok {
		t.Fatalf("saturation did not evict old hint: %v %v", ok, err)
	}
	if err := destination.Close(); err != nil {
		t.Fatal(err)
	}
	destination = newDestination()
	defer destination.Close()
	if ok, err := destination.providerData.Has(ctx, capacityKey(0, 0)); err != nil || ok {
		t.Fatalf("evicted hint returned after restart: %v %v", ok, err)
	}
	connectFallbackPeer(t, ctx, destination, stale)
	connectFallbackPeer(t, ctx, destination, healthy)
	rememberFallbackView(t, destination, stale.ID(), fallbackView(t, []cas.Digest{digest}))
	rememberFallbackView(t, destination, healthy.ID(), fallbackView(t, nil))
	if err := destination.Fetch(ctx, digest); err != nil {
		t.Fatal(err)
	}
	requireLocalFallbackBytes(t, ctx, store, data)
}

func TestPropertyDiskRoutingHistory(t *testing.T) {
	root := t.TempDir()
	rapid.Check(t, func(t *rapid.T) {
		limits := testRoutingLimits()
		limits.MaxRecords, limits.MaxKeysPerProvider, limits.MaxProvidersPerKey = 8, 4, 3
		dir, err := os.MkdirTemp(root, "history-")
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "routing.sqlite")
		s, err := openDiskRoutingStore(path, limits)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		var model []routingModelRecord
		value := diskTimestamp(time.Now())
		for _, action := range rapid.SliceOfN(rapid.Byte(), 1, 80).Draw(t, "actions") {
			key := fmt.Sprintf("/providers/G%d/P%d", (action/4)%8, (action/32)%8)
			switch action % 8 {
			case 0:
				if err := s.Delete(context.Background(), ds.NewKey(key)); err != nil {
					t.Fatal(err)
				}
				model = slices.DeleteFunc(model, func(r routingModelRecord) bool { return r.key == key })
			case 1:
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				s, err = openDiskRoutingStore(path, limits)
				if err != nil {
					t.Fatal(err)
				}
			default:
				if err := s.Put(context.Background(), ds.NewKey(key), value); err != nil {
					t.Fatal(err)
				}
				model = modelRoutingPut(model, key, value, limits)
			}
			result, err := s.Query(context.Background(), dsq.Query{})
			if err != nil {
				t.Fatal(err)
			}
			entries, err := result.Rest()
			if err != nil {
				t.Fatal(err)
			}
			if err := result.Close(); err != nil {
				t.Fatal(err)
			}
			if len(entries) != len(model) {
				t.Fatalf("got %d entries, want %d", len(entries), len(model))
			}
			for i := range entries {
				if entries[i].Key != model[i].key || string(entries[i].Value) != string(model[i].value) {
					t.Fatalf("entry %d differs", i)
				}
			}
		}
	})
}

func FuzzDiskRoutingHistory(f *testing.F) {
	f.Add([]byte{1, 9, 17, 25, 33, 41, 49, 57, 0, 8})
	f.Fuzz(func(t *testing.T, actions []byte) {
		if len(actions) > 64 {
			t.Skip()
		}
		limits := testRoutingLimits()
		limits.MaxRecords, limits.MaxKeysPerProvider, limits.MaxProvidersPerKey = 8, 4, 3
		path := filepath.Join(t.TempDir(), "routing.sqlite")
		s, err := openDiskRoutingStore(path, limits)
		if err != nil {
			t.Fatal(err)
		}
		// Fuzz state transitions without per-operation fsync; dedicated crash
		// tests exercise the production durability settings separately.
		fast := func() {
			if _, err := s.conn.ExecContext(t.Context(), "PRAGMA synchronous=OFF"); err != nil {
				t.Fatal(err)
			}
		}
		fast()
		defer func() { _ = s.Close() }()
		var model []routingModelRecord
		value := diskTimestamp(time.Now())
		for _, action := range actions {
			key := fmt.Sprintf("/providers/G%d/P%d", (action/4)%8, (action/32)%8)
			switch action % 8 {
			case 0:
				if err := s.Delete(t.Context(), ds.NewKey(key)); err != nil {
					t.Fatal(err)
				}
				model = slices.DeleteFunc(model, func(r routingModelRecord) bool { return r.key == key })
			case 1:
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				s, err = openDiskRoutingStore(path, limits)
				if err != nil {
					t.Fatal(err)
				}
				fast()
			default:
				if err := s.Put(t.Context(), ds.NewKey(key), value); err != nil {
					t.Fatal(err)
				}
				model = modelRoutingPut(model, key, value, limits)
			}
			entries := routingEntries(t, s, dsq.Query{})
			if len(entries) != len(model) {
				t.Fatalf("got %d entries, want %d", len(entries), len(model))
			}
			for i := range entries {
				if entries[i].Key != model[i].key || !bytes.Equal(entries[i].Value, model[i].value) {
					t.Fatalf("entry %d differs", i)
				}
			}
		}
	})
}

func TestDiskRoutingRestartFairnessAndExpiry(t *testing.T) {
	limits := testRoutingLimits()
	limits.MaxRecords, limits.MaxKeysPerProvider, limits.MaxProvidersPerKey = 4, 3, 2
	path := filepath.Join(t.TempDir(), "routing.sqlite")
	s, err := openDiskRoutingStore(path, limits)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	now := time.Now()
	put := func(key string, at time.Time) {
		t.Helper()
		if err := s.Put(ctx, ds.NewKey(key), diskTimestamp(at)); err != nil {
			t.Fatal(err)
		}
	}
	put("/providers/A/p1", now.Add(-25*time.Hour))
	put("/providers/B/p1", now)
	put("/providers/C/p1", now)
	put("/providers/D/p1", now) // evicts oldest from p1
	put("/providers/D/p2", now)
	put("/providers/D/p3", now) // evicts p1 from D
	if ok, err := s.Has(ctx, ds.NewKey("/providers/D/p1")); err != nil || ok {
		t.Fatalf("group fairness: %v %v", ok, err)
	}
	put("/providers/old/p4", now.Add(-25*time.Hour))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = openDiskRoutingStore(path, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if ok, err := s.Has(ctx, ds.NewKey("/providers/D/p3")); err != nil || !ok {
		t.Fatalf("restart lost record: %v %v", ok, err)
	}
	if err := s.sweepDisk(ctx, now); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.Has(ctx, ds.NewKey("/providers/old/p4")); err != nil || ok {
		t.Fatalf("expired record: %v %v", ok, err)
	}
	if ok, err := s.Has(ctx, ds.NewKey("/providers/D/p3")); err != nil || !ok {
		t.Fatalf("fresh record: %v %v", ok, err)
	}
}

func TestDiskRoutingBatchAtomicAndSnapshot(t *testing.T) {
	s, err := openDiskRoutingStore(filepath.Join(t.TempDir(), "routing.sqlite"), testRoutingLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := t.Context()
	key := ds.NewKey("/providers/A/p1")
	old, updated := diskTimestamp(time.Now().Add(-time.Hour)), diskTimestamp(time.Now())
	if err := s.Put(ctx, key, old); err != nil {
		t.Fatal(err)
	}
	result, err := s.Query(ctx, dsq.Query{Prefix: "/providers/A"})
	if err != nil {
		t.Fatal(err)
	}
	defer result.Close()
	batch, err := s.Batch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := batch.Put(ctx, key, updated); err != nil {
		t.Fatal(err)
	}
	if err := batch.Put(ctx, ds.NewKey("/providers/B/p2"), []byte{0xff}); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(ctx); !errors.Is(err, errRoutingInvalid) {
		t.Fatalf("invalid batch: %v", err)
	}
	got, err := s.Get(ctx, key)
	if err != nil || string(got) != string(old) {
		t.Fatalf("partial batch: %v %v", got, err)
	}
	if err := s.Put(ctx, key, updated); err != nil {
		t.Fatal(err)
	}
	entry, ok := result.NextSync()
	if !ok || entry.Error != nil || string(entry.Value) != string(old) {
		t.Fatalf("snapshot changed: %+v", entry)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := s.Put(cancelled, key, old); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled put: %v", err)
	}
	batch, err = s.Batch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		if err := batch.Put(ctx, capacityKey(i, 0), updated); err != nil {
			t.Fatal(err)
		}
	}
	base, stop := context.WithCancel(ctx)
	defer stop()
	during := &cancelAfterChecks{Context: base, cancel: stop}
	if err := batch.Commit(during); !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-batch cancellation: %v", err)
	}
	if ok, err := s.Has(ctx, capacityKey(0, 0)); err != nil || ok {
		t.Fatalf("cancelled batch leaked state: %v %v", ok, err)
	}
	if err := s.Put(ctx, key, old); err != nil {
		t.Fatalf("store unusable after cancellation: %v", err)
	}
}

func TestDiskRoutingUTF8Accounting(t *testing.T) {
	limits := testRoutingLimits()
	limits.MaxKeyBytes, limits.MaxValueBytes, limits.MaxBytes = 64, 16, 80
	path := filepath.Join(t.TempDir(), "routing.sqlite")
	s, err := openDiskRoutingStore(path, limits)
	if err != nil {
		t.Fatal(err)
	}
	key := ds.NewKey("/providers/été/雪")
	value := diskTimestamp(time.Now())
	for range 2 {
		if err := s.Put(t.Context(), key, value); err != nil {
			t.Fatal(err)
		}
		if s.bytes != len(key.String())+len(value) {
			t.Fatalf("payload bytes %d", s.bytes)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = openDiskRoutingStore(path, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.bytes != len(key.String())+len(value) {
		t.Fatalf("reopened payload bytes %d", s.bytes)
	}
	if err := s.Delete(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if s.bytes != 0 {
		t.Fatalf("deleted payload bytes %d", s.bytes)
	}
}

func TestDiskRoutingRenewalEvictsForPayloadGrowth(t *testing.T) {
	limits := testRoutingLimits()
	limits.MaxKeyBytes, limits.MaxValueBytes, limits.MaxBytes = 32, 16, 48
	s, err := openDiskRoutingStore(filepath.Join(t.TempDir(), "routing.sqlite"), limits)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := t.Context()
	keys := []ds.Key{ds.NewKey("/providers/A/p1"), ds.NewKey("/providers/B/p1"), ds.NewKey("/providers/C/p1")}
	for _, key := range keys {
		if err := s.Put(ctx, key, diskTimestamp(time.Unix(0, 1))); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Put(ctx, keys[0], diskTimestamp(time.Now())); err != nil {
		t.Fatal(err)
	}
	for i, key := range keys {
		found, err := s.Has(ctx, key)
		if err != nil || found != (i != 1) {
			t.Fatalf("record %d: found=%v err=%v", i, found, err)
		}
	}
}

func TestDiskRoutingSnapshotBounds(t *testing.T) {
	limits := testRoutingLimits()
	limits.MaxRecords = routingSnapshotRecords + 1
	limits.MaxKeysPerProvider = limits.MaxRecords
	limits.MaxBytes = limits.MaxRecords * 256
	s, err := openDiskRoutingStore(filepath.Join(t.TempDir(), "routing.sqlite"), limits)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := t.Context()
	value := diskTimestamp(time.Now())
	for offset := 0; offset < limits.MaxRecords; offset += limits.MaxBatchRecords {
		batch, err := s.Batch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for i := offset; i < min(offset+limits.MaxBatchRecords, limits.MaxRecords); i++ {
			if err := batch.Put(ctx, capacityKey(i, 0), value); err != nil {
				t.Fatal(err)
			}
		}
		if err := batch.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if result, err := s.Query(ctx, dsq.Query{}); !errors.Is(err, errRoutingLimit) {
		if result != nil {
			_ = result.Close()
		}
		t.Fatalf("oversized snapshot: %v", err)
	}
	window, err := s.Query(ctx, dsq.Query{Offset: routingSnapshotRecords, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	windowEntries, err := window.Rest()
	if err != nil || len(windowEntries) != 1 || windowEntries[0].Key != capacityKey(routingSnapshotRecords, 0).String() {
		t.Fatalf("bounded query window: %+v %v", windowEntries, err)
	}
	if err := window.Close(); err != nil {
		t.Fatal(err)
	}
	key := capacityKey(0, 0).String()
	prefix := key[:strings.LastIndexByte(key, '/')]
	var results []dsq.Results
	for range limits.MaxSnapshots {
		result, err := s.Query(ctx, dsq.Query{Prefix: prefix})
		if err != nil {
			t.Fatal(err)
		}
		results = append(results, result)
	}
	if result, err := s.Query(ctx, dsq.Query{Prefix: prefix}); !errors.Is(err, errRoutingLimit) {
		if result != nil {
			_ = result.Close()
		}
		t.Fatalf("snapshot admission: %v", err)
	}
	for _, result := range results {
		if err := result.Close(); err != nil {
			t.Fatal(err)
		}
	}
	result, err := s.Query(ctx, dsq.Query{Prefix: prefix})
	if err != nil {
		t.Fatalf("closed snapshots did not release admission: %v", err)
	}
	_ = result.Close()
}

func TestDiskRoutingRejectsCorruptRecordsAndSequence(t *testing.T) {
	for _, field := range []string{"key", "value"} {
		t.Run(field, func(t *testing.T) {
			s, err := openDiskRoutingStore(filepath.Join(t.TempDir(), "routing.sqlite"), testRoutingLimits())
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			key := ds.NewKey("/providers/A/p1")
			if err := s.Put(t.Context(), key, diskTimestamp(time.Now())); err != nil {
				t.Fatal(err)
			}
			if field == "key" {
				_, err = s.conn.ExecContext(t.Context(), `UPDATE records SET key=? WHERE key=?`, strings.Repeat("x", 8192), key.String())
			} else {
				_, err = s.conn.ExecContext(t.Context(), `UPDATE records SET value=zeroblob(8192) WHERE key=?`, key.String())
			}
			if err != nil {
				t.Fatal(err)
			}
			result, err := s.Query(t.Context(), dsq.Query{Prefix: "/providers/A"})
			if err == nil {
				_ = result.Close()
				t.Fatal("corrupt record returned as a valid snapshot")
			}
			if field == "value" {
				if _, err := s.Get(t.Context(), key); err == nil {
					t.Fatal("oversized value accepted")
				}
			}
			if err := s.sweepDisk(t.Context(), time.Now().Add(25*time.Hour)); err == nil {
				t.Fatal("expiry silently discarded corrupt record")
			}
		})
	}
	path := filepath.Join(t.TempDir(), "sequence.sqlite")
	s, err := openDiskRoutingStore(path, testRoutingLimits())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.conn.ExecContext(t.Context(), `UPDATE meta SET seq=9223372036854775807 WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(t.Context(), ds.NewKey("/providers/A/p1"), diskTimestamp(time.Now())); err == nil {
		t.Fatal("sequence overflow accepted")
	}
	if _, err := s.conn.ExecContext(t.Context(), `UPDATE meta SET seq=1.5 WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if reopened, err := openDiskRoutingStore(path, testRoutingLimits()); err == nil {
		_ = reopened.Close()
		t.Fatal("corrupt sequence accepted")
	}
}

func TestDiskRoutingRejectsWrongPageSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wrong-page.sqlite")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{"PRAGMA page_size=8192", "CREATE TABLE fixture (n INTEGER)"} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if s, err := openDiskRoutingStore(path, testRoutingLimits()); err == nil {
		_ = s.Close()
		t.Fatal("unexpected page size accepted")
	}
}

func TestDiskRoutingExclusiveOwner(t *testing.T) {
	path := filepath.Join(t.TempDir(), "routing.sqlite")
	first, err := openDiskRoutingStore(path, testRoutingLimits())
	if err != nil {
		t.Fatal(err)
	}
	if second, err := openDiskRoutingStore(path, testRoutingLimits()); err == nil {
		_ = second.Close()
		t.Fatal("a second store opened the same database")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := openDiskRoutingStore(path, testRoutingLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDiskRoutingRejectsOversizedFilesBeforeOpen(t *testing.T) {
	limits := testRoutingLimits()
	limits.MaxRecords = 64
	pages := routingDatabasePages(limits.MaxRecords)
	for _, tc := range []struct {
		suffix string
		size   int64
	}{
		{"", pages*4096 + 1}, {"-journal", pages*(4096+8) + 65536 + 1},
	} {
		t.Run(tc.suffix, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "routing.sqlite")
			file, err := os.Create(path + tc.suffix)
			if err != nil {
				t.Fatal(err)
			}
			if err := file.Truncate(tc.size); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(); err != nil {
				t.Fatal(err)
			}
			if s, err := openDiskRoutingStore(path, limits); err == nil {
				_ = s.Close()
				t.Fatal("oversized file accepted")
			}
		})
	}
	path := filepath.Join(t.TempDir(), "missing.sqlite")
	if err := os.WriteFile(path+"-journal", []byte("orphan"), 0600); err != nil {
		t.Fatal(err)
	}
	if s, err := openDiskRoutingStore(path, limits); err == nil {
		_ = s.Close()
		t.Fatal("orphan journal accepted")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("created database beside orphan journal: %v", err)
	}
}

func TestDiskRoutingPagePressureEvictsAtomically(t *testing.T) {
	limits := testRoutingLimits()
	limits.MaxRecords, limits.MaxKeysPerProvider = 512, 512
	limits.MaxBatchRecords = 8
	s, err := openDiskRoutingStore(filepath.Join(t.TempDir(), "routing.sqlite"), limits)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := t.Context()
	var pages int
	if err := s.conn.QueryRowContext(ctx, `PRAGMA page_count`).Scan(&pages); err != nil {
		t.Fatal(err)
	}
	if _, err := s.conn.ExecContext(ctx, fmt.Sprintf(`PRAGMA max_page_count=%d`, pages+8)); err != nil {
		t.Fatal(err)
	}
	var last []ds.Key
	for start := 0; start < 2000 && s.evictions == 0; start += limits.MaxBatchRecords {
		batch, err := s.Batch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		last = nil
		for i := start; i < start+limits.MaxBatchRecords; i++ {
			key := ds.NewKey(fmt.Sprintf("/providers/%0200d/p%d", i, i%5))
			last = append(last, key)
			if err := batch.Put(ctx, key, diskTimestamp(time.Now())); err != nil {
				t.Fatal(err)
			}
		}
		if err := batch.Commit(ctx); err != nil {
			t.Fatalf("pressure batch: %v; fatal=%v records=%d", err, s.fatal, s.diskRecords)
		}
	}
	if s.evictions == 0 || s.diskRecords >= limits.MaxRecords {
		t.Fatalf("page pressure was not exercised: records=%d evictions=%d", s.diskRecords, s.evictions)
	}
	for _, key := range last {
		if ok, err := s.Has(ctx, key); err != nil || !ok {
			t.Fatalf("successful batch lost record: %v %v", ok, err)
		}
	}
	before := routingEntries(t, s, dsq.Query{})
	evictions := s.evictions
	pageFullEvents := s.pageFullEvents
	batch, err := s.Batch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := range limits.MaxBatchRecords - 1 {
		key := ds.NewKey(fmt.Sprintf("/providers/%0200d/q%d", i+10000, i))
		if err := batch.Put(ctx, key, diskTimestamp(time.Now())); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Put(ctx, ds.NewKey("/providers/bad/provider"), []byte{0xff}); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(ctx); !errors.Is(err, errRoutingInvalid) {
		t.Fatalf("invalid pressure batch: %v", err)
	}
	if s.pageFullEvents == pageFullEvents {
		t.Fatal("failed batch did not exercise a page-pressure retry")
	}
	after := routingEntries(t, s, dsq.Query{})
	if len(before) != len(after) || s.evictions != evictions {
		t.Fatal("failed pressure batch changed retained records")
	}
	for i := range before {
		if before[i].Key != after[i].Key || !bytes.Equal(before[i].Value, after[i].Value) {
			t.Fatal("failed pressure batch changed snapshot")
		}
	}
}

func TestDiskRoutingLargeCatalogHistory(t *testing.T) {
	catalog := 1000
	if os.Getenv("BUSHEL_LARGE_ROUTING_HISTORY") == "1" {
		catalog = 100000
	}
	t.Logf("generated catalog: %d blobs per provider", catalog)
	limits := testRoutingLimits()
	limits.MaxRecords, limits.MaxKeysPerProvider = catalog*12/10, catalog*8/10
	limits.MaxBytes = limits.MaxRecords * 256
	path := filepath.Join(t.TempDir(), "routing.sqlite")
	s, err := openDiskRoutingStore(path, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	ctx := t.Context()
	now := time.Now()
	write := func(start, end, provider int, stamp time.Time) {
		t.Helper()
		for offset := start; offset < end; offset += limits.MaxBatchRecords {
			batch, err := s.Batch(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for i := offset; i < min(offset+limits.MaxBatchRecords, end); i++ {
				if err := batch.Put(ctx, capacityKey(i, provider), diskTimestamp(stamp)); err != nil {
					t.Fatal(err)
				}
			}
			if err := batch.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			pages := routingDatabasePages(limits.MaxRecords)
			if err := checkRoutingFile(path, pages*4096); err != nil {
				t.Fatal(err)
			}
			if err := checkRoutingFile(path+"-journal", pages*(4096+8)+65536); err != nil {
				t.Fatal(err)
			}
		}
	}
	coverage := func(provider int) int {
		t.Helper()
		key := capacityKey(0, provider).String()
		providerID := key[strings.LastIndexByte(key, '/')+1:]
		var count int
		if err := s.conn.QueryRowContext(ctx, `SELECT count(*) FROM records WHERE provider=?`, providerID).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	write(0, catalog, 0, now.Add(-25*time.Hour))
	write(0, catalog, 0, now.Add(-25*time.Hour))
	if got := coverage(0); got != catalog*8/10 {
		t.Fatalf("duplicate/per-peer coverage: %d", got)
	}
	write(0, catalog, 1, now.Add(-24*time.Hour))
	if got := coverage(0); got != catalog*4/10 {
		t.Fatalf("overload coverage: %d", got)
	}
	write(catalog/2, catalog, 0, now)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = openDiskRoutingStore(path, limits)
	if err != nil {
		t.Fatal(err)
	}
	if got := coverage(0); got != catalog/2 {
		t.Fatalf("restart coverage: %d", got)
	}
	if err := s.sweepDisk(ctx, now); err != nil {
		t.Fatal(err)
	}
	if got := coverage(1); got != catalog*7/10 {
		t.Fatalf("validity boundary: %d", got)
	}
	if err := s.sweepDisk(ctx, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if got := coverage(1); got != 0 {
		t.Fatalf("expired coverage: %d", got)
	}
	if got := coverage(0); got != catalog/2 {
		t.Fatalf("renewed coverage: %d", got)
	}
}

func TestDiskRoutingInterruptedTransaction(t *testing.T) {
	if path := os.Getenv("BUSHEL_ROUTING_CRASH_FIXTURE"); path != "" {
		s, err := openDiskRoutingStore(path, testRoutingLimits())
		if err != nil {
			t.Fatal(err)
		}
		tx, err := s.conn.BeginTx(context.Background(), nil)
		if err != nil {
			t.Fatal(err)
		}
		value := diskTimestamp(time.Now())
		if _, err := tx.Exec(`UPDATE records SET value=?,stamp=?`, value, time.Now().UnixNano()); err != nil {
			t.Fatal(err)
		}
		pages := routingDatabasePages(testRoutingLimits().MaxRecords)
		if err := checkRoutingFile(path+"-journal", pages*(4096+8)+65536); err != nil {
			t.Fatal(err)
		}
		fmt.Println("READY")
		time.Sleep(time.Hour)
		return
	}
	path := filepath.Join(t.TempDir(), "routing.sqlite")
	s, err := openDiskRoutingStore(path, testRoutingLimits())
	if err != nil {
		t.Fatal(err)
	}
	key := ds.NewKey("/providers/A/p1")
	value := diskTimestamp(time.Now().Add(-time.Hour))
	if err := s.Put(t.Context(), key, value); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	childCtx, stopChild := context.WithTimeout(t.Context(), 15*time.Second)
	defer stopChild()
	cmd := exec.CommandContext(childCtx, os.Args[0], "-test.run=^TestDiskRoutingInterruptedTransaction$")
	cmd.Env = append(os.Environ(), "BUSHEL_ROUTING_CRASH_FIXTURE="+path)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(stdout)
	if !scanner.Scan() || scanner.Text() != "READY" {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("child did not stage transaction: %v", scanner.Err())
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	s, err = openDiskRoutingStore(path, testRoutingLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, err := s.Get(t.Context(), key)
	if err != nil || string(got) != string(value) {
		t.Fatalf("interrupted transaction changed state: %x %v", got, err)
	}
}

// Each child stages a multi-record transaction, signals just before Commit,
// then the parent kills it. Recovery may see either complete state.
func TestDiskRoutingKilledAroundCommit(t *testing.T) {
	if path := os.Getenv("BUSHEL_ROUTING_COMMIT_CRASH_FIXTURE"); path != "" {
		s, err := openDiskRoutingStore(path, testRoutingLimits())
		if err != nil {
			t.Fatal(err)
		}
		batch, err := s.Batch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		nsec, err := strconv.ParseInt(os.Getenv("BUSHEL_ROUTING_COMMIT_VALUE"), 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		value := diskTimestamp(time.Unix(0, nsec))
		for i := range 320 {
			if err := batch.Put(context.Background(), capacityKey(i, 0), value); err != nil {
				t.Fatal(err)
			}
		}
		s.beforeDiskCommit = func() {
			fmt.Println("COMMITTING")
			var signal [1]byte
			if _, err := io.ReadFull(os.Stdin, signal[:]); err != nil {
				t.Fatal(err)
			}
		}
		if err := batch.Commit(context.Background()); err != nil {
			t.Fatal(err)
		}
		fmt.Println("COMMITTED")
		time.Sleep(time.Hour)
		return
	}
	path := filepath.Join(t.TempDir(), "routing.sqlite")
	s, err := openDiskRoutingStore(path, testRoutingLimits())
	if err != nil {
		t.Fatal(err)
	}
	batch, err := s.Batch(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	value := diskTimestamp(time.Now().Add(-time.Hour))
	for i := range 320 {
		if err := batch.Put(t.Context(), capacityKey(i, 0), value); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for attempt := range 7 {
		childCtx, stopChild := context.WithTimeout(t.Context(), 15*time.Second)
		cmd := exec.CommandContext(childCtx, os.Args[0], "-test.run=^TestDiskRoutingKilledAroundCommit$")
		nextTime := time.Unix(1000000000+int64(attempt), 0)
		nextValue := diskTimestamp(nextTime)
		cmd.Env = append(os.Environ(), "BUSHEL_ROUTING_COMMIT_CRASH_FIXTURE="+path, "BUSHEL_ROUTING_COMMIT_VALUE="+strconv.FormatInt(nextTime.UnixNano(), 10))
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		scanner := bufio.NewScanner(stdout)
		if !scanner.Scan() || scanner.Text() != "COMMITTING" {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("child did not stage commit: %v", scanner.Err())
		}
		// First kill at the boundary, second wait for commit completion, then
		// interrupt at several delays around the actual SQLite Commit call.
		if attempt != 0 {
			if _, err := stdin.Write([]byte{1}); err != nil {
				t.Fatal(err)
			}
			if attempt == 1 {
				if !scanner.Scan() || scanner.Text() != "COMMITTED" {
					t.Fatalf("child did not commit: %v", scanner.Err())
				}
			} else {
				time.Sleep(time.Duration(attempt-1) * time.Millisecond)
			}
		}
		if err := cmd.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		_ = cmd.Wait()
		stopChild()
		s, err = openDiskRoutingStore(path, testRoutingLimits())
		if err != nil {
			t.Fatal(err)
		}
		entries := routingEntries(t, s, dsq.Query{})
		if len(entries) != 320 {
			t.Fatalf("partial record count: %d", len(entries))
		}
		for _, entry := range entries {
			if !bytes.Equal(entry.Value, entries[0].Value) {
				t.Fatal("partial batch survived recovery")
			}
		}
		if !bytes.Equal(entries[0].Value, value) && !bytes.Equal(entries[0].Value, nextValue) {
			t.Fatal("recovered neither pre-commit nor post-commit state")
		}
		if attempt == 0 && !bytes.Equal(entries[0].Value, value) {
			t.Fatal("boundary kill committed state")
		}
		if attempt == 1 && !bytes.Equal(entries[0].Value, nextValue) {
			t.Fatal("completed commit was lost")
		}
		value = bytes.Clone(entries[0].Value)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func BenchmarkDiskRouting(b *testing.B) {
	for _, records := range []int{32768, 100000} {
		b.Run(fmt.Sprint(records), func(b *testing.B) {
			limits := testRoutingLimits()
			limits.MaxRecords, limits.MaxKeysPerProvider = records, records
			limits.MaxBytes = records * 256
			path := filepath.Join(b.TempDir(), "routing.sqlite")
			s, err := openDiskRoutingStore(path, limits)
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			ctx := context.Background()
			value := diskTimestamp(time.Now())
			keyAt := func(i int) ds.Key {
				if i == records-1 {
					return capacityKey(records, 0)
				}
				return capacityKey(i/16, i%16)
			}
			before, haveStats := readRoutingProcessStats()
			started := time.Now()
			var journalPeak int64
			write := func(tb testing.TB, start, end int, at []byte) {
				tb.Helper()
				for offset := start; offset < end; offset += limits.MaxBatchRecords {
					batch, err := s.Batch(ctx)
					if err != nil {
						tb.Fatal(err)
					}
					for i := offset; i < min(offset+limits.MaxBatchRecords, end); i++ {
						if err := batch.Put(ctx, keyAt(i), at); err != nil {
							tb.Fatal(err)
						}
					}
					if err := batch.Commit(ctx); err != nil {
						tb.Fatal(err)
					}
					if info, err := os.Stat(path + "-journal"); err == nil {
						journalPeak = max(journalPeak, info.Size())
					}
				}
			}
			write(b, 0, records, value)
			fillDuration := time.Since(started)
			after, haveAfter := readRoutingProcessStats()
			info, err := os.Stat(path)
			if err != nil {
				b.Fatal(err)
			}
			report := func(b *testing.B) {
				b.ReportMetric(float64(info.Size())/float64(records), "database-B/record")
				b.ReportMetric(float64(fillDuration.Milliseconds()), "fill-ms")
				b.ReportMetric(float64(journalPeak), "observed-journal-B")
				if haveStats && haveAfter {
					b.ReportMetric(float64(after.readBytes-before.readBytes), "fill-read-B")
					b.ReportMetric(float64(after.writeBytes-before.writeBytes), "fill-write-B")
					b.ReportMetric(float64(after.resident), "resident-B")
					b.ReportMetric(float64(after.peakResident), "peak-resident-B")
				}
			}
			reportIO := func(b *testing.B, start routingProcessStats, ok bool) {
				end, endOK := readRoutingProcessStats()
				if ok && endOK && b.N > 0 {
					b.ReportMetric(float64(end.readBytes-start.readBytes)/float64(b.N), "op-read-B/op")
					b.ReportMetric(float64(end.writeBytes-start.writeBytes)/float64(b.N), "op-write-B/op")
					b.ReportMetric(float64(end.peakResident), "op-peak-resident-B")
				}
			}
			b.Run("Lookup", func(b *testing.B) {
				i := 0
				keys := make([]ds.Key, 1024)
				for j := range keys {
					keys[j] = keyAt(j * 7919 % records)
				}
				b.ReportAllocs()
				for b.Loop() {
					if _, err := s.Get(ctx, keys[i%len(keys)]); err != nil {
						b.Fatal(err)
					}
					i++
				}
				report(b)
			})
			b.Run("Group1", func(b *testing.B) {
				key := keyAt(records - 1).String()
				prefix := key[:strings.LastIndexByte(key, '/')]
				for b.Loop() {
					result, err := s.Query(ctx, dsq.Query{Prefix: prefix})
					if err != nil {
						b.Fatal(err)
					}
					entries, err := result.Rest()
					if err != nil || len(entries) != 1 {
						b.Fatalf("group lookup: %d %v", len(entries), err)
					}
					if err := result.Close(); err != nil {
						b.Fatal(err)
					}
				}
				report(b)
			})
			b.Run("Group16", func(b *testing.B) {
				i := 0
				for b.Loop() {
					key := capacityKey(i%((records-16)/16), 0).String()
					prefix := key[:strings.LastIndexByte(key, '/')]
					result, err := s.Query(ctx, dsq.Query{Prefix: prefix})
					if err != nil {
						b.Fatal(err)
					}
					entries, err := result.Rest()
					if err != nil || len(entries) != 16 {
						b.Fatalf("group lookup: %d %v", len(entries), err)
					}
					if err := result.Close(); err != nil {
						b.Fatal(err)
					}
					i++
				}
				report(b)
			})
			b.Run("RenewBatch", func(b *testing.B) {
				ioStart, ioOK := readRoutingProcessStats()
				for b.Loop() {
					write(b, 0, limits.MaxBatchRecords, value)
				}
				report(b)
				reportIO(b, ioStart, ioOK)
			})
			b.Run("SaturatedBatch", func(b *testing.B) {
				i := records
				ioStart, ioOK := readRoutingProcessStats()
				for b.Loop() {
					write(b, i, i+limits.MaxBatchRecords, value)
					i += limits.MaxBatchRecords
				}
				report(b)
				reportIO(b, ioStart, ioOK)
			})
			b.Run("Reopen", func(b *testing.B) {
				ioStart, ioOK := readRoutingProcessStats()
				for b.Loop() {
					if err := s.Close(); err != nil {
						b.Fatal(err)
					}
					s, err = openDiskRoutingStore(path, limits)
					if err != nil {
						b.Fatal(err)
					}
				}
				report(b)
				reportIO(b, ioStart, ioOK)
			})
			b.Run("Expiry", func(b *testing.B) {
				var reads, writes, peak uint64
				allStats := true
				for b.Loop() {
					b.StopTimer()
					write(b, 0, records, diskTimestamp(time.Now().Add(-25*time.Hour)))
					ioStart, ioOK := readRoutingProcessStats()
					b.StartTimer()
					if err := s.sweepDisk(ctx, time.Now()); err != nil {
						b.Fatal(err)
					}
					b.StopTimer()
					ioEnd, endOK := readRoutingProcessStats()
					if ioOK && endOK {
						reads += ioEnd.readBytes - ioStart.readBytes
						writes += ioEnd.writeBytes - ioStart.writeBytes
						peak = max(peak, ioEnd.peakResident)
					} else {
						allStats = false
					}
					b.StartTimer()
				}
				report(b)
				if allStats && b.N > 0 {
					b.ReportMetric(float64(reads)/float64(b.N), "op-read-B/op")
					b.ReportMetric(float64(writes)/float64(b.N), "op-write-B/op")
					b.ReportMetric(float64(peak), "op-peak-resident-B")
				}
			})
		})
	}
}
