package p2p

import (
	"cmp"
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/host/eventbus"
	"github.com/libp2p/go-libp2p/p2p/protocol/holepunch"
	"github.com/libp2p/go-libp2p/p2p/protocol/identify"
	ma "github.com/multiformats/go-multiaddr"
	"pgregory.net/rapid"
)

func TestPropertyHolePunchSchedule(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		var schedule holePunchSchedule
		now := time.Unix(1000, 0)
		var logical time.Time
		var globalNext time.Time
		var active peer.ID
		counts := make(map[peer.ID]int)
		next := make(map[peer.ID]time.Time)
		for range rapid.IntRange(1, 300).Draw(t, "steps") {
			now = now.Add(time.Duration(rapid.IntRange(-20, 40).Draw(t, "clock step")) * time.Second)
			if now.After(logical) {
				logical = now
			}
			if active != "" && rapid.Bool().Draw(t, "complete") {
				schedule.finish(now, active)
				if count, ok := counts[active]; ok {
					delay := 15 * time.Second
					for i := 1; i < count; i++ {
						delay = min(delay*2, 5*time.Minute)
					}
					next[active] = logical.Add(delay)
				}
				active = ""
			}
			var peers []holePunchPeer
			connected := make(map[peer.ID]bool)
			for i := range 8 {
				if rapid.Bool().Draw(t, "connected") {
					id := natPeer(byte(i))
					peers = append(peers, holePunchPeer{id, rapid.Bool().Draw(t, "remote ready")})
					connected[id] = true
					if _, ok := counts[id]; !ok {
						counts[id] = 0
					}
				}
			}
			for id := range counts {
				if !connected[id] {
					delete(counts, id)
					delete(next, id)
				}
			}
			slices.SortFunc(peers, func(a, b holePunchPeer) int { return cmp.Compare(a.id, b.id) })
			localReady := rapid.Bool().Draw(t, "local ready")
			eligible := make(map[peer.ID]bool)
			if localReady && active == "" && !logical.Before(globalNext) {
				for _, p := range peers {
					if p.ready && !logical.Before(next[p.id]) {
						eligible[p.id] = true
					}
				}
			}
			id, ok := schedule.take(now, peers, localReady)
			if ok != (len(eligible) != 0) || (ok && !eligible[id]) {
				t.Fatalf("scheduled %v %v; eligible=%v", id, ok, eligible)
			}
			if ok {
				active = id
				counts[id]++
				globalNext = logical.Add(15 * time.Second)
			}
			if len(schedule.peers) != len(connected) || schedule.active != active {
				t.Fatal("scheduler retained disconnected state or overlapped attempts")
			}
		}
	})
}

func TestHolePunchBackoffAndFairness(t *testing.T) {
	var schedule holePunchSchedule
	now := time.Unix(1000, 0)
	peers := []holePunchPeer{{natPeer(1), true}, {natPeer(2), true}}
	slices.SortFunc(peers, func(a, b holePunchPeer) int { return cmp.Compare(a.id, b.id) })
	for i := range 12 {
		id, ok := schedule.take(now, peers, true)
		if !ok || id != peers[i%2].id {
			t.Fatalf("unfair selection %v %v at attempt %d", id, ok, i)
		}
		schedule.finish(now, id)
		if got := schedule.peers[id].next.Sub(now); got != min(15*time.Second<<uint(i/2), 5*time.Minute) {
			t.Fatalf("backoff=%v", got)
		}
		now = now.Add(5 * time.Minute)
	}
	var many []holePunchPeer
	for i := range 150 {
		many = append(many, holePunchPeer{natPeer(byte(i)), true})
	}
	schedule.take(now, many, false)
	if len(schedule.peers) > holePunchPeerLimit {
		t.Fatal("peer state exceeded the hard bound")
	}
}

func TestHolePunchConnectionBudget(t *testing.T) {
	rm, err := resourceManager(8)
	if err != nil {
		t.Fatal(err)
	}
	defer rm.Close()
	id := natPeer(1)
	endpoint := ma.StringCast("/ip4/127.0.0.1/tcp/8981")
	var scopes []network.ConnManagementScope
	defer func() {
		for _, scope := range scopes {
			scope.Done()
		}
	}()
	open := func(direction network.Direction, fd bool) network.ConnManagementScope {
		t.Helper()
		scope, err := rm.OpenConnection(direction, fd, endpoint)
		if err != nil {
			t.Fatal(err)
		}
		scopes = append(scopes, scope)
		return scope
	}
	// An existing circuit and both sides of a crossing TCP dial must fit.
	for _, connection := range []struct {
		direction network.Direction
		fd        bool
	}{{network.DirInbound, false}, {network.DirOutbound, true}, {network.DirInbound, true}} {
		if err := open(connection.direction, connection.fd).SetPeer(id); err != nil {
			t.Fatalf("relay-to-direct transition exhausted peer budget: %v", err)
		}
	}
	if err := open(network.DirOutbound, true).SetPeer(id); !errors.Is(err, network.ErrResourceLimitExceeded) {
		t.Fatalf("fourth peer connection: %v", err)
	}
}

// Existing relay connections precede both controlled services. The portable
// fixture supplies trusted loopback observations; real translated WAN addresses
// are exercised separately by the namespace integration test.
func holePunchPair(t *testing.T) (*Node, *Node) {
	t.Helper()
	relay, _ := newNATTestNode(t, Config{RelayService: true, Reachability: network.ReachabilityPublic})
	source, _ := newNATTestNode(t, Config{Relays: []peer.AddrInfo{peerInfo(relay)}, Reachability: network.ReachabilityPrivate, disableHolePunch: true})
	dest, _ := newNATTestNode(t, Config{Relays: []peer.AddrInfo{peerInfo(relay)}, Reachability: network.ReachabilityPrivate, disableHolePunch: true})
	waitNAT(t, func() bool {
		return source.host.ConnManager().IsProtected(relay.ID(), "autorelay") && dest.host.ConnManager().IsProtected(relay.ID(), "autorelay")
	})
	if err := dest.Connect(t.Context(), relayPeerInfo(relay, source)); err != nil {
		t.Fatal(err)
	}
	source.gate.trust(dest.ID())
	return source, dest
}

func controlledHolePunch(t *testing.T, n *Node, ready func() bool) *holepunch.Service {
	t.Helper()
	raw := n.host.(applicationHost).Host
	ids := raw.(interface{ IDService() identify.IDService }).IDService()
	svc, err := holepunch.NewService(raw, ids, func() []ma.Multiaddr {
		if !ready() {
			return nil
		}
		return directListenAddrs(n)
	}, holepunch.WithAddrFilter(holePunchFilter{n.gate}), holepunch.DirectDialTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

// Own the controlled service exactly as BasicHost does, while retaining the
// real transport. This lets shutdown tests stop initialization at a precise
// boundary without patching libp2p or mutating its package-global timeouts.
type holePunchOwner struct {
	host.Host
	service *holepunch.Service
	closed  atomic.Bool
}

func (h *holePunchOwner) Close() error {
	h.closed.Store(true)
	return errors.Join(h.service.Close(), h.Host.Close())
}

func retryFixture(t *testing.T, base *Node, svc *holepunch.Service, connect func(peer.ID) error) (*Node, *holePunchOwner) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	owner := &holePunchOwner{Host: base.host, service: svc}
	n := &Node{host: owner, ctx: ctx, cancel: cancel, maxPeers: base.maxPeers}
	n.startHolePunchRetries(connect, 10*time.Millisecond)
	t.Cleanup(func() { base.cancel(); n.Close(); base.Close() })
	return n, owner
}

func TestHolePunchRetriesLateReadiness(t *testing.T) {
	source, dest := holePunchPair(t)
	var sourceReady, destReady atomic.Bool
	src := controlledHolePunch(t, source, sourceReady.Load)
	dst := controlledHolePunch(t, dest, destReady.Load)
	t.Cleanup(func() { dest.Close(); dst.Close() })
	var attempts atomic.Int32
	retries, _ := retryFixture(t, source, src, func(id peer.ID) error {
		attempts.Add(1)
		return src.DirectConnect(id)
	})
	sourceReady.Store(true)
	waitNAT(t, func() bool { return slices.Contains(source.host.Mux().Protocols(), holepunch.Protocol) })
	if attempts.Load() != 0 {
		t.Fatal("retry started before remote DCUtR readiness")
	}
	if got := source.host.Network().Connectedness(dest.ID()); got != network.Limited {
		t.Fatalf("fixture lost its existing relay connection: %v", got)
	}
	destReady.Store(true)
	waitNAT(t, func() bool { return source.host.Network().Connectedness(dest.ID()) == network.Connected })
	if attempts.Load() != 1 {
		t.Fatalf("late readiness triggered %d retry calls", attempts.Load())
	}
	if err := retries.Close(); err != nil {
		t.Fatal(err)
	}
	if err := retries.Close(); err != nil {
		t.Fatal(err)
	}
}

func requirePromptClose(t *testing.T, n *Node) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- n.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("retry shutdown did not cancel active work")
	}
}

func TestHolePunchShutdownDuringHandshake(t *testing.T) {
	source, dest := holePunchPair(t)
	started := make(chan struct{})
	var once sync.Once
	dest.host.SetStreamHandler(holepunch.Protocol, func(s network.Stream) {
		defer s.Close()
		once.Do(func() { close(started) })
		_, _ = io.Copy(io.Discard, s) // An unresponsive peer never answers CONNECT.
	})
	svc := controlledHolePunch(t, source, func() bool { return true })
	retries, owner := retryFixture(t, source, svc, svc.DirectConnect)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("retry did not open a DCUtR handshake")
	}
	requirePromptClose(t, retries)
	if !owner.closed.Load() {
		t.Fatal("host service was not closed")
	}
	requirePromptClose(t, retries)
}

func TestHolePunchShutdownBeforeServiceReady(t *testing.T) {
	source, dest := holePunchPair(t)
	dest.host.SetStreamHandler(holepunch.Protocol, func(s network.Stream) { _ = s.Reset() })
	waitNAT(t, func() bool {
		supported, err := source.host.Peerstore().SupportsProtocols(dest.ID(), holepunch.Protocol)
		return err == nil && len(supported) != 0
	})
	// Stop libp2p between publishing the local handler and initializing its
	// hole puncher. A Close here used to leave DirectConnect waiting forever.
	sub, err := source.host.EventBus().Subscribe(new(event.EvtLocalProtocolsUpdated), eventbus.BufSize(0))
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	svc := controlledHolePunch(t, source, func() bool { return true })
	entered := make(chan struct{})
	var once sync.Once
	retries, owner := retryFixture(t, source, svc, func(id peer.ID) error {
		once.Do(func() { close(entered) })
		return svc.DirectConnect(id)
	})
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("retry did not observe the published handler")
	}
	done := make(chan error, 1)
	go func() { done <- retries.Close() }()
	waitNAT(t, func() bool { return len(source.host.Network().ListenAddresses()) == 0 })
	if owner.closed.Load() {
		t.Fatal("service closed before readiness wait completed")
	}
	// Let SetStreamHandler return and its readiness channel close. The closed
	// transport makes DirectConnect return immediately, before service Close.
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("service startup/shutdown left a retry waiting")
	}
	if !owner.closed.Load() {
		t.Fatal("service close was skipped")
	}
}

func TestHolePunchConstructorFailureCleanup(t *testing.T) {
	source, store := newNATTestNode(t, Config{})
	key := source.host.Peerstore().PrivKey(source.ID())
	done := make(chan error, 1)
	go func() {
		n, err := New(t.Context(), Config{Store: store, PrivateKey: key, Listen: []string{"/ip4/127.0.0.1/tcp/0"}, announcements: AnnouncerOptions{MaxAttempts: -1}})
		if n != nil {
			n.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("invalid configuration was accepted")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("constructor failure did not close the retry worker")
	}
}
