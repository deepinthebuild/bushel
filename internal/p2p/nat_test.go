package p2p

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/deepinthebuild/bushel/internal/cas"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
	mh "github.com/multiformats/go-multihash"
	"pgregory.net/rapid"
)

func natPeer(b byte) peer.ID {
	hash, _ := mh.Sum([]byte{b}, mh.SHA2_256, -1)
	return peer.ID(hash)
}

func TestRelayAddressTrustIsIndependent(t *testing.T) {
	destination, relay := natPeer(1), natPeer(2)
	private := ma.StringCast("/ip4/127.0.0.1/tcp/8981/p2p/" + relay.String() + "/p2p-circuit")
	public := ma.StringCast("/ip6/2606:4700:4700::1111/tcp/8981/p2p/" + relay.String() + "/p2p-circuit")
	g := &dialGate{trusted: map[peer.ID]bool{destination: true}, max: 8, filter: contentAddresses}
	if g.InterceptAddrDial(destination, private) || len(contentAddresses([]ma.Multiaddr{private})) != 0 {
		t.Fatal("destination trust authorized a private relay endpoint")
	}
	if !g.InterceptAddrDial(destination, public) || len(contentAddresses([]ma.Multiaddr{public})) != 1 {
		t.Fatal("public IPv6 relay rejected")
	}
	g.trust(relay)
	if g.InterceptAddrDial(natPeer(3), private) {
		t.Fatal("relay identity authorized a substituted endpoint")
	}
	g.trustRelay(peer.AddrInfo{ID: relay, Addrs: []ma.Multiaddr{private[:2]}})
	if !g.InterceptAddrDial(natPeer(3), private) {
		t.Fatal("explicit relay was not trusted independently")
	}
	if g.InterceptAddrDial(relay, private) {
		t.Fatal("accepted relay loop")
	}
	for _, address := range []string{
		"/p2p/" + relay.String() + "/p2p-circuit",
		"/dns4/localhost/tcp/8981/p2p/" + relay.String() + "/p2p-circuit",
		"/ip4/8.8.8.8/udp/8981/p2p/" + relay.String() + "/p2p-circuit",
		public.String() + "/p2p/" + destination.String() + "/p2p-circuit",
		public.String() + "/p2p/" + destination.String(),
	} {
		addr := ma.StringCast(address)
		if g.InterceptAddrDial(destination, addr) || len(contentAddresses([]ma.Multiaddr{addr})) != 0 {
			t.Fatalf("accepted malformed circuit %s", addr)
		}
	}
}

func FuzzRelayAddressPolicy(f *testing.F) {
	for _, address := range []string{
		"/ip4/8.8.8.8/tcp/8981",
		"/ip6/2606:4700:4700::1111/tcp/8981/p2p/" + natPeer(1).String() + "/p2p-circuit",
		"/ip4/127.0.0.1/tcp/8981/p2p/" + natPeer(1).String() + "/p2p-circuit",
		"/ip6/64:ff9b::7f00:1/tcp/8981",
	} {
		f.Add([]byte(address))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			return
		}
		addr, err := ma.NewMultiaddr(string(data))
		if err != nil {
			return
		}
		g := &dialGate{trusted: make(map[peer.ID]bool), max: 8, filter: contentAddresses}
		accepted := contentAddresses([]ma.Multiaddr{addr})
		if len(accepted) == 0 {
			if g.InterceptAddrDial(natPeer(9), addr) {
				t.Fatal("dial gate bypassed address filtering")
			}
			return
		}
		endpoint, relay, circuit := relayAddress(addr)
		if !publicAddress(addr) && (!circuit || !publicAddress(endpoint) || relay.Validate() != nil) {
			t.Fatal("accepted address has no public TCP endpoint")
		}
	})
}

func TestHolePunchAddressPolicy(t *testing.T) {
	id := natPeer(1)
	g := &dialGate{trusted: make(map[peer.ID]bool), max: 8, filter: contentAddresses}
	f := holePunchFilter{g}
	addrs := []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/1234"), ma.StringCast("/ip4/8.8.8.8/tcp/1234"), ma.StringCast("/ip6/64:ff9b::7f00:1/tcp/1234")}
	if got := f.FilterRemote(id, addrs); len(got) != 1 || !got[0].Equal(addrs[1]) {
		t.Fatalf("untrusted hole punch addresses: %v", got)
	}
	if got := f.FilterLocal(id, addrs); len(got) != 1 || !got[0].Equal(addrs[1]) {
		t.Fatalf("private local address exposed: %v", got)
	}
	g.trust(id)
	if got := f.FilterRemote(id, addrs[:1]); len(got) != 1 {
		t.Fatal("explicit private peer cannot punch")
	}
}

func TestPropertyRelayAdmission(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		var budget relayBudget
		type accepted struct {
			at int64
			id byte
		}
		var history []accepted
		var now int64
		last := int64(-1 << 62)
		for range rapid.IntRange(1, 200).Draw(t, "steps") {
			now += int64(rapid.IntRange(-10, 15).Draw(t, "clock step"))
			last = max(last, now)
			id := byte(rapid.IntRange(0, 11).Draw(t, "identity"))
			total, count := 0, 0
			for _, event := range history {
				if last-event.at < 60 {
					total++
					if event.id == id {
						count++
					}
				}
			}
			want := total < 32 && count < 4
			got := budget.allow(time.Unix(now, 0), natPeer(id))
			if got != want {
				t.Fatalf("admission=%v want=%v", got, want)
			}
			if got {
				history = append(history, accepted{last, id})
			}
			if len(budget.charges) > 32 {
				t.Fatal("rate history exceeded bound")
			}
		}
	})
}

func newNATTestNode(t *testing.T, cfg Config) (*Node, *cas.Store) {
	t.Helper()
	store, err := cas.NewStore(t.TempDir(), 64<<20, testBackend())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PrivateKey == nil {
		cfg.PrivateKey, _, err = crypto.GenerateEd25519Key(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg.Store = store
	if len(cfg.Listen) == 0 {
		cfg.Listen = []string{"/ip4/127.0.0.1/tcp/0"}
	}
	if cfg.MaxPeers == 0 {
		cfg.MaxPeers = 16
	}
	cfg.RequestTimeout, cfg.disableRoutingRefresh = 3*time.Second, true
	n, err := New(t.Context(), cfg)
	if err != nil {
		store.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close(); store.Close() })
	return n, store
}

func waitNAT(t *testing.T, ready func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatal("NAT condition timed out")
		case <-tick.C:
		}
	}
}

func relayPeerInfo(relay, destination *Node) peer.AddrInfo {
	endpoint := directListenAddrs(relay)[0]
	return peer.AddrInfo{ID: destination.ID(), Addrs: []ma.Multiaddr{endpoint.Encapsulate(ma.StringCast("/p2p/" + relay.ID().String() + "/p2p-circuit"))}}
}

func directListenAddrs(n *Node) []ma.Multiaddr {
	var addrs []ma.Multiaddr
	for _, addr := range n.host.Network().ListenAddresses() {
		if tcpAddress(addr) {
			addrs = append(addrs, addr)
		}
	}
	return addrs
}

func assertNATBlob(t *testing.T, n *Node, store *cas.Store, data []byte) {
	t.Helper()
	d := cas.Sum(data)
	if err := n.Fetch(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	r, err := store.Open(t.Context(), d)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	r.Close()
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("verified local copy: %v", err)
	}
}

func TestBoundedRelayBitswapAndDirectUpgrade(t *testing.T) {
	for _, ip := range []string{"/ip4/127.0.0.1", "/ip6/::1"} {
		t.Run(ip, func(t *testing.T) {
			if ip == "/ip6/::1" {
				l, err := net.Listen("tcp6", "[::1]:0")
				if err != nil {
					t.Skip("IPv6 loopback unavailable")
				}
				l.Close()
			}
			relay, _ := newNATTestNode(t, Config{Listen: []string{ip + "/tcp/0"}, RelayService: true, Reachability: network.ReachabilityPublic})
			source, sourceStore := newNATTestNode(t, Config{Listen: []string{ip + "/tcp/0"}, Relays: []peer.AddrInfo{peerInfo(relay)}, Reachability: network.ReachabilityPrivate, disableHolePunch: true})
			dest, destStore := newNATTestNode(t, Config{Listen: []string{ip + "/tcp/0"}, Relays: []peer.AddrInfo{peerInfo(relay)}, Reachability: network.ReachabilityPrivate, disableHolePunch: true})
			// AutoRelay protects a candidate only after a successful reservation.
			// Loopback relay addresses intentionally are not publicly advertised.
			waitNAT(t, func() bool {
				return source.host.ConnManager().IsProtected(relay.ID(), "autorelay") && dest.host.ConnManager().IsProtected(relay.ID(), "autorelay")
			})
			if err := dest.Connect(t.Context(), relayPeerInfo(relay, source)); err != nil {
				t.Fatal(err)
			}
			for _, conn := range dest.host.Network().ConnsToPeer(source.ID()) {
				if !conn.Stat().Limited {
					t.Fatal("test escaped relay before transfer")
				}
			}
			data := testData(3 << 20)
			if err := sourceStore.Put(t.Context(), cas.Sum(data), bytes.NewReader(data)); err != nil {
				t.Fatal(err)
			}
			assertNATBlob(t, dest, destStore, data)
			stats, err := dest.bitswap.Stat()
			if err != nil || stats.BlocksReceived < 7 {
				t.Fatalf("real relayed Bitswap: %+v %v", stats, err)
			}
			// Test the application transition after a direct path becomes usable.
			// This explicitly opens a direct path; it does not simulate a NAT.
			direct := peer.AddrInfo{ID: source.ID(), Addrs: directListenAddrs(source)}
			if err := dest.host.Connect(network.WithForceDirectDial(t.Context(), "test direct upgrade"), direct); err != nil {
				t.Fatal(err)
			}
			waitNAT(t, func() bool { return dest.host.Network().Connectedness(source.ID()) == network.Connected })
			if err := relay.Close(); err != nil {
				t.Fatal(err)
			}
			fresh := []byte("fresh content after relay shutdown: " + ip)
			if err := sourceStore.Put(t.Context(), cas.Sum(fresh), bytes.NewReader(fresh)); err != nil {
				t.Fatal(err)
			}
			assertNATBlob(t, dest, destStore, fresh)
			if err := source.Close(); err != nil {
				t.Fatal(err)
			}
			assertNATBlob(t, dest, destStore, data)
		})
	}
}

func TestRelayReservationFailover(t *testing.T) {
	var relays []*Node
	var infos []peer.AddrInfo
	for range 3 {
		r, _ := newNATTestNode(t, Config{RelayService: true, Reachability: network.ReachabilityPublic})
		relays = append(relays, r)
		infos = append(infos, peerInfo(r))
	}
	source, sourceStore := newNATTestNode(t, Config{Relays: infos, MaxPeers: 24, Reachability: network.ReachabilityPrivate, disableHolePunch: true})
	count := func() int {
		n := 0
		for _, r := range relays {
			if source.host.ConnManager().IsProtected(r.ID(), "autorelay") {
				n++
			}
		}
		return n
	}
	waitNAT(t, func() bool { return count() == 2 })
	var failed, replacement *Node
	for _, r := range relays {
		if source.host.ConnManager().IsProtected(r.ID(), "autorelay") {
			failed = r
		} else {
			replacement = r
		}
	}
	if failed == nil || replacement == nil {
		t.Fatal("missing failover fixture")
	}
	if err := failed.Close(); err != nil {
		t.Fatal(err)
	}
	waitNAT(t, func() bool { return source.host.ConnManager().IsProtected(replacement.ID(), "autorelay") })
	dest, destStore := newNATTestNode(t, Config{Relays: []peer.AddrInfo{peerInfo(replacement)}, disableHolePunch: true})
	if err := dest.Connect(t.Context(), relayPeerInfo(replacement, source)); err != nil {
		t.Fatal(err)
	}
	data := []byte(fmt.Sprintf("replacement relay content %s", replacement.ID()))
	if err := sourceStore.Put(t.Context(), cas.Sum(data), bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	assertNATBlob(t, dest, destStore, data)
}

func TestNATConfiguration(t *testing.T) {
	info := peer.AddrInfo{ID: natPeer(1), Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/8981")}}
	for _, cfg := range []Config{{}, {Relays: []peer.AddrInfo{info}}, {RelayService: true, Reachability: network.ReachabilityPublic}, {Reachability: network.ReachabilityPrivate}} {
		if err := validateNAT(cfg); err != nil {
			t.Fatal(err)
		}
	}
	cases := []Config{
		{Reachability: network.Reachability(99)},
		{Relays: []peer.AddrInfo{info, info}},
		{Relays: []peer.AddrInfo{{ID: natPeer(1)}}},
		{Relays: []peer.AddrInfo{{ID: peer.ID("invalid"), Addrs: info.Addrs}}},
		{Relays: []peer.AddrInfo{{ID: natPeer(1), Addrs: []ma.Multiaddr{ma.StringCast("/dns4/localhost/tcp/8981")}}}},
		{Relays: []peer.AddrInfo{{ID: natPeer(1), Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/0")}}}},
		{Relays: make([]peer.AddrInfo, 5)},
	}
	for _, cfg := range cases {
		if err := validateNAT(cfg); err == nil {
			t.Fatalf("accepted invalid config: %+v", cfg)
		}
	}
}

func TestRelayClientRestartAndPortChange(t *testing.T) {
	key, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	relay, _ := newNATTestNode(t, Config{RelayService: true, Reachability: network.ReachabilityPublic})
	cfg := Config{PrivateKey: key, Relays: []peer.AddrInfo{peerInfo(relay)}, Reachability: network.ReachabilityPrivate, disableHolePunch: true}
	source, sourceStore := newNATTestNode(t, cfg)
	waitNAT(t, func() bool { return source.host.ConnManager().IsProtected(relay.ID(), "autorelay") })
	dest, destStore := newNATTestNode(t, Config{Relays: cfg.Relays, disableHolePunch: true})
	if err := dest.Connect(t.Context(), relayPeerInfo(relay, source)); err != nil {
		t.Fatal(err)
	}
	first := []byte("before source restart")
	if err := sourceStore.Put(t.Context(), cas.Sum(first), bytes.NewReader(first)); err != nil {
		t.Fatal(err)
	}
	assertNATBlob(t, dest, destStore, first)

	// Reserve a different port while the old listener is still bound, then
	// restart with the same identity and fresh process-local network state.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Listen = []string{fmt.Sprintf("/ip4/127.0.0.1/tcp/%d", listener.Addr().(*net.TCPAddr).Port)}
	if err := source.Close(); err != nil {
		listener.Close()
		t.Fatal(err)
	}
	waitNAT(t, func() bool { return dest.host.Network().Connectedness(source.ID()) == network.NotConnected })
	listener.Close()
	restarted, restartedStore := newNATTestNode(t, cfg)
	if restarted.ID() != source.ID() {
		t.Fatal("identity changed across port rebind")
	}
	waitNAT(t, func() bool { return restarted.host.ConnManager().IsProtected(relay.ID(), "autorelay") })
	if err := dest.Connect(t.Context(), relayPeerInfo(relay, restarted)); err != nil {
		t.Fatal(err)
	}
	fresh := []byte("fresh content after source restart and port change")
	if err := restartedStore.Put(t.Context(), cas.Sum(fresh), bytes.NewReader(fresh)); err != nil {
		t.Fatal(err)
	}
	assertNATBlob(t, dest, destStore, fresh)
}

func TestConfiguredRelayCannotSubstitutePrivateEndpoints(t *testing.T) {
	id := natPeer(7)
	configured := ma.StringCast("/ip4/127.0.0.1/tcp/8981")
	public := ma.StringCast("/ip4/8.8.8.8/tcp/8981")
	g := &dialGate{trusted: make(map[peer.ID]bool), max: 8, filter: contentAddresses}
	g.trustRelay(peer.AddrInfo{ID: id, Addrs: []ma.Multiaddr{configured}})
	if !g.InterceptAddrDial(id, configured) || !g.InterceptAddrDial(id, public) {
		t.Fatal("legitimate relay endpoints rejected")
	}
	for _, value := range []string{"/ip4/127.0.0.1/tcp/8982", "/ip4/10.0.0.1/tcp/8981", "/ip6/::1/tcp/8981", "/ip6/64:ff9b::a00:1/tcp/8981"} {
		addr := ma.StringCast(value)
		if g.InterceptAddrDial(id, addr) {
			t.Fatalf("configured relay authorized substituted endpoint %s", addr)
		}
		if got := (holePunchFilter{g}).FilterRemote(id, []ma.Multiaddr{addr}); len(got) != 0 {
			t.Fatalf("DCUtR bypassed endpoint authorization: %v", got)
		}
	}
	if g.trusted[id] {
		t.Fatal("relay endpoint registration acquired broad peer trust")
	}
}

func TestRelayAddressRejectsOversizedIdentity(t *testing.T) {
	hash, err := mh.Encode(make([]byte, 256), mh.IDENTITY)
	if err != nil {
		t.Fatal(err)
	}
	addr := ma.StringCast("/ip4/8.8.8.8/tcp/8981/p2p/" + peer.ID(hash).String() + "/p2p-circuit")
	if _, _, ok := relayAddress(addr); ok || len(contentAddresses([]ma.Multiaddr{addr})) != 0 {
		t.Fatal("accepted oversized relay identity")
	}
}

func TestRelaySeedAndMembership(t *testing.T) {
	relay, _ := newNATTestNode(t, Config{RelayService: true, Reachability: network.ReachabilityPublic})
	source, sourceStore := newNATTestNode(t, Config{Relays: []peer.AddrInfo{peerInfo(relay)}, Reachability: network.ReachabilityPrivate, disableHolePunch: true})
	dest, destStore := newNATTestNode(t, Config{Relays: []peer.AddrInfo{peerInfo(relay)}, AcceptSeeds: true, Reachability: network.ReachabilityPrivate, disableHolePunch: true,
		membership: membershipOptions{pollInterval: time.Second, pollTick: 50 * time.Millisecond}})
	data := testData(3<<20 + 31)
	d := cas.Sum(data)
	if err := sourceStore.Put(t.Context(), d, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	waitNAT(t, func() bool {
		return source.host.ConnManager().IsProtected(relay.ID(), "autorelay") && dest.host.ConnManager().IsProtected(relay.ID(), "autorelay")
	})
	if err := source.Connect(t.Context(), relayPeerInfo(relay, dest)); err != nil {
		t.Fatal(err)
	}
	waitNAT(t, func() bool { return dest.membership.positive(source.ID(), d, time.Now()) })
	waitNAT(t, func() bool {
		supported, err := source.host.Peerstore().SupportsProtocols(dest.ID(), SeedOfferProtocol)
		return err == nil && len(supported) != 0
	})
	if got := source.host.Network().Connectedness(dest.ID()); got != network.Limited {
		t.Fatalf("expected relay-only offer path, got %v", got)
	}
	if present, err := destStore.Committed(t.Context(), d); err != nil || present {
		t.Fatalf("seed destination was not empty: %v %v", present, err)
	}
	if ok, err := source.Offer(t.Context(), dest.ID(), d); err != nil || !ok {
		t.Fatalf("relayed seed receipt: %v %v", ok, err)
	}
	if got := source.host.Network().Connectedness(dest.ID()); got != network.Limited {
		t.Fatalf("seed transfer escaped relay: %v", got)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	assertNATBlob(t, dest, destStore, data)
}
