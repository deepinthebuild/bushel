package p2p

import (
	"net/netip"
	"sync"

	"github.com/libp2p/go-libp2p/core/control"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	rcmgr "github.com/libp2p/go-libp2p/p2p/host/resource-manager"
	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

// Translation and tunneling can turn an apparently public IPv6 destination
// into a private IPv4 dial. Bushel discovery uses native public IP endpoints.
var transitionPrefixes = []netip.Prefix{
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("2001::/32"),
	netip.MustParsePrefix("::/96"),
	netip.MustParsePrefix("::ffff:0:0/96"),
	netip.MustParsePrefix("::ffff:0:0:0/96"),
}

// Public discovery accepts only literal, publicly routable TCP endpoints.
// Filtering again at dial time prevents identify updates from bypassing it.
func publicAddress(addr ma.Multiaddr) bool {
	if !tcpAddress(addr) {
		return false
	}
	if addr[0].Protocol().Code == ma.P_IP6 {
		literal, err := addr.ValueForProtocol(ma.P_IP6)
		if err != nil {
			return false
		}
		ip, err := netip.ParseAddr(literal)
		if err != nil {
			return false
		}
		for _, prefix := range transitionPrefixes {
			if prefix.Contains(ip) {
				return false
			}
		}
		// ISATAP embeds IPv4 in the interface identifier under an arbitrary
		// unicast prefix, so it cannot be represented by a fixed prefix above.
		b := ip.As16()
		if (b[8] == 0 || b[8] == 2) && b[9] == 0 && b[10] == 0x5e && b[11] == 0xfe {
			return false
		}
	}
	return manet.IsPublicAddr(addr)
}

func tcpAddress(addr ma.Multiaddr) bool {
	return len(addr) == 2 && (addr[0].Protocol().Code == ma.P_IP4 || addr[0].Protocol().Code == ma.P_IP6) &&
		addr[1].Protocol().Code == ma.P_TCP && addr[1].Value() != "0"
}

// A circuit has exactly one literal TCP relay endpoint and one authenticated
// relay identity. AddrInfo carries the destination identity separately.
func relayAddress(addr ma.Multiaddr) (ma.Multiaddr, peer.ID, bool) {
	if len(addr) != 4 || !tcpAddress(addr[:2]) || addr[2].Protocol().Code != ma.P_P2P || addr[3].Protocol().Code != ma.P_CIRCUIT || len(addr[2].RawValue()) > 128 {
		return nil, "", false
	}
	id, err := peer.IDFromBytes(addr[2].RawValue())
	return addr[:2], id, err == nil && id.Validate() == nil
}

func contentAddresses(addrs []ma.Multiaddr) []ma.Multiaddr {
	out := make([]ma.Multiaddr, 0, min(len(addrs), 8))
	for _, addr := range addrs {
		endpoint, _, relay := relayAddress(addr)
		if publicAddress(addr) || (relay && publicAddress(endpoint)) {
			out = append(out, addr)
			if len(out) == 8 {
				break
			}
		}
	}
	return out
}

func publicAddresses(addrs []ma.Multiaddr) []ma.Multiaddr {
	out := make([]ma.Multiaddr, 0, min(len(addrs), 8))
	for _, addr := range addrs {
		if publicAddress(addr) {
			out = append(out, addr)
			if len(out) == 8 {
				break
			}
		}
	}
	return out
}

type dialGate struct {
	mu      sync.RWMutex
	trusted map[peer.ID]bool
	relays  map[peer.ID]map[string]bool
	max     int
	filter  func([]ma.Multiaddr) []ma.Multiaddr
}

func (g *dialGate) trustRelay(info peer.AddrInfo) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.relays == nil {
		g.relays = make(map[peer.ID]map[string]bool)
	}
	endpoints := make(map[string]bool, len(info.Addrs))
	for _, addr := range info.Addrs {
		endpoints[string(addr.Bytes())] = true
	}
	g.relays[info.ID] = endpoints
}

func (g *dialGate) trust(id peer.ID) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.trusted[id] && len(g.trusted) >= g.max {
		return false
	}
	g.trusted[id] = true
	return true
}

func (*dialGate) InterceptPeerDial(peer.ID) bool { return true }
func (g *dialGate) InterceptAddrDial(id peer.ID, addr ma.Multiaddr) bool {
	if endpoint, relay, ok := relayAddress(addr); ok {
		// Trust belongs to the relay endpoint's identity, never to the
		// destination. Referrals cannot substitute arbitrary private endpoints
		// by naming a trusted relay identity.
		if relay == id {
			return false
		}
		g.mu.RLock()
		configured := g.relays[relay][string(endpoint.Bytes())]
		g.mu.RUnlock()
		if configured {
			return true
		}
		if g.filter != nil {
			return len(g.filter([]ma.Multiaddr{endpoint})) != 0
		}
		return publicAddress(endpoint)
	}
	if _, err := addr.ValueForProtocol(ma.P_CIRCUIT); err == nil {
		return false
	}
	g.mu.RLock()
	trusted := g.trusted[id] || g.relays[id][string(addr.Bytes())]
	g.mu.RUnlock()
	if trusted {
		return true
	}
	if g.filter != nil {
		return len(g.filter([]ma.Multiaddr{addr})) != 0
	}
	return publicAddress(addr)
}
func (*dialGate) InterceptAccept(network.ConnMultiaddrs) bool { return true }
func (*dialGate) InterceptSecured(network.Direction, peer.ID, network.ConnMultiaddrs) bool {
	return true
}
func (*dialGate) InterceptUpgraded(network.Conn) (bool, control.DisconnectReason) {
	return true, 0
}

// Keep the relay connection while simultaneous direct dials may also create
// an ordinary inbound connection. The system connection cap still applies.
const contentConnectionsPerPeer = 3

func resourceManager(peers int) (network.ResourceManager, error) {
	return resourceManagerWithPeerLimit(peers, contentConnectionsPerPeer)
}

func resourceManagerWithPeerLimit(peers, perPeer int) (network.ResourceManager, error) {
	limits := rcmgr.PartialLimitConfig{
		System: rcmgr.ResourceLimits{
			Conns: rcmgr.LimitVal(peers), ConnsInbound: rcmgr.LimitVal(peers), ConnsOutbound: rcmgr.LimitVal(peers),
			Streams: rcmgr.LimitVal(8 * peers), FD: rcmgr.LimitVal(peers), Memory: rcmgr.LimitVal64(64 << 20),
		},
		PeerDefault: rcmgr.ResourceLimits{Conns: rcmgr.LimitVal(perPeer), Streams: 16, Memory: rcmgr.LimitVal64(8 << 20)},
	}.Build(rcmgr.DefaultLimits.AutoScale())
	return rcmgr.NewResourceManager(rcmgr.NewFixedLimiter(limits))
}
