package p2p

import (
	"sync"

	bsnetwork "github.com/ipfs/boxo/bitswap/network"
	"github.com/ipfs/boxo/bitswap/network/bsnet"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// Boxo normally ignores limited relay connections. Bushel deliberately permits
// them: quotas may interrupt a transfer, but verified content can still be
// fetched when a direct connection is impossible. Use its exported event manager
// to include these peers without changing upstream code or connection limits.
func newBitswapNetwork(h host.Host, prefix protocol.ID) bsnetwork.BitSwapNetwork {
	events := bsnetwork.NewConnectEventManager()
	view := &bitswapNetworkView{Network: h.Network(), events: events, notifiees: make(map[network.Notifiee]*bitswapNotifiee)}
	return bsnet.NewFromIpfsHost(bitswapHost{Host: h, view: view}, bsnet.Prefix(prefix),
		bsnet.SupportedProtocols([]protocol.ID{bsnet.ProtocolBitswap}), bsnet.WithConnectEventManager(events))
}

type bitswapHost struct {
	host.Host
	view *bitswapNetworkView
}

func (h bitswapHost) Network() network.Network { return h.view }

type bitswapNetworkView struct {
	network.Network
	events    *bsnetwork.ConnectEventManager
	mu        sync.Mutex
	notifiees map[network.Notifiee]*bitswapNotifiee
}

func (v *bitswapNetworkView) Connectedness(id peer.ID) network.Connectedness {
	state := v.Network.Connectedness(id)
	if state == network.Limited {
		return network.Connected
	}
	return state
}

func (v *bitswapNetworkView) Notify(n network.Notifiee) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if _, exists := v.notifiees[n]; exists {
		return
	}
	wrapped := &bitswapNotifiee{Notifiee: n, view: v}
	v.notifiees[n] = wrapped
	v.Network.Notify(wrapped)
	// Boxo's startup pass covers direct connections, while this pass covers
	// reservations/dials that completed before the Bitswap service started.
	for _, conn := range v.Network.Conns() {
		if conn.Stat().Limited {
			v.events.Connected(conn.RemotePeer())
		}
	}
}

func (v *bitswapNetworkView) StopNotify(n network.Notifiee) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if wrapped, exists := v.notifiees[n]; exists {
		v.Network.StopNotify(wrapped)
		delete(v.notifiees, n)
	}
}

type bitswapNotifiee struct {
	network.Notifiee
	view *bitswapNetworkView
}

func (n *bitswapNotifiee) Connected(_ network.Network, conn network.Conn) {
	if conn.Stat().Limited {
		n.view.events.Connected(conn.RemotePeer())
		return
	}
	n.Notifiee.Connected(n.view, conn)
}

func (n *bitswapNotifiee) Disconnected(_ network.Network, conn network.Conn) {
	// Losing a direct or relayed connection is not a peer disconnect while
	// another usable connection remains. Preserve Boxo's duplicate handling.
	n.Notifiee.Disconnected(n.view, conn)
}
