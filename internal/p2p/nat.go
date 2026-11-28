package p2p

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/host/autorelay"
	"github.com/libp2p/go-libp2p/p2p/host/eventbus"
	relay "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	"github.com/libp2p/go-libp2p/p2p/protocol/holepunch"
	ma "github.com/multiformats/go-multiaddr"
)

func validateNAT(cfg Config) error {
	if cfg.Reachability != network.ReachabilityUnknown && cfg.Reachability != network.ReachabilityPublic && cfg.Reachability != network.ReachabilityPrivate {
		return errors.New("invalid reachability")
	}
	if len(cfg.Relays) > 4 {
		return errors.New("at most four relay candidates are allowed")
	}
	seen := make(map[peer.ID]bool, len(cfg.Relays))
	for _, info := range cfg.Relays {
		if _, err := peer.IDFromBytes([]byte(info.ID)); err != nil || len(info.ID) > 128 || seen[info.ID] || len(info.Addrs) == 0 || len(info.Addrs) > 8 {
			return errors.New("invalid or duplicate relay candidate")
		}
		seen[info.ID] = true
		for _, addr := range info.Addrs {
			// Explicit relays may be on a private network, but cannot redirect
			// us through DNS, another relay, or an unsupported transport.
			if !tcpAddress(addr) {
				return errors.New("relay candidates need literal IP/TCP addresses")
			}
		}
	}
	return nil
}

func natOptions(cfg Config, gate *dialGate, capture holepunch.Option) []libp2p.Option {
	opts := []libp2p.Option{libp2p.EnableRelay()}
	if !cfg.disableHolePunch {
		opts = append(opts, libp2p.EnableHolePunching(holepunch.WithAddrFilter(holePunchFilter{gate}), holepunch.DirectDialTimeout(5*time.Second), capture))
	}
	if cfg.NATPortMap {
		opts = append(opts, libp2p.NATPortMap())
	}
	switch cfg.Reachability {
	case network.ReachabilityPublic:
		opts = append(opts, libp2p.ForceReachabilityPublic())
	case network.ReachabilityPrivate:
		opts = append(opts, libp2p.ForceReachabilityPrivate())
	}
	if len(cfg.Relays) != 0 {
		opts = append(opts, libp2p.EnableAutoRelayWithStaticRelays(cfg.Relays,
			autorelay.WithNumRelays(min(2, len(cfg.Relays))), autorelay.WithMinCandidates(1),
			autorelay.WithBootDelay(0), autorelay.WithBackoff(time.Minute), autorelay.WithMinInterval(30*time.Second)))
	}
	if cfg.RelayService {
		resources := relay.DefaultResources()
		resources.MaxReservations, resources.MaxReservationsPerIP, resources.MaxReservationsPerASN = 16, 4, 16
		resources.MaxCircuits = 2
		resources.Limit = &relay.RelayLimit{Duration: 5 * time.Minute, Data: 64 << 20}
		opts = append(opts, libp2p.EnableRelayService(relay.WithResources(resources), relay.WithACL(&relayAdmission{})),
			libp2p.EnableNATService(), libp2p.AutoNATServiceRateLimit(16, 2, time.Minute))
	}
	return opts
}

// applicationHost permits bounded relay connections for Bushel streams. The
// underlying host still prefers direct connections and owns DCUtR and AutoRelay.
// Relay limits remain enforced by the remote relay; this only opts protocols in.
type applicationHost struct{ host.Host }

func (h applicationHost) NewStream(ctx context.Context, id peer.ID, protocols ...protocol.ID) (network.Stream, error) {
	return h.Host.NewStream(network.WithAllowLimitedConn(ctx, "Bushel permits bounded relay transfers"), id, protocols...)
}

func (h applicationHost) Connect(ctx context.Context, info peer.AddrInfo) error {
	return h.Host.Connect(network.WithAllowLimitedConn(ctx, "Bushel permits bounded relay transfers"), info)
}

// DCUtR proposals are untrusted input. Apply the same direct-address gate used
// by ordinary dials, and never advertise private addresses to untrusted peers.
type holePunchFilter struct{ gate *dialGate }

func (f holePunchFilter) FilterLocal(id peer.ID, addrs []ma.Multiaddr) []ma.Multiaddr {
	return f.FilterRemote(id, addrs)
}

func (f holePunchFilter) FilterRemote(id peer.ID, addrs []ma.Multiaddr) []ma.Multiaddr {
	out := make([]ma.Multiaddr, 0, min(8, len(addrs)))
	for _, addr := range addrs {
		if tcpAddress(addr) && f.gate.InterceptAddrDial(id, addr) {
			out = append(out, addr)
			if len(out) == 8 {
				break
			}
		}
	}
	return out
}

// Relay admission is process-local: a rolling minute allows 32 reservation or
// circuit attempts in total and four from any one identity. Charge before the
// upstream reservation/circuit checks, including failures. Keeping one bounded
// history avoids an unbounded per-peer rate-limit map under identity churn.
type relayCharge struct {
	at time.Time
	id peer.ID
}

type relayBudget struct {
	charges []relayCharge
	last    time.Time
}

func (b *relayBudget) allow(now time.Time, id peer.ID) bool {
	if id.Validate() != nil {
		return false
	}
	if now.Before(b.last) {
		now = b.last
	}
	b.last = now
	first := 0
	for first < len(b.charges) && !b.charges[first].at.Add(time.Minute).After(now) {
		first++
	}
	copy(b.charges, b.charges[first:])
	b.charges = b.charges[:len(b.charges)-first]
	if len(b.charges) == 32 {
		return false
	}
	count := 0
	for _, charge := range b.charges {
		if charge.id == id {
			count++
		}
	}
	if count == 4 {
		return false
	}
	b.charges = append(b.charges, relayCharge{now, id})
	return true
}

type relayAdmission struct {
	mu     sync.Mutex
	budget relayBudget
}

func (a *relayAdmission) AllowReserve(id peer.ID, _ ma.Multiaddr) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.budget.allow(time.Now(), id)
}

func (a *relayAdmission) AllowConnect(id peer.ID, _ ma.Multiaddr, _ peer.ID) bool {
	return a.AllowReserve(id, nil)
}

func (n *Node) watchReachability() error {
	sub, err := n.host.EventBus().Subscribe([]any{new(event.EvtLocalAddressesUpdated), new(event.EvtLocalReachabilityChanged)}, eventbus.BufSize(4))
	if err != nil {
		return err
	}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		defer sub.Close()
		for {
			select {
			case <-n.ctx.Done():
				return
			case value, ok := <-sub.Out():
				if !ok {
					return
				}
				switch e := value.(type) {
				case event.EvtLocalReachabilityChanged:
					slog.Info("Bushel reachability changed", "reachability", e.Reachability.String())
				case event.EvtLocalAddressesUpdated:
					slog.Info("Bushel peer addresses updated", "peer", n.ID(), "addresses", n.Addrs())
				}
			}
		}
	}()
	return nil
}
