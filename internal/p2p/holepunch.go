package p2p

import (
	"log/slog"
	"slices"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/protocol/holepunch"
)

const (
	holePunchInterval  = 15 * time.Second
	holePunchBackoff   = 5 * time.Minute
	holePunchPeerLimit = 128
)

type holePunchPeer struct {
	id    peer.ID
	ready bool
}

type holePunchAttempt struct {
	next     time.Time
	attempts uint8
}

// This schedule owns no I/O. Its inputs are the currently connected inbound
// relay peers, sorted by ID, and the local protocol readiness observation.
// Protocol churn does not erase backoff; disconnects do not refill global credit.
// One outstanding call and a global start interval also bound identity churn.
type holePunchSchedule struct {
	peers          map[peer.ID]holePunchAttempt
	active, cursor peer.ID
	next, last     time.Time
}

func (s *holePunchSchedule) clock(now time.Time) time.Time {
	if now.Before(s.last) {
		return s.last
	}
	s.last = now
	return now
}

func (s *holePunchSchedule) take(now time.Time, peers []holePunchPeer, localReady bool) (peer.ID, bool) {
	now = s.clock(now)
	peers = peers[:min(len(peers), holePunchPeerLimit)]
	if s.peers == nil {
		s.peers = make(map[peer.ID]holePunchAttempt)
	}
	connected := make(map[peer.ID]bool, len(peers))
	for _, p := range peers {
		connected[p.id] = true
		if _, ok := s.peers[p.id]; !ok {
			s.peers[p.id] = holePunchAttempt{}
		}
	}
	for id := range s.peers {
		if !connected[id] {
			delete(s.peers, id)
		}
	}
	if !localReady || s.active != "" || now.Before(s.next) || len(peers) == 0 {
		return "", false
	}
	start := 0
	for start < len(peers) && peers[start].id <= s.cursor {
		start++
	}
	for offset := range len(peers) {
		p := peers[(start+offset)%len(peers)]
		state := s.peers[p.id]
		if !p.ready || now.Before(state.next) {
			continue
		}
		state.attempts = min(state.attempts+1, 6)
		s.peers[p.id] = state
		s.active, s.cursor = p.id, p.id
		s.next = now.Add(holePunchInterval)
		return p.id, true
	}
	return "", false
}

func (s *holePunchSchedule) finish(now time.Time, id peer.ID) {
	if id != s.active || id == "" {
		return
	}
	now = s.clock(now)
	if state, ok := s.peers[id]; ok {
		delay := min(holePunchInterval<<min(max(1, state.attempts)-1, 5), holePunchBackoff)
		state.next = now.Add(delay)
		s.peers[id] = state
	}
	s.active = ""
}

func (n *Node) holePunchPeers() []holePunchPeer {
	ids := n.host.Network().Peers()
	slices.Sort(ids)
	ids = ids[:min(len(ids), n.maxPeers)]
	out := make([]holePunchPeer, 0, len(ids))
	for _, id := range ids {
		if n.host.Network().Connectedness(id) != network.Limited {
			continue
		}
		for _, conn := range n.host.Network().ConnsToPeer(id) {
			// DCUtR initiation belongs to the inbound side of the relay.
			if conn.Stat().Limited && conn.Stat().Direction == network.DirInbound {
				supported, err := n.host.Peerstore().SupportsProtocols(id, holepunch.Protocol)
				out = append(out, holePunchPeer{id, err == nil && len(supported) != 0})
				break
			}
		}
	}
	return out
}

// The upstream connection notifier can run before either DCUtR service is
// ready, and does not revisit an existing relay connection after Identify pushes
// newly available protocols. Polling also covers a missed local startup event.
func (n *Node) startHolePunchRetries(connect func(peer.ID) error, interval time.Duration) {
	if connect == nil {
		return
	}
	done := make(chan struct{})
	n.holePunchDone = done
	n.wg.Go(func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		var schedule holePunchSchedule
		for {
			select {
			case <-n.ctx.Done():
				return
			case now := <-ticker.C:
				ready := slices.Contains(n.host.Mux().Protocols(), holepunch.Protocol)
				id, ok := schedule.take(now, n.holePunchPeers(), ready)
				if !ok || n.ctx.Err() != nil {
					continue
				}
				// Exactly one call runs at a time. Its existing libp2p stream
				// and dial deadlines bound attempts; Node.Close terminates the
				// transport before waiting, then closes the service afterward.
				if err := connect(id); err != nil && n.ctx.Err() == nil {
					slog.Debug("DCUtR retry failed", "peer", id, "error", err)
				}
				schedule.finish(time.Now(), id)
			}
		}
	})
}
