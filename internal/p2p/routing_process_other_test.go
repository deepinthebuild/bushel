//go:build !linux && !windows

package p2p

type routingProcessStats struct {
	readBytes, writeBytes  uint64
	resident, peakResident uint64
}

func readRoutingProcessStats() (routingProcessStats, bool) { return routingProcessStats{}, false }
