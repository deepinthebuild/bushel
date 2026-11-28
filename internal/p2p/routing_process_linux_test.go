package p2p

import (
	"os"
	"strconv"
	"strings"
)

type routingProcessStats struct {
	readBytes, writeBytes  uint64
	resident, peakResident uint64
}

func readRoutingProcessStats() (routingProcessStats, bool) {
	io, err := os.ReadFile("/proc/self/io")
	if err != nil {
		return routingProcessStats{}, false
	}
	status, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return routingProcessStats{}, false
	}
	parse := func(data []byte, key string) (uint64, bool) {
		for line := range strings.SplitSeq(string(data), "\n") {
			name, value, ok := strings.Cut(line, ":")
			if !ok || name != key {
				continue
			}
			fields := strings.Fields(value)
			if len(fields) == 0 {
				return 0, false
			}
			n, err := strconv.ParseUint(fields[0], 10, 64)
			return n, err == nil
		}
		return 0, false
	}
	read, a := parse(io, "read_bytes")
	write, b := parse(io, "write_bytes")
	rss, c := parse(status, "VmRSS")
	peak, d := parse(status, "VmHWM")
	return routingProcessStats{read, write, rss * 1024, peak * 1024}, a && b && c && d
}
