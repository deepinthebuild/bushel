package main

import (
	"testing"

	"github.com/libp2p/go-libp2p/core/network"
)

func TestNATFlags(t *testing.T) {
	cfg, err := parse(nil)
	if err != nil || cfg.relayService || cfg.natPortMap || cfg.reachability != network.ReachabilityUnknown || len(cfg.relays) != 0 {
		t.Fatalf("unexpected NAT defaults: %+v %v", cfg, err)
	}
	cfg, err = parse([]string{"-reachability=private", "-nat-port-map", "-relay-service", "-relay=one", "-relay=two"})
	if err != nil || !cfg.relayService || !cfg.natPortMap || cfg.reachability != network.ReachabilityPrivate || len(cfg.relays) != 2 {
		t.Fatalf("NAT flags: %+v %v", cfg, err)
	}
	cfg, err = parse([]string{"-reachability=public"})
	if err != nil || cfg.reachability != network.ReachabilityPublic {
		t.Fatalf("public override: %+v %v", cfg, err)
	}
	for _, args := range [][]string{{"-reachability=invalid"}, {"-relay=a", "-relay=b", "-relay=c", "-relay=d", "-relay=e"}} {
		if _, err := parse(args); err == nil {
			t.Fatalf("accepted %v", args)
		}
	}
}
