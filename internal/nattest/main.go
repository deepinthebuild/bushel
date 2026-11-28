// Command nattest exercises the daemon behind real Linux NAT/firewall boundaries.
// It is an opt-in integration test and never connects its namespaces to the host.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	retryExitCode = 75 // Keep retryable misses distinct from Go panic exit status.
	publicIP      = "11.231.0.1"
	aWAN          = "11.231.0.2"
	bWAN          = "11.231.0.3"
)

func main() {
	var err error
	if len(os.Args) > 1 && os.Args[1] == "client" {
		err = client(os.Args[2:])
	} else {
		err = run(os.Args[1:])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		var retry *retryable
		if errors.As(err, &retry) {
			os.Exit(retryExitCode)
		}
		os.Exit(1)
	}
}

// The same client runs inside each namespace. Only a seed and digest identity
// cross the coordination boundary; blob bytes travel through REAPI and Bitswap.
type retryable struct{ error }

func client(args []string) error {
	fs := flag.NewFlagSet("client", flag.ContinueOnError)
	op := fs.String("operation", "probe", "probe, upload, missing, read, cached, unavailable, or blocked")
	seed := fs.Uint("seed", 1, "deterministic fixture seed")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	if *op == "blocked" {
		c, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", net.JoinHostPort(aWAN, "8981"))
		if err == nil {
			c.Close()
			return errors.New("unsolicited connection crossed the NAT firewall")
		}
		return nil
	}
	c, err := grpc.NewClient("127.0.0.1:8980", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer c.Close()
	if *op == "probe" {
		_, err := repb.NewCapabilitiesClient(c).GetCapabilities(ctx, &repb.GetCapabilitiesRequest{})
		if status.Code(err) == codes.Unavailable || status.Code(err) == codes.DeadlineExceeded {
			return &retryable{err}
		}
		return err
	}
	data := make([]byte, 3<<20)
	x := uint32(*seed)
	for i := range data {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		data[i] = byte(x)
	}
	hash := sha256.Sum256(data)
	digest := &repb.Digest{Hash: hex.EncodeToString(hash[:]), SizeBytes: int64(len(data))}
	cas := repb.NewContentAddressableStorageClient(c)
	if *op == "upload" {
		resp, err := cas.BatchUpdateBlobs(ctx, &repb.BatchUpdateBlobsRequest{Requests: []*repb.BatchUpdateBlobsRequest_Request{{Digest: digest, Data: data}}})
		if err != nil {
			return err
		}
		if len(resp.Responses) != 1 || resp.Responses[0].Status == nil || resp.Responses[0].Status.Code != 0 {
			return fmt.Errorf("upload failed: %v", resp)
		}
		return nil
	}
	if *op != "missing" && *op != "read" && *op != "cached" && *op != "unavailable" {
		return errors.New("unknown client operation")
	}
	presence := func(wantMissing int) error {
		result, err := cas.FindMissingBlobs(ctx, &repb.FindMissingBlobsRequest{BlobDigests: []*repb.Digest{digest}})
		if err != nil {
			return err
		}
		if len(result.MissingBlobDigests) != wantMissing {
			return fmt.Errorf("expected %d local misses, got %d", wantMissing, len(result.MissingBlobDigests))
		}
		if wantMissing == 1 && (result.MissingBlobDigests[0].Hash != digest.Hash || result.MissingBlobDigests[0].SizeBytes != digest.SizeBytes) {
			return errors.New("presence query returned a different identity")
		}
		return nil
	}
	switch *op {
	case "missing":
		return presence(1)
	case "cached":
		if err := presence(0); err != nil {
			return err
		}
	case "unavailable":
		if err := presence(1); err != nil {
			return err
		}
	}
	resp, err := cas.BatchReadBlobs(ctx, &repb.BatchReadBlobsRequest{Digests: []*repb.Digest{digest}})
	if err != nil {
		if *op == "read" && status.Code(err) == codes.DeadlineExceeded {
			return &retryable{err}
		}
		return err
	}
	if len(resp.Responses) != 1 || resp.Responses[0].Status == nil {
		return errors.New("invalid batch-read response")
	}
	item := resp.Responses[0]
	if item.GetDigest().GetHash() != digest.Hash || item.GetDigest().GetSizeBytes() != digest.SizeBytes {
		return errors.New("read returned a different identity")
	}
	code := codes.Code(item.Status.Code)
	if *op == "unavailable" {
		if (code != codes.NotFound && code != codes.DeadlineExceeded) || len(item.Data) != 0 {
			return fmt.Errorf("expected a missing/deadline item without data, got %s", code)
		}
		return presence(1)
	}
	if *op == "read" && (code == codes.NotFound || code == codes.DeadlineExceeded) {
		return &retryable{fmt.Errorf("peer content unavailable: %s", code)}
	}
	if code != codes.OK || !bytes.Equal(item.Data, data) {
		return errors.New("peer-backed response did not contain the expected verified bytes")
	}
	return presence(0)
}

type lab struct {
	ctx                context.Context
	prefix             string
	dir                string
	daemon             string
	self               string
	namespaces         []string
	children           map[string]*child
	link               int
	postRestartUpgrade bool
}

type child struct {
	cmd  *exec.Cmd
	done chan error
	log  *os.File
}

func command(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "sudo", append([]string{"-n"}, args...)...)
	cmd.WaitDelay = 2 * time.Second
	out, err := cmd.CombinedOutput()
	if err != nil {
		return out, fmt.Errorf("%s: %w: %s", strings.Join(args, " "), err, out)
	}
	return out, nil
}

func (l *lab) ns(name string) string { return l.prefix + "-" + name }

func (l *lab) in(name string, args ...string) ([]byte, error) {
	return command(l.ctx, append([]string{"ip", "netns", "exec", l.ns(name)}, args...)...)
}

func (l *lab) ip(name string, args ...string) error {
	_, err := command(l.ctx, append([]string{"ip", "-n", l.ns(name)}, args...)...)
	return err
}

func (l *lab) wire(left, leftName, right, rightName string) error {
	l.link++
	a, b := fmt.Sprintf("%sx%d", l.prefix, l.link), fmt.Sprintf("%sy%d", l.prefix, l.link)
	if _, err := command(l.ctx, "ip", "link", "add", a, "type", "veth", "peer", "name", b); err != nil {
		return err
	}
	steps := [][]string{
		{"ip", "link", "set", a, "netns", l.ns(left)},
		{"ip", "link", "set", b, "netns", l.ns(right)},
		{"ip", "-n", l.ns(left), "link", "set", a, "name", leftName},
		{"ip", "-n", l.ns(right), "link", "set", b, "name", rightName},
		{"ip", "-n", l.ns(left), "link", "set", leftName, "up"},
		{"ip", "-n", l.ns(right), "link", "set", rightName, "up"},
	}
	for _, step := range steps {
		if _, err := command(l.ctx, step...); err != nil {
			// If movement failed, remove a remaining host-side end as well.
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, _ = command(cleanup, "ip", "link", "delete", a)
			_, _ = command(cleanup, "ip", "link", "delete", b)
			cancel()
			return err
		}
	}
	return nil
}

func (l *lab) setup() error {
	for _, name := range []string{"public", "ra", "rb", "a", "b"} {
		if _, err := command(l.ctx, "ip", "netns", "add", l.ns(name)); err != nil {
			return err
		}
		l.namespaces = append(l.namespaces, name)
		if err := l.ip(name, "link", "set", "lo", "up"); err != nil {
			return err
		}
	}
	if err := l.ip("public", "link", "add", "br0", "type", "bridge"); err != nil {
		return err
	}
	if err := l.ip("public", "link", "set", "br0", "up"); err != nil {
		return err
	}
	if err := l.ip("public", "addr", "add", publicIP+"/24", "dev", "br0"); err != nil {
		return err
	}
	for i, name := range []string{"a", "b"} {
		router := "r" + name
		wan := []string{aWAN, bWAN}[i]
		lan := fmt.Sprintf("10.231.%d.", i+1)
		if err := l.wire("public", "p"+name, router, "wan0"); err != nil {
			return err
		}
		if err := l.wire(router, "lan0", name, "eth0"); err != nil {
			return err
		}
		for _, step := range []struct {
			ns   string
			args []string
		}{
			{"public", []string{"link", "set", "p" + name, "master", "br0"}},
			{router, []string{"addr", "add", wan + "/24", "dev", "wan0"}},
			{router, []string{"addr", "add", lan + "1/24", "dev", "lan0"}},
			{name, []string{"addr", "add", lan + "2/24", "dev", "eth0"}},
			{name, []string{"route", "add", "default", "via", lan + "1"}},
		} {
			if err := l.ip(step.ns, step.args...); err != nil {
				return err
			}
		}
		for _, args := range [][]string{
			{"sysctl", "-q", "-w", "net.ipv4.ip_forward=1"},
			{"iptables", "-w", "-P", "FORWARD", "DROP"},
			{"iptables", "-w", "-A", "FORWARD", "-m", "conntrack", "--ctstate", "INVALID", "-j", "DROP"},
			// Drop a SYN that arrives before the simultaneous outbound mapping.
			// Without this, the router itself resets the connection as a local port.
			{"iptables", "-w", "-A", "INPUT", "-i", "wan0", "-j", "DROP"},
			{"iptables", "-w", "-A", "FORWARD", "-i", "lan0", "-o", "wan0", "-j", "ACCEPT"},
			{"iptables", "-w", "-A", "FORWARD", "-i", "wan0", "-o", "lan0", "-m", "conntrack", "--ctstate", "ESTABLISHED,RELATED", "-j", "ACCEPT"},
			{"iptables", "-w", "-t", "nat", "-A", "POSTROUTING", "-o", "wan0", "-j", "SNAT", "--to-source", wan},
		} {
			if _, err := l.in(router, args...); err != nil {
				return err
			}
		}
	}
	return nil
}

func (l *lab) direct(block bool) error {
	for i, router := range []string{"ra", "rb"} {
		args := []string{"iptables", "-w", "-D", "FORWARD", "-d", []string{bWAN, aWAN}[i], "-j", "DROP"}
		if block {
			args = []string{"iptables", "-w", "-I", "FORWARD", "1", "-d", []string{bWAN, aWAN}[i], "-j", "DROP"}
		}
		if _, err := l.in(router, args...); err != nil {
			return err
		}
	}
	return nil
}

func (l *lab) request(ctx context.Context, name, operation string, seed int) error {
	_, err := command(ctx, "ip", "netns", "exec", l.ns(name), l.self, "client", "-operation="+operation, "-seed="+strconv.Itoa(seed))
	return err
}

func eventually(ctx context.Context, what string, f func() error) error {
	var last error
	for {
		if last = f(); last == nil {
			return nil
		}
		var exit *exec.ExitError
		if errors.As(last, &exit) && exit.ExitCode() != retryExitCode {
			return fmt.Errorf("%s: %w", what, last)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w (last attempt: %v)", what, ctx.Err(), last)
		case <-time.After(time.Second):
		}
	}
}

func (l *lab) start(name string, port int, extra ...string) (peer.ID, error) {
	log, err := os.OpenFile(filepath.Join(l.dir, name+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return "", err
	}
	args := []string{"-n", "ip", "netns", "exec", l.ns(name), "sudo", "-n", "-u", "#" + strconv.Itoa(os.Getuid()), "-g", "#" + strconv.Itoa(os.Getgid()), "--", "env", "GOLOG_LOG_LEVEL=error,p2p-holepunch=debug,autorelay=debug", l.daemon,
		"-discovery=false", "-data-dir=" + filepath.Join(l.dir, name), "-local-storage-bytes=16777216", "-staging-bytes=67108864", "-request-timeout=10s", "-p2p-listen=/ip4/0.0.0.0/tcp/" + strconv.Itoa(port)}
	cmd := exec.CommandContext(l.ctx, "sudo", append(args, extra...)...)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		log.Close()
		return "", err
	}
	c := &child{cmd: cmd, log: log, done: make(chan error, 1)}
	l.children[name] = c
	go func() { c.done <- cmd.Wait() }()
	ctx, cancel := context.WithTimeout(l.ctx, 30*time.Second)
	defer cancel()
	if err := eventually(ctx, "daemon readiness", func() error { return l.request(ctx, name, "probe", 0) }); err != nil {
		return "", err
	}
	data, err := os.ReadFile(filepath.Join(l.dir, name, "identity.key"))
	if err != nil {
		return "", err
	}
	key, err := crypto.UnmarshalPrivateKey(data)
	if err != nil {
		return "", err
	}
	return peer.IDFromPrivateKey(key)
}

func (l *lab) signal(name, signal string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := command(ctx, "ip", "netns", "pids", l.ns(name))
	if err != nil {
		return err
	}
	for _, value := range strings.Fields(string(out)) {
		pid, err := strconv.Atoi(value)
		if err != nil || pid <= 1 {
			return errors.New("invalid namespace process ID")
		}
		_, _ = command(ctx, "kill", "-"+signal, strconv.Itoa(pid))
	}
	return nil
}

func (l *lab) stopped(name string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := command(ctx, "ip", "netns", "pids", l.ns(name))
	if err != nil {
		return err
	}
	if len(bytes.TrimSpace(out)) != 0 {
		return fmt.Errorf("daemon processes remain in namespace %s", name)
	}
	return nil
}

func (l *lab) stop(name string) error {
	c := l.children[name]
	if c == nil {
		return nil
	}
	defer c.log.Close()
	defer delete(l.children, name)
	termErr := l.signal(name, "TERM")
	select {
	case <-c.done:
		return l.stopped(name)
	case <-time.After(10 * time.Second):
	}
	killErr := l.signal(name, "KILL")
	_ = c.cmd.Process.Kill()
	select {
	case <-c.done:
		return l.stopped(name)
	case <-time.After(5 * time.Second):
		return errors.Join(termErr, killErr, fmt.Errorf("daemon %s did not stop after SIGKILL", name))
	}
}

func (l *lab) close() error {
	var errs []error
	for _, name := range l.namespaces {
		errs = append(errs, l.stop(name), l.signal(name, "KILL"))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := command(ctx, "ip", "netns", "delete", l.ns(name))
		errs = append(errs, err)
		cancel()
	}
	return errors.Join(errs...)
}

func (l *lab) fetch(seed int) error {
	if err := l.request(l.ctx, "a", "upload", seed); err != nil {
		return err
	}
	if err := l.request(l.ctx, "b", "missing", seed); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(l.ctx, 75*time.Second)
	defer cancel()
	return eventually(ctx, "fresh peer read", func() error { return l.request(ctx, "b", "read", seed) })
}

func (l *lab) directExercise() error {
	relayID, err := l.start("public", 8981, "-relay-service", "-reachability=public")
	if err != nil {
		return err
	}
	relay := "/ip4/" + publicIP + "/tcp/8981/p2p/" + relayID.String()
	aID, err := l.start("a", 8981, "-reachability=private", "-relay="+relay)
	if err != nil {
		return err
	}
	if err := l.request(l.ctx, "b", "blocked", 0); err != nil {
		return err
	}
	aRelay := relay + "/p2p-circuit/p2p/" + aID.String()
	if _, err := l.start("b", 8981, "-reachability=private", "-relay="+relay, "-peer="+aRelay); err != nil {
		return err
	}
	if err := l.fetch(6); err != nil {
		return err
	}
	return l.finishDirect(7)
}

func (l *lab) exercise() error {
	relayID, err := l.start("public", 8981, "-relay-service", "-reachability=public")
	if err != nil {
		return err
	}
	relay := "/ip4/" + publicIP + "/tcp/8981/p2p/" + relayID.String()
	aID, err := l.start("a", 8981, "-reachability=private", "-relay="+relay)
	if err != nil {
		return err
	}
	if err := l.request(l.ctx, "b", "blocked", 0); err != nil {
		return err
	}
	if err := l.direct(true); err != nil {
		return err
	}
	aRelay := relay + "/p2p-circuit/p2p/" + aID.String()
	if _, err := l.start("b", 8981, "-reachability=private", "-relay="+relay, "-peer="+aRelay); err != nil {
		return err
	}
	if err := l.fetch(1); err != nil {
		return err
	}
	fmt.Println("PASS: verified relay transfer across two NATs, cached locally")
	if err := l.stop("public"); err != nil {
		return err
	}
	if err := l.request(l.ctx, "b", "cached", 1); err != nil {
		return err
	}
	if err := l.request(l.ctx, "a", "upload", 2); err != nil {
		return err
	}
	if err := l.request(l.ctx, "b", "unavailable", 2); err != nil {
		return err
	}
	if got, err := l.start("public", 8981, "-relay-service", "-reachability=public"); err != nil || got != relayID {
		return fmt.Errorf("relay restart changed identity or failed: %v", err)
	}
	if err := l.fetch(2); err != nil {
		return err
	}
	fmt.Println("PASS: relay loss preserves cached reads; reservations recover after restart")
	if err := l.stop("a"); err != nil {
		return err
	}
	if got, err := l.start("a", 8984, "-reachability=private", "-relay="+relay); err != nil || got != aID {
		return fmt.Errorf("provider rebinding changed identity or failed: %v", err)
	}
	if err := l.fetch(3); err != nil {
		return err
	}
	fmt.Println("PASS: provider survives changed listener/NAT port with stable identity")
	if !l.postRestartUpgrade {
		return nil
	}
	if err := l.stop("b"); err != nil {
		return err
	}
	if err := l.direct(false); err != nil {
		return err
	}
	if _, err := l.start("b", 8981, "-reachability=private", "-relay="+relay, "-peer="+aRelay); err != nil {
		return err
	}
	if err := l.fetch(4); err != nil {
		return err
	}
	return l.finishDirect(5)
}

func (l *lab) finishDirect(seed int) error {
	// Reusing a listener after restart can retain an old simultaneous TCP dial
	// and TIME_WAIT tuple. Allow the bounded retries to outlast that state.
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Minute)
	err := eventually(ctx, "direct TCP upgrade", func() error {
		out, err := command(ctx, "ip", "netns", "exec", l.ns("b"), "ss", "-H", "-tn", "state", "established", "dst", aWAN)
		if err != nil {
			return err
		}
		if len(bytes.TrimSpace(out)) == 0 {
			return errors.New("no direct connection yet")
		}
		return nil
	})
	cancel()
	if err != nil {
		return err
	}
	if err := l.stop("public"); err != nil {
		return err
	}
	if err := l.fetch(seed); err != nil {
		return err
	}
	fmt.Println("PASS: hole-punched direct connection serves a fresh blob after relay shutdown")
	return nil
}

func run(args []string) error {
	fs := flag.NewFlagSet("nattest", flag.ContinueOnError)
	daemon := fs.String("daemon", "", "daemon launcher produced by bazel run --script_path")
	postRestart := fs.Bool("post-restart-upgrade", false, "diagnostic: require direct upgrade in the same topology after peer/relay restarts")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if runtime.GOOS != "linux" || *daemon == "" {
		return errors.New("this opt-in test requires Linux, sudo without a password, iproute2, iptables, and -daemon")
	}
	path, err := filepath.Abs(*daemon)
	if err != nil {
		return err
	}
	if _, err := os.Stat(path); err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signalCtx, 8*time.Minute)
	defer cancel()
	if err := runLab(ctx, path, self, *postRestart, (*lab).exercise); err != nil {
		return err
	}
	if *postRestart {
		return nil
	}
	// A fresh topology keeps the direct-upgrade assertion independent of the
	// previous scenario's retained TCP sockets, conntrack state and identities.
	return runLab(ctx, path, self, false, (*lab).directExercise)
}

func runLab(ctx context.Context, daemon, self string, postRestart bool, exercise func(*lab) error) (err error) {
	dir, err := os.MkdirTemp("", "bushel-nat-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	var nonce [3]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	l := &lab{ctx: ctx, prefix: "bs" + hex.EncodeToString(nonce[:]), dir: dir, daemon: daemon, self: self, children: make(map[string]*child), postRestartUpgrade: postRestart}
	defer func() { err = errors.Join(err, l.close()) }()
	if err := l.setup(); err != nil {
		return err
	}
	if err := exercise(l); err != nil {
		for _, name := range []string{"public", "a", "b"} {
			f, openErr := os.Open(filepath.Join(dir, name+".log"))
			if openErr == nil {
				if info, statErr := f.Stat(); statErr == nil && info.Size() > 32<<10 {
					_, _ = f.Seek(info.Size()-(32<<10), io.SeekStart)
				}
				fmt.Fprintf(os.Stderr, "daemon %s log:\n", name)
				_, _ = io.Copy(os.Stderr, io.LimitReader(f, 32<<10))
				f.Close()
			}
		}
		return err
	}
	return nil
}
