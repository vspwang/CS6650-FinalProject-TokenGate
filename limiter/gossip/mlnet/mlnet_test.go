package mlnet

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"
)

func waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}

func mockCluster(t *testing.T, size, inbox int) []*Net {
	t.Helper()
	var network memberlist.MockNetwork
	transports := make([]*memberlist.MockTransport, size)
	for i := range transports {
		transports[i] = network.NewTransport(fmt.Sprintf("gw-%d", i+1))
	}
	nets := make([]*Net, size)
	var seed string
	for i := range nets {
		n, err := Start(Config{Name: fmt.Sprintf("gw-%d", i+1), Transport: transports[i], InboxSize: inbox, Seeds: []string{seed}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Close() })
		nets[i] = n
		if i == 0 {
			seed = n.Name() + "/" + n.Addr()
		}
	}
	if !waitFor(10*time.Second, func() bool {
		for _, n := range nets {
			if len(n.Alive()) != size {
				return false
			}
		}
		return true
	}) {
		t.Fatal("mock cluster did not converge")
	}
	return nets
}

func TestFullInboxDropsWithoutBlocking(t *testing.T) {
	nets := mockCluster(t, 2, 1)
	a, b := nets[0], nets[1]
	start := time.Now()
	for i := 0; i < 3; i++ {
		b.deliver([]byte("direct"))
	}
	if b.Stats().InboxDropped != 2 || time.Since(start) > time.Second {
		t.Fatalf("direct: dropped %d in %v, want 2 without blocking", b.Stats().InboxDropped, time.Since(start))
	}
	for i := 0; i < 50; i++ {
		if err := a.Send(b.Name(), []byte(fmt.Sprintf("m%d", i))); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	if !waitFor(5*time.Second, func() bool { return b.Stats().InboxDropped >= 50 }) {
		t.Fatalf("end to end: dropped %d, want >= 50 while nobody reads", b.Stats().InboxDropped)
	}
	time.Sleep(500 * time.Millisecond)
	if len(a.Alive()) != 2 || len(b.Alive()) != 2 {
		t.Fatalf("a full inbox must not disturb membership: a sees %v, b sees %v", a.Alive(), b.Alive())
	}
	t.Logf("RESULT full_inbox inbox_size=1 dropped=%d membership_intact=true", b.Stats().InboxDropped)
}

func TestMessagesArriveAndUnknownPeersAreRefused(t *testing.T) {
	nets := mockCluster(t, 3, 16)
	if err := nets[0].Send("gw-3", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-nets[2].Inbox():
		if string(m) != "hello" {
			t.Fatalf("got %q", m)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("message never arrived")
	}
	if err := nets[0].Send("gw-99", []byte("x")); !errors.Is(err, ErrUnknownPeer) || nets[0].Stats().UnknownPeer != 1 {
		t.Fatalf("send to an unknown peer: %v, stats %+v", err, nets[0].Stats())
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	return port
}

func TestJoinRetriesUntilTheSeedIsUp(t *testing.T) {
	port := freePort(t)
	seed := fmt.Sprintf("127.0.0.1:%d", port)
	late, err := Start(Config{Name: "gw-2", BindAddr: "127.0.0.1", Seeds: []string{seed}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = late.Close() })
	time.Sleep(400 * time.Millisecond)
	if late.Stats().Joined {
		t.Fatal("joined a seed that isn't running")
	}
	first, err := Start(Config{Name: "gw-1", BindAddr: "127.0.0.1", BindPort: port, Seeds: []string{seed}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = first.Close() })
	if !waitFor(10*time.Second, func() bool { return late.Stats().Joined && len(first.Alive()) == 2 && len(late.Alive()) == 2 }) {
		t.Fatalf("never joined after the seed came up: %+v", late.Stats())
	}
	t.Logf("RESULT join_retry attempts=%d joined=true", late.Stats().JoinAttempts)
	if late.Stats().JoinAttempts < 2 {
		t.Fatalf("expected retries, got %d attempts", late.Stats().JoinAttempts)
	}
}

func TestJoiningOnlyItselfIsNotAJoin(t *testing.T) {
	portA, portB := freePort(t), freePort(t)
	a, err := Start(Config{Name: "gw-1", BindAddr: "127.0.0.1", BindPort: portA,
		Seeds: []string{fmt.Sprintf("localhost:%d", portA), fmt.Sprintf("127.0.0.1:%d", portB)}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	time.Sleep(400 * time.Millisecond)
	b, err := Start(Config{Name: "gw-2", BindAddr: "127.0.0.1", BindPort: portB})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if !waitFor(10*time.Second, func() bool { return len(a.Alive()) == 2 && len(b.Alive()) == 2 }) {
		t.Fatalf("a node that reached only itself stopped retrying: a sees %v, b sees %v, a stats %+v", a.Alive(), b.Alive(), a.Stats())
	}
}

func TestAnEmptySeedListCountsAsJoined(t *testing.T) {
	var network memberlist.MockNetwork
	tr := network.NewTransport("gw-1")
	n, err := Start(Config{Name: "gw-1", Transport: tr, Seeds: []string{""}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if !waitFor(time.Second, func() bool { return n.Stats().Joined }) || n.Stats().JoinAttempts != 0 {
		t.Fatalf("an empty seed should mean nothing to join: %+v", n.Stats())
	}
}

func TestEmptyFieldsKeepMemberlistDefaults(t *testing.T) {
	var network memberlist.MockNetwork
	var got *memberlist.Config
	n, err := Start(Config{Name: "gw-1", Transport: network.NewTransport("gw-1"), Tweak: func(c *memberlist.Config) { got = c }})
	if err != nil {
		t.Fatal(err)
	}
	_ = n.Close()
	if got.BindAddr != "0.0.0.0" {
		t.Fatalf("an empty BindAddr replaced the default: %q", got.BindAddr)
	}
	n, err = Start(Config{Name: "gw-2", Transport: network.NewTransport("gw-2"), BindPort: 7946, AdvertiseAddr: "10.0.0.5", Tweak: func(c *memberlist.Config) { got = c }})
	if err != nil {
		t.Fatal(err)
	}
	_ = n.Close()
	if got.AdvertisePort != 7946 {
		t.Fatalf("an advertise address without a port must advertise the bind port, got %d", got.AdvertisePort)
	}
	if _, err := Start(Config{Name: "gw-3", Transport: network.NewTransport("gw-3"), AdvertiseAddr: "10.0.0.5"}); err == nil {
		t.Fatal("an advertise address with no port at all was accepted")
	}
}

type cuttable struct {
	*memberlist.MockTransport
	cut *atomic.Bool
}

func (c cuttable) WriteToAddress(b []byte, a memberlist.Address) (time.Time, error) {
	if c.cut.Load() {
		return time.Now(), nil
	}
	cp := append([]byte(nil), b...)
	go func() { _, _ = c.MockTransport.WriteToAddress(cp, a) }()
	return time.Now(), nil
}

func (c cuttable) WriteTo(b []byte, addr string) (time.Time, error) {
	return c.WriteToAddress(b, memberlist.Address{Addr: addr})
}

func (c cuttable) DialAddressTimeout(a memberlist.Address, d time.Duration) (net.Conn, error) {
	if c.cut.Load() {
		return nil, errors.New("partitioned")
	}
	return c.MockTransport.DialAddressTimeout(a, d)
}

func fast(c *memberlist.Config) {
	c.ProbeInterval = 50 * time.Millisecond
	c.ProbeTimeout = 25 * time.Millisecond
	c.SuspicionMult = 1
	c.SuspicionMaxTimeoutMult = 1
	c.GossipInterval = 20 * time.Millisecond
	c.GossipToTheDeadTime = 300 * time.Millisecond
}

func TestClusterMergesAgainAfterALongPartition(t *testing.T) {
	var network memberlist.MockNetwork
	var cut atomic.Bool
	ta, tb := network.NewTransport("gw-1"), network.NewTransport("gw-2")
	a, err := Start(Config{Name: "gw-1", Transport: cuttable{ta, &cut}, Tweak: fast, RejoinEvery: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	b, err := Start(Config{Name: "gw-2", Transport: cuttable{tb, &cut}, Tweak: fast, RejoinEvery: 200 * time.Millisecond, Seeds: []string{a.Name() + "/" + a.Addr()}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if !waitFor(5*time.Second, func() bool { return len(a.Alive()) == 2 && len(b.Alive()) == 2 }) {
		t.Fatal("never converged")
	}
	cut.Store(true)
	if !waitFor(5*time.Second, func() bool { return len(a.Alive()) == 1 && len(b.Alive()) == 1 }) {
		t.Fatalf("the partition was never noticed: a %v b %v", a.Alive(), b.Alive())
	}
	time.Sleep(time.Second)
	cut.Store(false)
	if !waitFor(5*time.Second, func() bool { return len(a.Alive()) == 2 && len(b.Alive()) == 2 }) {
		t.Fatalf("after the heal the cluster stayed split: a %v b %v", a.Alive(), b.Alive())
	}
}

func TestDuplicateNamesAreCounted(t *testing.T) {
	first, err := Start(Config{Name: "gw-1", BindAddr: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = first.Close() })
	var logs logBuf
	peer, err := Start(Config{Name: "gw-2", BindAddr: "127.0.0.1", Seeds: []string{first.Addr()}, Logger: logs.logger()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	if !waitFor(10*time.Second, func() bool { return len(peer.Alive()) == 2 }) {
		t.Fatal("never converged")
	}
	twin, err := Start(Config{Name: "gw-1", BindAddr: "127.0.0.1", Seeds: []string{peer.Addr()}, Logger: logs.logger()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = twin.Close() })
	if !waitFor(10*time.Second, func() bool { return peer.Stats().Conflicts > 0 || twin.Stats().Conflicts > 0 }) {
		t.Fatalf("two nodes named gw-1 went unnoticed: peer %+v twin %+v", peer.Stats(), twin.Stats())
	}
	if !waitFor(time.Second, func() bool { return logs.has("conflict", "gw-1", nil) }) {
		t.Fatalf("the name conflict was not logged:\n%s", logs.String())
	}
}

func TestARestartAtANewPortIsReachableAgain(t *testing.T) {
	opts := func(name string, seeds ...string) Config {
		return Config{Name: name, BindAddr: "127.0.0.1", Seeds: seeds, Tweak: fast, RejoinEvery: 200 * time.Millisecond}
	}
	a, err := Start(opts("gw-1"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	b, err := Start(opts("gw-2", a.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	victim, err := Start(opts("gw-3", a.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	if !waitFor(10*time.Second, func() bool { return len(a.Alive()) == 3 && len(b.Alive()) == 3 }) {
		t.Fatal("never converged")
	}
	_ = victim.Close()
	reborn, err := Start(opts("gw-3", a.Addr(), b.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reborn.Close() })
	start := time.Now()
	reached := func() bool {
		if err := a.Send("gw-3", []byte("ping")); err != nil {
			return false
		}
		select {
		case <-reborn.Inbox():
			return true
		case <-time.After(50 * time.Millisecond):
			return false
		}
	}
	if !waitFor(15*time.Second, reached) {
		t.Fatalf("the restarted node was never reachable at its new port: a sees %v", a.Alive())
	}
	t.Logf("RESULT restart_new_port reachable_after=%v", time.Since(start).Round(10*time.Millisecond))
}

type logBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuf) logger() *slog.Logger { return slog.New(slog.NewJSONHandler(l, nil)) }

func (l *logBuf) has(event, peer string, want map[string]any) bool {
	l.mu.Lock()
	text := l.b.String()
	l.mu.Unlock()
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		var rec map[string]any
		if json.Unmarshal([]byte(line), &rec) != nil || rec["event"] != event || rec["peer"] != peer {
			continue
		}
		ok := true
		for k, v := range want {
			if rec[k] != v {
				ok = false
			}
		}
		if ok {
			return true
		}
	}
	return false
}

func (l *logBuf) repeatedNode() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range strings.Split(strings.TrimSpace(l.b.String()), "\n") {
		if strings.Count(line, `"node":`) > 1 {
			return line
		}
	}
	return ""
}

func (l *logBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func TestMembershipEventsAreLogged(t *testing.T) {
	var logs logBuf
	a, err := Start(Config{Name: "gw-1", BindAddr: "127.0.0.1", Tweak: fast, Logger: logs.logger().With("node", "gw-1")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	b, err := Start(Config{Name: "gw-2", BindAddr: "127.0.0.1", Tweak: fast, Seeds: []string{a.Addr()}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if !waitFor(5*time.Second, func() bool { return len(a.Alive()) == 2 }) {
		t.Fatal("never converged")
	}
	if !waitFor(time.Second, func() bool { return logs.has("join", "gw-2", map[string]any{"self": false}) }) {
		t.Fatalf("the peer's join was not logged:\n%s", logs.String())
	}
	if !logs.has("join", "gw-1", map[string]any{"self": true}) {
		t.Fatalf("the node's own join was not logged:\n%s", logs.String())
	}
	_ = b.Close()
	if !waitFor(5*time.Second, func() bool { return logs.has("leave", "gw-2", nil) }) {
		t.Fatalf("the peer's leave was not logged:\n%s", logs.String())
	}
	if line := logs.repeatedNode(); line != "" {
		t.Fatalf("a membership line repeats the gateway's own node key: %s", line)
	}
}
