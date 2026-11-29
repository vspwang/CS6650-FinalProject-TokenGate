package mlnet

import (
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"
)

type blackhole struct {
	mt     *memberlist.MockTransport
	dialed chan struct{}
	once   *sync.Once
}

func (b blackhole) FinalAdvertiseAddr(ip string, port int) (net.IP, int, error) {
	return b.mt.FinalAdvertiseAddr(ip, port)
}
func (b blackhole) WriteTo(p []byte, addr string) (time.Time, error) { return b.mt.WriteTo(p, addr) }
func (b blackhole) PacketCh() <-chan *memberlist.Packet              { return b.mt.PacketCh() }
func (b blackhole) DialTimeout(addr string, d time.Duration) (net.Conn, error) {
	return b.DialAddressTimeout(memberlist.Address{Addr: addr}, d)
}
func (b blackhole) StreamCh() <-chan net.Conn { return b.mt.StreamCh() }
func (b blackhole) Shutdown() error           { return b.mt.Shutdown() }
func (b blackhole) DialAddressTimeout(a memberlist.Address, d time.Duration) (net.Conn, error) {
	b.once.Do(func() { close(b.dialed) })
	time.Sleep(d)
	return nil, errors.New("i/o timeout (simulated DROP)")
}

func TestCloseIsBoundedWithBlackholedSeeds(t *testing.T) {
	var network memberlist.MockNetwork
	tr := blackhole{mt: network.NewTransport("gw-4"), dialed: make(chan struct{}), once: &sync.Once{}}
	n, err := Start(Config{Name: "gw-4", Transport: tr, Seeds: []string{"172.28.0.11:7946", "172.28.0.12:7946"}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-tr.dialed:
	case <-time.After(5 * time.Second):
		t.Fatal("join never dialed")
	}
	began := time.Now()
	_ = n.Close()
	took := time.Since(began)
	t.Logf("RESULT close_during_blackholed_join took=%v", took.Round(10*time.Millisecond))
	if took > 3*time.Second {
		t.Fatalf("Close took %v while two seeds dropped every packet; it must stay within a container's stop grace period", took)
	}
}

func TestCloseAnnouncesLeave(t *testing.T) {
	a, err := Start(Config{Name: "gw-1", BindAddr: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	b, err := Start(Config{Name: "gw-2", BindAddr: "127.0.0.1", Seeds: []string{a.Addr()}})
	if err != nil {
		t.Fatal(err)
	}
	if !waitFor(10*time.Second, func() bool { return len(a.Alive()) == 2 && len(b.Alive()) == 2 }) {
		t.Fatal("never converged")
	}
	began := time.Now()
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if !waitFor(time.Second, func() bool { return len(a.Alive()) == 1 }) {
		t.Fatalf("a peer still lists gw-2 %v after its Close; a graceful stop must announce the leave", time.Since(began).Round(time.Millisecond))
	}
	t.Logf("RESULT graceful_leave seen_after=%v", time.Since(began).Round(time.Millisecond))
	if err := b.Close(); err != nil {
		t.Fatalf("a second Close: %v", err)
	}
}
