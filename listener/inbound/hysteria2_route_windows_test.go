package inbound_test

import (
	"bytes"
	"context"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/component/dialer"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/listener/inbound"
)

// Model the Windows route change without opening a TUN device or changing
// system routes. Only sockets opened in the current generation can send.
type testHY2Route struct{ revision atomic.Uint64 }

func (r *testHY2Route) RouteRevision() uint64 { return r.revision.Load() }
func testRouteID() uint64 {
	if r, ok := dialer.DefaultInterfaceFinder.Load().(*testHY2Route); ok {
		return r.RouteRevision()
	}
	return 0
}

func (*testHY2Route) FindInterfaceName(netip.Addr) string { return "" }

type routeDialer struct {
	C.Dialer
	opened atomic.Int32
}

type routeSocket struct {
	net.PacketConn
	finder   dialer.InterfaceFinder
	revision uint64
}

func (s *routeSocket) WriteTo(b []byte, to net.Addr) (int, error) {
	if s.finder != dialer.DefaultInterfaceFinder.Load() || s.revision != testRouteID() {
		return len(b), nil
	}
	return s.PacketConn.WriteTo(b, to)
}

func (d *routeDialer) ListenPacket(ctx context.Context, network, address string, addr netip.AddrPort) (net.PacketConn, error) {
	pc, err := d.Dialer.ListenPacket(ctx, network, address, addr)
	if err != nil {
		return nil, err
	}
	d.opened.Add(1)
	return &routeSocket{pc, dialer.DefaultInterfaceFinder.Load(), testRouteID()}, nil
}

func TestHY2WindowsRouteChange(t *testing.T) {
	prev := dialer.DefaultInterfaceFinder.Load()
	defer dialer.DefaultInterfaceFinder.Store(prev)
	dialer.DefaultInterfaceFinder.Store(nil)
	tun := NewHttpTestTunnel()
	defer tun.Close()
	tun.HandleUDPPacketFn = func(pkt C.UDPPacket, md *C.Metadata) {
		defer pkt.Drop()
		_, _ = pkt.WriteBack(pkt.Data(), md.UDPAddr())
	}
	in, err := inbound.NewHysteria2(&inbound.Hysteria2Option{
		BaseOption: inbound.BaseOption{NameStr: "test", Listen: "127.0.0.1", Port: "0"},
		Users:      map[string]string{"local": userUUID}, Certificate: tlsCertificate, PrivateKey: tlsPrivateKey,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = in.Listen(tun); err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	addr := netip.MustParseAddrPort(in.Address())
	d := &routeDialer{Dialer: tun.NewDialer()}
	p, err := adapter.ParseProxy(map[string]any{
		"type": "hysteria2", "name": "local", "password": userUUID, "server": addr.Addr().String(),
		"port": int(addr.Port()), "fingerprint": tlsFingerprint, "skip-cert-verify": false,
	}, adapter.WithDialerForAPI(d), adapter.WithTunnelForAPI(tun))
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	check := func(want int32) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		md := &C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("192.0.2.8"), DstPort: 5077}
		pc, err := p.ListenPacketContext(ctx, md)
		if err != nil {
			t.Fatal(err)
		}
		defer pc.Close()
		if e := pc.SetReadDeadline(time.Now().Add(2 * time.Second)); e != nil {
			t.Fatal(e)
		}
		payload := []byte("post-route probe")
		if _, err := pc.WriteTo(payload, md.UDPAddr()); err != nil {
			t.Fatal(err)
		}
		reply := make([]byte, 2048)
		n, _, err := pc.ReadFrom(reply)
		if err != nil || !bytes.Equal(payload, reply[:n]) {
			t.Fatalf("generation %d: echo failed (%v), opened %d UDP sockets", want, err, d.opened.Load())
		}
		if got := d.opened.Load(); got != want {
			t.Fatalf("opened %d UDP sockets, want %d", got, want)
		}
	}
	check(1) // profile health check before the user clicks Connect
	uplink := &testHY2Route{}
	dialer.DefaultInterfaceFinder.Store(uplink)
	check(2)               // first UDP session with TUN enabled
	check(2)               // no churn on the same TUN
	uplink.revision.Add(1) // Wi-Fi to Ethernet, same TUN device
	check(3)
	check(3)
	uplink.revision.Add(1) // a TCP stream is first after the next change
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := p.DialContext(ctx, &C.Metadata{NetWork: C.TCP, DstIP: remoteAddr, DstPort: 80})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if d.opened.Load() != 4 {
		t.Fatal("first TCP stream after uplink change reused stale QUIC connection")
	}
	check(4)
	dialer.DefaultInterfaceFinder.Store(&testHY2Route{})
	check(5)
	dialer.DefaultInterfaceFinder.Store(nil)
	check(6) // return to proxy-only mode
}
