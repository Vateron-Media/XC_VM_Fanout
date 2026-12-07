package nativesrc

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"syscall"
	"testing"
	"time"
)

func TestUDPWatcherClosesItsConnection(t *testing.T) {
	for _, consumerClose := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancelled context", true: "consumer close"}[consumerClose], func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			conn, peer := net.Pipe()
			defer conn.Close()
			defer peer.Close()
			if err := peer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			r := &udpReader{ctx: ctx, conn: conn, done: make(chan struct{})}
			if consumerClose {
				if err := r.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				cancel()
			}
			// Run the watcher synchronously with only the intended case ready.
			r.watch()
			if n, err := peer.Read(make([]byte, 1)); n != 0 || err != io.EOF {
				t.Fatalf("connection survived watcher shutdown: %d, %v", n, err)
			}
		})
	}
}

type coverageUDPConn struct {
	net.Conn
	data []byte
	err  error
}

func (c *coverageUDPConn) Read(b []byte) (int, error)      { return copy(b, c.data), c.err }
func (c *coverageUDPConn) SetReadDeadline(time.Time) error { return nil }

func TestUDPReaderPreservesDataBeforeError(t *testing.T) {
	failure := errors.New("datagram read failed")
	c := &coverageUDPConn{data: []byte("abcdef"), err: failure}
	r := &udpReader{conn: c}
	for _, want := range []string{"ab", "cd", "ef"} {
		b := make([]byte, 2)
		n, err := r.Read(b)
		if n != 2 || err != nil || string(b) != want {
			t.Fatalf("buffered datagram %q %v", b, err)
		}
	}
	if n, err := r.Read(make([]byte, 2)); n != 0 || err != failure {
		t.Fatalf("deferred error: %d %v", n, err)
	}
	c.data = nil
	if n, err := r.Read(make([]byte, 2)); n != 0 || err != failure {
		t.Fatalf("empty read failure: %d %v", n, err)
	}
	r = &udpReader{conn: &coverageUDPConn{data: append([]byte{0x80}, make([]byte, 11)...), err: failure}, rtp: true}
	if n, err := r.Read(make([]byte, 10)); n != 0 || err != failure {
		t.Fatalf("header-only failure: %d %v", n, err)
	}
	r = &udpReader{conn: &coverageUDPConn{data: append([]byte{0x80}, make([]byte, 11)...)}, rtp: true}
	if n, err := r.Read(make([]byte, 10)); n != 0 || err != nil {
		t.Fatalf("header-only read: %d %v", n, err)
	}
	if start, end := rtpPayload(append([]byte{0x8f}, make([]byte, 11)...)); start != end {
		t.Fatal("truncated CSRC list accepted")
	}
	if start, end := rtpPayload([]byte{0x80}); start != 0 || end != 1 {
		t.Fatal("non-RTP payload changed")
	}
}

type coveragePacketConn struct {
	net.PacketConn
	closed bool
}

func (c *coveragePacketConn) Close() error { c.closed = true; return nil }

func TestMulticastFailuresCloseRawSocket(t *testing.T) {
	originalSocket, originalReuse, originalBind, originalMembership, originalPacket := multicastSocket, multicastReuseAddr, multicastBind, multicastMembership, multicastPacketConn
	defer func() {
		multicastSocket, multicastReuseAddr, multicastBind, multicastMembership, multicastPacketConn = originalSocket, originalReuse, originalBind, originalMembership, originalPacket
	}()
	expected := errors.New("socket setup failed")
	for _, stage := range []string{"socket", "reuse", "bind", "membership", "packet conversion", "wrong connection"} {
		t.Run(stage, func(t *testing.T) {
			fd := -1
			multicastSocket = func(a, b, c int) (int, error) { var err error; fd, err = originalSocket(a, b, c); return fd, err }
			multicastReuseAddr = func(int, int, int, int) error { return nil }
			multicastBind = func(int, syscall.Sockaddr) error { return nil }
			multicastMembership = func(int, int, int, *syscall.IPMreq) error { return nil }
			wrong := &coveragePacketConn{}
			multicastPacketConn = func(*os.File) (net.PacketConn, error) { return wrong, nil }
			switch stage {
			case "socket":
				multicastSocket = func(int, int, int) (int, error) { return -1, expected }
			case "reuse":
				multicastReuseAddr = func(int, int, int, int) error { return expected }
			case "bind":
				multicastBind = func(int, syscall.Sockaddr) error { return expected }
			case "membership":
				multicastMembership = func(int, int, int, *syscall.IPMreq) error { return expected }
			case "packet conversion":
				multicastPacketConn = func(*os.File) (net.PacketConn, error) { return nil, expected }
			}
			_, err := listenMulticastGroup4(&net.UDPAddr{IP: net.IPv4(239, 1, 2, 3)}, "127.0.0.1")
			if err == nil {
				t.Fatal("socket failure ignored")
			}
			if stage != "wrong connection" && !errors.Is(err, expected) {
				t.Fatalf("wrong error: %v", err)
			}
			if stage == "wrong connection" && !wrong.closed {
				t.Fatal("non-UDP connection leaked")
			}
			if fd >= 0 {
				var stat syscall.Stat_t
				if err := syscall.Fstat(fd, &stat); err != syscall.EBADF {
					t.Fatalf("raw fd leaked: %v", err)
				}
			}
		})
	}
}

func TestNetworkInterfaceEnumerationErrors(t *testing.T) {
	originalInterfaces, originalAddrs := networkInterfaces, interfaceAddrs
	defer func() { networkInterfaces, interfaceAddrs = originalInterfaces, originalAddrs }()
	failure := errors.New("interface lookup failed")
	networkInterfaces = func() ([]net.Interface, error) { return nil, failure }
	if _, err := interfaceForIP("127.0.0.1"); err != failure {
		t.Fatalf("lookup error: %v", err)
	}
	networkInterfaces = func() ([]net.Interface, error) { return []net.Interface{{Index: 1}, {Index: 2}}, nil }
	interfaceAddrs = func(i *net.Interface) ([]net.Addr, error) {
		if i.Index == 1 {
			return nil, failure
		}
		return []net.Addr{&net.IPNet{IP: net.IPv4(127, 0, 0, 1)}}, nil
	}
	if i, err := interfaceForIP("127.0.0.1"); err != nil || i.Index != 2 {
		t.Fatalf("failed interface skipped: %v %v", i, err)
	}
}

func TestUDPBindFailuresAndIPv6Multicast(t *testing.T) {
	if _, err := listenUDP(&net.UDPAddr{IP: net.ParseIP("ff02::1")}, "invalid"); err == nil {
		t.Fatal("invalid IPv6 local interface accepted")
	}
	c, err := listenUDP(&net.UDPAddr{IP: net.ParseIP("ff02::1")}, "127.0.0.1")
	if c != nil {
		c.Close()
	}
	// IPv6 group membership may be disabled on the test host; the call must return cleanly either way.
	if _, err := listenMulticastGroup4(&net.UDPAddr{IP: net.IPv4(239, 1, 2, 3)}, "::1"); err == nil {
		t.Fatal("IPv6 local address accepted for IPv4 multicast")
	}
	if _, err := listenMulticastGroup4(&net.UDPAddr{IP: net.IPv4(239, 1, 2, 3)}, "bad"); err == nil {
		t.Fatal("invalid local address accepted")
	}
	held, err := net.ListenUDP("udp", &net.UDPAddr{Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	port := held.LocalAddr().(*net.UDPAddr).Port
	if _, err := listenUDP(&net.UDPAddr{IP: net.IPv4(203, 0, 113, 1), Port: port}, ""); err == nil {
		t.Fatal("occupied fallback port accepted")
	}
	if _, err := openUDP(context.Background(), coverageURL("udp://127.0.0.1:0?localaddr=bad")); err == nil {
		t.Fatal("invalid local bind accepted")
	}
}
