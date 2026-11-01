package photon

import (
	"bytes"
	"net"
	"testing"
	"time"
)

func TestRegionPingIsEchoed(t *testing.T) {
	srv := startTestServer(t, "127.0.0.1:5055")
	conn, err := net.DialUDP("udp4", nil, srv.conn.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	probe := append(bytes.Repeat([]byte{0x7d}, regionPingLength-1), 0xA6)
	if _, err := conn.Write(probe); err != nil {
		t.Fatalf("write probe: %v", err)
	}

	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	buf := make([]byte, 64)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if !bytes.Equal(buf[:n], probe) {
		t.Fatalf("echo = % x, want % x", buf[:n], probe)
	}

	cl := newTestClient(t, srv.conn.LocalAddr().(*net.UDPAddr))
	cl.connectAndEncrypt("NameServer")
}
