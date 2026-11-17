package discovery

import (
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPayloadFormat(t *testing.T) {
	got := string(Payload("Carvera Air (Pi)", "192.168.10.108", 2222))
	if want := "Carvera Air (Pi),192.168.10.108,2222,0"; got != want {
		t.Fatalf("Payload = %q, want %q", got, want)
	}
}

func TestTargetsSkipsLoopbackAndIPv6(t *testing.T) {
	ifaces := []net.Interface{
		{Index: 1, Name: "lo", Flags: net.FlagUp | net.FlagLoopback | net.FlagBroadcast},
		{Index: 2, Name: "eth0", Flags: net.FlagUp | net.FlagBroadcast},
		{Index: 3, Name: "down0", Flags: net.FlagBroadcast},
		{Index: 4, Name: "tailscale0", Flags: net.FlagUp | net.FlagPointToPoint},
	}
	cidr := func(s string) net.Addr {
		ip, n, err := net.ParseCIDR(s)
		if err != nil {
			t.Fatal(err)
		}
		n.IP = ip
		return n
	}
	addrs := func(i net.Interface) ([]net.Addr, error) {
		switch i.Name {
		case "lo":
			return []net.Addr{cidr("127.0.0.1/8")}, nil
		case "eth0":
			return []net.Addr{cidr("192.168.10.108/24"), cidr("fe80::1/64")}, nil
		default:
			return []net.Addr{cidr("100.64.0.5/10")}, nil
		}
	}
	got := Targets(ifaces, addrs)
	if len(got) != 1 {
		t.Fatalf("Targets = %+v, want one entry", got)
	}
	if !got[0].IP.Equal(net.ParseIP("192.168.10.108")) || !got[0].Broadcast.Equal(net.ParseIP("192.168.10.255")) {
		t.Fatalf("Target = %+v", got[0])
	}
}

func TestRunSendsEachTickToEachTarget(t *testing.T) {
	targets := []Target{
		{IP: net.ParseIP("10.0.0.2"), Broadcast: net.ParseIP("10.0.0.255")},
		{IP: net.ParseIP("192.168.1.2"), Broadcast: net.ParseIP("192.168.1.255")},
	}
	var mu sync.Mutex
	sent := map[string]int{}
	send := func(dst *net.UDPAddr, p []byte) error {
		if dst.Port != 3333 {
			t.Errorf("dst port = %d", dst.Port)
		}
		mu.Lock()
		defer mu.Unlock()
		sent[dst.IP.String()]++
		ip := strings.Split(string(p), ",")[1]
		want := map[string]string{"10.0.0.255": "10.0.0.2", "192.168.1.255": "192.168.1.2"}[dst.IP.String()]
		if ip != want {
			t.Errorf("payload %q to %v, want ip %s", p, dst.IP, want)
		}
		return io.EOF // a send error must not stop the loop
	}
	ctx, cancel := context.WithTimeout(context.Background(), 70*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	go func() {
		Run(ctx, "gw", 2222, 20*time.Millisecond, send, func() []Target { return targets },
			slog.New(slog.NewTextHandler(io.Discard, nil)))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return after ctx done")
	}
	mu.Lock()
	defer mu.Unlock()
	for _, b := range []string{"10.0.0.255", "192.168.1.255"} {
		if sent[b] < 2 {
			t.Fatalf("sends to %s = %d, want >= 2", b, sent[b])
		}
	}
}
