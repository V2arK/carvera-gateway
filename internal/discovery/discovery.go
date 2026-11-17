// Package discovery advertises the gateway the way a Carvera does, so controller
// apps listening on UDP 3333 find it as a machine.
package discovery

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"syscall"
	"time"
)

// Port is the UDP port controller apps listen on for machine broadcasts.
const Port = 3333

// Target is one local IPv4 address and the broadcast address of its subnet.
type Target struct {
	IP, Broadcast net.IP
}

// Payload builds the broadcast text. Busy is always 0 because the gateway
// accepts any number of clients.
func Payload(name, ip string, port int) []byte {
	return []byte(fmt.Sprintf("%s,%s,%d,0", name, ip, port))
}

// Targets lists one Target per IPv4 address on interfaces that are up,
// broadcast-capable and not loopback. Point-to-point links such as tailscale0
// lack FlagBroadcast and are skipped. addrs is injected so tests need no real NICs.
func Targets(ifaces []net.Interface, addrs func(net.Interface) ([]net.Addr, error)) []Target {
	var out []Target
	for _, ifc := range ifaces {
		if ifc.Flags&net.FlagUp == 0 || ifc.Flags&net.FlagBroadcast == 0 || ifc.Flags&net.FlagLoopback != 0 {
			continue
		}
		as, err := addrs(ifc)
		if err != nil {
			continue
		}
		for _, a := range as {
			n, ok := a.(*net.IPNet)
			if !ok {
				continue
			}
			ip := n.IP.To4()
			mask := n.Mask
			if len(mask) == net.IPv6len {
				mask = mask[12:]
			}
			if ip == nil || len(mask) != net.IPv4len {
				continue
			}
			bc := make(net.IP, net.IPv4len)
			for i := range bc {
				bc[i] = ip[i] | ^mask[i]
			}
			out = append(out, Target{IP: ip, Broadcast: bc})
		}
	}
	return out
}

// Run sends one advertisement per target immediately and then every `every`,
// until ctx is done. Targets are re-read each tick so interfaces coming and
// going are followed; a failed send is logged and the loop carries on.
func Run(ctx context.Context, name string, port int, every time.Duration,
	send func(dst *net.UDPAddr, payload []byte) error, targets func() []Target, log *slog.Logger) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		for _, t := range targets() {
			dst := &net.UDPAddr{IP: t.Broadcast, Port: Port}
			if err := send(dst, Payload(name, t.IP.String(), port)); err != nil {
				log.Warn("discovery send failed", "dst", dst.String(), "err", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// SystemTargets returns Targets for the host's real interfaces.
func SystemTargets() []Target {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	return Targets(ifaces, func(i net.Interface) ([]net.Addr, error) { return i.Addrs() })
}

// UDPSender opens one UDP socket with SO_BROADCAST set (the kernel refuses
// broadcast sends otherwise) and returns a function that sends through it.
func UDPSender() (func(*net.UDPAddr, []byte) error, error) {
	lc := net.ListenConfig{Control: func(_, _ string, c syscall.RawConn) error {
		var serr error
		if err := c.Control(func(fd uintptr) {
			serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_BROADCAST, 1)
		}); err != nil {
			return err
		}
		return serr
	}}
	pc, err := lc.ListenPacket(context.Background(), "udp4", ":0")
	if err != nil {
		return nil, fmt.Errorf("discovery socket: %w", err)
	}
	return func(dst *net.UDPAddr, payload []byte) error {
		_, err := pc.WriteTo(payload, dst)
		return err
	}, nil
}
