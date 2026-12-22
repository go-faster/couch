package multicast

import (
	"fmt"
	"net"
	"net/netip"

	"golang.org/x/net/ipv4"
)

// OpenSender opens an IPv4 multicast socket with link-local scope.
func OpenSender(ifi *net.Interface) (*net.UDPConn, error) {
	conn, err := net.ListenUDP("udp4", nil)
	if err != nil {
		return nil, err
	}
	if err := configureSender(ipv4.NewPacketConn(conn), ifi); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func configureSender(conn *ipv4.PacketConn, ifi *net.Interface) error {
	if ifi != nil {
		if err := conn.SetMulticastInterface(ifi); err != nil {
			return fmt.Errorf("set multicast interface: %w", err)
		}
	}
	if err := conn.SetMulticastTTL(1); err != nil {
		return fmt.Errorf("set multicast TTL: %w", err)
	}
	if err := conn.SetMulticastLoopback(true); err != nil {
		return fmt.Errorf("enable multicast loopback: %w", err)
	}
	return nil
}

// Listen joins group and opens a socket for receiving its datagrams.
func Listen(group netip.AddrPort, ifi *net.Interface) (*net.UDPConn, error) {
	conn, err := net.ListenMulticastUDP("udp4", ifi, net.UDPAddrFromAddrPort(group))
	if err != nil {
		return nil, err
	}
	// The system can cap the receive buffer. Continue with the available buffer.
	_ = conn.SetReadBuffer(4 << 20)
	return conn, nil
}
