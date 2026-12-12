package tun

import (
	"net"
	"net/netip"
	"os"

	mips "github.com/metacubex/mipstack"
	"github.com/metacubex/sing/common/buf"
	E "github.com/metacubex/sing/common/exceptions"
	M "github.com/metacubex/sing/common/metadata"
	N "github.com/metacubex/sing/common/network"
)

func (s *Mipstack) forwardUDP(flow mips.ForwarderFlow, payload []byte) {
	buffer := buf.NewSize(len(payload))
	_, _ = buffer.Write(payload)
	s.handler.NewPacket(
		s.ctx,
		flow.Source,
		buffer,
		M.Metadata{
			Source:      M.SocksaddrFromNetIP(flow.Source),
			Destination: M.SocksaddrFromNetIP(flow.Destination),
		},
		func(N.PacketConn) N.PacketWriter {
			return &mipsUDPWriter{forwarder: s.udpForwarder, flow: flow}
		},
	)
}

type mipsUDPWriter struct {
	forwarder *mips.UDPForwarder
	flow      mips.ForwarderFlow
}

func (w *mipsUDPWriter) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	defer buffer.Release()
	if !destination.IsIP() {
		return E.Cause(os.ErrInvalid, "invalid destination")
	}
	_, err := w.forwarder.ReplyFrom(w.flow, buffer.Bytes(), destination.AddrPort())
	return err
}

func (w *mipsUDPWriter) WriteTo(p []byte, addr net.Addr) (int, error) {
	destination := M.SocksaddrFromNet(addr)
	if !destination.IsIP() {
		return 0, E.Cause(os.ErrInvalid, "invalid destination")
	}
	return w.forwarder.ReplyFrom(w.flow, p, destination.AddrPort())
}

func (w *mipsUDPWriter) WriteBackAddrPort(p []byte, source netip.AddrPort) (int, error) {
	return w.forwarder.ReplyFrom(w.flow, p, source)
}
