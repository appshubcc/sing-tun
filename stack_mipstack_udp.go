package tun

import (
	"context"
	"net"
	"net/netip"
	"os"

	mips "github.com/metacubex/mipstack"
	"github.com/metacubex/sing/common/buf"
	E "github.com/metacubex/sing/common/exceptions"
	M "github.com/metacubex/sing/common/metadata"
	N "github.com/metacubex/sing/common/network"
)

type directPacketHandler interface {
	NewDirectPacket(ctx context.Context, key netip.AddrPort, buffer *buf.Buffer, metadata M.Metadata, writer N.NetPacketWriter)
}

// directSlicePacketHandler is an optional zero-allocation fast path for inbound
// UDP datagrams from Mipstack.
//
// Ownership contract: payload is borrowed directly from the TUN read buffer and
// is only valid until NewDirectPacketSlice returns. Implementations MUST copy
// payload synchronously before retaining it, enqueuing it, or passing it to
// another goroutine.
type directSlicePacketHandler interface {
	NewDirectPacketSlice(ctx context.Context, src, dst netip.AddrPort, payload []byte, writer N.NetPacketWriter)
}

func hashAddrPort(h uint32, ap netip.AddrPort) uint32 {
	addr := ap.Addr()
	if addr.Is4() {
		b := addr.As4()
		h = (h ^ uint32(b[0])) * 16777619
		h = (h ^ uint32(b[1])) * 16777619
		h = (h ^ uint32(b[2])) * 16777619
		h = (h ^ uint32(b[3])) * 16777619
	} else {
		b := addr.As16()
		for i := 0; i < 16; i += 4 {
			v := uint32(b[i])<<24 | uint32(b[i+1])<<16 | uint32(b[i+2])<<8 | uint32(b[i+3])
			h = (h ^ v) * 16777619
		}
	}
	return (h ^ uint32(ap.Port())) * 16777619
}

func hashMipstackUDPFlow(flow mips.ForwarderFlow) uint32 {
	h := hashAddrPort(2166136261, flow.Source)
	return hashAddrPort(h, flow.Destination)
}

func (s *Mipstack) cachedUDPWriter(flow mips.ForwarderFlow) *mipsUDPWriter {
	idx := hashMipstackUDPFlow(flow) & (mipsUDPWriterCacheSize - 1)
	if w := s.udpWriterCache[idx].Load(); w != nil && w.flow == flow && w.forwarder == s.udpForwarder {
		return w
	}
	w := &mipsUDPWriter{forwarder: s.udpForwarder, flow: flow}
	s.udpWriterCache[idx].Store(w)
	return w
}

func (s *Mipstack) forwardUDP(flow mips.ForwarderFlow, payload []byte) {
	writer := s.cachedUDPWriter(flow)
	if s.directSliceHandler != nil {
		s.directSliceHandler.NewDirectPacketSlice(
			s.ctx,
			flow.Source,
			flow.Destination,
			payload,
			writer,
		)
		return
	}
	buffer := buf.NewSize(len(payload))
	_, _ = buffer.Write(payload)
	metadata := M.Metadata{
		Source:      M.SocksaddrFromNetIP(flow.Source),
		Destination: M.SocksaddrFromNetIP(flow.Destination),
	}
	if s.directHandler != nil {
		s.directHandler.NewDirectPacket(
			s.ctx,
			flow.Source,
			buffer,
			metadata,
			writer,
		)
		return
	}
	s.handler.NewPacket(
		s.ctx,
		flow.Source,
		buffer,
		metadata,
		func(N.PacketConn) N.PacketWriter {
			return writer
		},
	)
}

// mipsUDPWriter is an immutable, stateless handle safe to share across
// concurrent sessions via Mipstack.udpWriterCache. Do not add mutable state,
// deadlines, or close flags to this type without invalidating cached entries.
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

// WriteBatchBackAddrPort writes datagrams from one source in order and
// returns how many were accepted before the first error.
func (w *mipsUDPWriter) WriteBatchBackAddrPort(payloads [][]byte, source netip.AddrPort) (int, error) {
	return w.forwarder.ReplyBatchFrom(w.flow, payloads, source)
}
