package tun

import (
	"bytes"
	"context"
	"net/netip"
	"testing"

	mips "github.com/metacubex/mipstack"
	N "github.com/metacubex/sing/common/network"
)

type stubSliceHandler struct {
	calls   int
	lastSrc netip.AddrPort
	lastDst netip.AddrPort
	lastPay []byte
	writers []N.NetPacketWriter
}

func (h *stubSliceHandler) NewDirectPacketSlice(_ context.Context, src, dst netip.AddrPort, payload []byte, writer N.NetPacketWriter) {
	h.calls++
	h.lastSrc = src
	h.lastDst = dst
	h.lastPay = append(h.lastPay[:0], payload...)
	h.writers = append(h.writers, writer)
}

func TestMipstackForwardUDPSliceHandlerAndWriterCache(t *testing.T) {
	sh := &stubSliceHandler{}
	s := &Mipstack{
		ctx:                context.Background(),
		directSliceHandler: sh,
	}
	flow := mips.ForwarderFlow{
		Source:      netip.MustParseAddrPort("198.18.0.1:41000"),
		Destination: netip.MustParseAddrPort("198.51.100.30:9002"),
	}
	payload := []byte("hello-zero-alloc-udp")

	s.forwardUDP(flow, payload)
	s.forwardUDP(flow, payload)

	if sh.calls != 2 {
		t.Fatalf("calls = %d, want 2", sh.calls)
	}
	if sh.lastSrc != flow.Source || sh.lastDst != flow.Destination || !bytes.Equal(sh.lastPay, payload) {
		t.Fatalf("unexpected delivery: src=%v dst=%v pay=%q", sh.lastSrc, sh.lastDst, sh.lastPay)
	}
	if sh.writers[0] != sh.writers[1] {
		t.Fatalf("expected cached *mipsUDPWriter pointer reuse for identical flow, got %p vs %p", sh.writers[0], sh.writers[1])
	}

	// Steady-state hot path must allocate 0 bytes/op (skip under -race).
	if !testRaceEnabled && !testing.Short() {
		allocs := testing.AllocsPerRun(100, func() {
			s.forwardUDP(flow, payload)
		})
		if allocs != 0 {
			t.Fatalf("forwardUDP steady-state allocs = %.1f, want 0", allocs)
		}
	}
}

func TestMipstackUDPWriterCacheCollisionAndForwarderInvalidation(t *testing.T) {
	fwd1 := new(mips.UDPForwarder)
	fwd2 := new(mips.UDPForwarder)
	s := &Mipstack{
		ctx:          context.Background(),
		udpForwarder: fwd1,
	}

	flowA := mips.ForwarderFlow{
		Source:      netip.MustParseAddrPort("198.18.0.1:41000"),
		Destination: netip.MustParseAddrPort("198.51.100.30:9002"),
	}
	targetSlot := hashMipstackUDPFlow(flowA) & (mipsUDPWriterCacheSize - 1)

	// Find a distinct flowB that collides on the exact same cache slot.
	var flowB mips.ForwarderFlow
	found := false
	for port := uint16(1000); port < 65000; port++ {
		cand := mips.ForwarderFlow{
			Source:      netip.AddrPortFrom(netip.MustParseAddr("198.18.0.2"), port),
			Destination: flowA.Destination,
		}
		if (hashMipstackUDPFlow(cand) & (mipsUDPWriterCacheSize - 1)) == targetSlot {
			flowB = cand
			found = true
			break
		}
	}
	if !found {
		t.Fatal("failed to construct colliding flow")
	}

	// 1) Slot collision must never return the wrong flow's writer.
	wA1 := s.cachedUDPWriter(flowA)
	wB := s.cachedUDPWriter(flowB)
	if wA1.flow != flowA || wB.flow != flowB || wA1 == wB {
		t.Fatalf("collision returned wrong writer: wA=%+v wB=%+v", wA1.flow, wB.flow)
	}
	wA2 := s.cachedUDPWriter(flowA)
	if wA2.flow != flowA || wA2 == wB {
		t.Fatalf("re-lookup after collision returned wrong flow: %+v", wA2.flow)
	}

	// 2) Replacing udpForwarder must invalidate the cached writer for the same flow.
	s.udpForwarder = fwd2
	wA3 := s.cachedUDPWriter(flowA)
	if wA3 == wA2 || wA3.forwarder != fwd2 {
		t.Fatalf("expected new writer with fwd2 after forwarder change, got %p (fwd=%p, want %p)", wA3, wA3.forwarder, fwd2)
	}
}
