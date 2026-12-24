package bbr

// CrazyCorp VPN patch: what boost.go in transport/internet/hysteria reads from
// the sender of one connection, and the one thing it asks of it.

import (
	"sync/atomic"
	"time"

	"github.com/apernet/quic-go/congestion"
)

type Line struct {
	Acked, Lost atomic.Uint64 // packets
	// Floor is the least congestion window in packets; 0: the usual one.
	Floor atomic.Int64
	heard atomic.Int64 // unix ms of the last acknowledgement
}

// Heard is when the other side last acknowledged anything; zero: never.
func (l *Line) Heard() time.Time {
	if ms := l.heard.Load(); ms > 0 {
		return time.UnixMilli(ms)
	}
	return time.Time{}
}

func (b *bbrSender) Line() *Line { return &b.line }

func (b *bbrSender) countLine(acked, lost int) {
	b.line.Acked.Add(uint64(acked))
	b.line.Lost.Add(uint64(lost))
	if acked > 0 {
		b.line.heard.Store(time.Now().UnixMilli())
	}
	least := max(minCongestionWindowPackets, b.line.Floor.Load())
	b.minCongestionWindow = b.maxDatagramSize * congestion.ByteCount(least)
}
