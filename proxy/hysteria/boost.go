package hysteria

// CrazyCorp VPN patch: small UDP packets repeated on the way
// (transport/internet/hysteria/boost.go says when and how often).
//
// A packet that may be repeated carries a number: PacketID with FragCount 1.
// Its copies carry the same number, as fragment 254 of 2, and what the two
// sides tell each other is fragment 253 of 2. No message is cut like that, and
// Defragger drops a fragment beyond the count, so builds without this patch
// take the packet and leave the rest.

import (
	"encoding/json"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/xtls/xray-core/transport/internet/hysteria"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	fragOfBoost = 2
	fragCopy    = 254
	fragTalk    = 253
)

// boostField keeps the client's settings in its config as a field of ours,
// which spares the patch the generated code.
const boostField = 47000

func SetBoost(c *ClientConfig, b *hysteria.Boost) {
	if b == nil {
		return
	}
	data, err := json.Marshal(b)
	if err != nil {
		return
	}
	m := c.ProtoReflect()
	raw := protowire.AppendTag(m.GetUnknown(), boostField, protowire.BytesType)
	m.SetUnknown(protowire.AppendBytes(raw, data))
}

func BoostOf(c *ClientConfig) *hysteria.Boost {
	for raw := []byte(c.ProtoReflect().GetUnknown()); len(raw) > 0; {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return nil
		}
		raw = raw[n:]
		if num == boostField && typ == protowire.BytesType {
			data, n := protowire.ConsumeBytes(raw)
			b := new(hysteria.Boost)
			if n < 0 || json.Unmarshal(data, b) != nil {
				return nil
			}
			return b.Checked()
		}
		n = protowire.ConsumeFieldValue(num, typ, raw)
		if n < 0 {
			return nil
		}
		raw = raw[n:]
	}
	return nil
}

func portOf(addr string) uint16 {
	n, _ := strconv.ParseUint(addr[strings.LastIndexByte(addr, ':')+1:], 10, 16)
	return uint16(n)
}

type boostWriter struct {
	line *hysteria.Line
	last uint16

	addr string // the last one, and its port
	port uint16
}

// number gives the message its number, if it may be repeated, and says how
// many copies go after it.
func (w *boostWriter) number(m *UDPMessage) int {
	if w.line == nil {
		return 0
	}
	b := w.line.Boost()
	if b == nil {
		return 0
	}
	if m.Addr != w.addr {
		w.addr, w.port = m.Addr, portOf(m.Addr)
	}
	if !b.Takes(len(m.Data), w.port) {
		return 0
	}
	if w.last++; w.last == 0 {
		w.last = 1
	}
	m.PacketID = w.last
	return w.line.Times() - 1
}

// sent follows a message that went out with its copies.
func (w *boostWriter) sent(conn io.Writer, m *UDPMessage, copies int) {
	if w.line == nil {
		return
	}
	if say := w.line.Hello(); say != nil {
		talk(conn, m.Addr, say)
	}
	b := w.line.Boost()
	if copies <= 0 || b == nil {
		return
	}
	c := *m
	c.FragID, c.FragCount = fragCopy, fragOfBoost
	raw := make([]byte, c.Size())
	c.Serialize(raw)
	for i, after := range b.Gaps {
		if i == copies {
			break
		}
		// Its own bytes: a write puts the session's number into them.
		one := slices.Clone(raw)
		w.line.Later(time.Duration(after)*time.Millisecond, func() { _, _ = conn.Write(one) })
	}
}

func talk(conn io.Writer, addr string, data []byte) {
	m := &UDPMessage{FragID: fragTalk, FragCount: fragOfBoost, Addr: addr, Data: data}
	raw := make([]byte, m.Size())
	m.Serialize(raw)
	_, _ = conn.Write(raw)
}

type boostReader struct {
	line  *hysteria.Line
	conn  io.Writer
	email string // the user, on the node

	seen numbers
}

func (r *boostReader) may() bool {
	return hysteria.MayBoost != nil && r.email != "" && hysteria.MayBoost(r.email)
}

// take tells whether the message is to be handed on. A copy that is leaves as
// the packet it repeats.
func (r *boostReader) take(m *UDPMessage) bool {
	if m.FragCount > 1 && m.FragID < m.FragCount || m.PacketID == 0 && m.FragCount <= 1 {
		return true
	}
	if r.line == nil || m.FragCount > 1 && m.FragCount != fragOfBoost {
		return false
	}
	switch {
	case m.FragCount <= 1:
	case m.FragID == fragTalk:
		if say := r.line.Heard(m.Data, r.may); say != nil {
			addr := m.Addr
			// On its own: the reader never waits for a full queue.
			r.line.Later(0, func() { talk(r.conn, addr, say) })
		}
		return false
	case m.FragID == fragCopy && r.line.Boost() != nil:
	default:
		return false
	}
	if !r.seen.first(m.PacketID) {
		return false
	}
	m.PacketID, m.FragID, m.FragCount = 0, 0, 1
	return true
}

// numbers remembers which of the last packets came.
type numbers struct {
	top  uint16
	bits [16]uint64
	any  bool
}

const numbersKept = 1024

func (n *numbers) first(id uint16) bool {
	if !n.any {
		n.any, n.top = true, id
	}
	ahead := int16(id - n.top)
	switch {
	case ahead >= numbersKept || ahead <= -numbersKept:
		// Far from everything known: a new count.
		*n = numbers{top: id, any: true}
	case ahead > 0:
		for i := n.top + 1; i != id+1; i++ {
			n.bits[i%numbersKept/64] &^= 1 << (i % 64)
		}
		n.top = id
	}
	word, bit := &n.bits[id%numbersKept/64], uint64(1)<<(id%64)
	if *word&bit != 0 {
		return false
	}
	*word |= bit
	return true
}
