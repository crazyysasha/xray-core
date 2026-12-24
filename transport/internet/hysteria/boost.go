package hysteria

// CrazyCorp VPN patch: small UDP packets (games, calls) sent more than once
// when the line loses packets, and what the app shows of the line.
//
// The app's profile says how ("boost" of the hysteria outbound). The app tells
// the node, which repeats the same way in its own direction, but only to users
// it was told may have it (MayBoost). Each side goes by the packets it loses
// itself: QUIC knows them from the acknowledgements, so nothing is measured
// with traffic of its own.
//
// Copies are taken back when they make things worse: a network that caps the
// amount of data drops more, the more is sent.

import (
	"encoding/json"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apernet/quic-go"
	"github.com/xtls/xray-core/transport/internet/hysteria/congestion/bbr"
	"github.com/xtls/xray-core/transport/internet/lines"
)

// Boost is how small packets are repeated.
type Boost struct {
	// Min and Max: how many times a packet is sent, 1 to 4. Between them the
	// losses decide; the same number twice means always that many.
	Min int `json:"min"`
	Max int `json:"max"`
	// At: per cent of packets lost from which it's 2, 3 and 4 times.
	At []float64 `json:"at,omitempty"`
	// Size is the largest packet repeated, in bytes.
	Size int `json:"size,omitempty"`
	// Skip are the ports of the other side whose packets aren't repeated.
	Skip []uint16 `json:"skip,omitempty"`
	// Gaps: milliseconds from the packet to its copies. Losses come in runs,
	// so copies sent at once are lost together with it.
	Gaps []int `json:"gaps,omitempty"`
}

const (
	maxTimes     = 4
	maxBoostSize = 1000
	maxBoostGap  = 200 // ms
	// boostFloor is the least congestion window while copies go out, in
	// packets. BBR's own four stop the line for seconds when a run of losses
	// takes them all.
	boostFloor = 32
)

// Checked gives b with everything within limits, and the defaults filled in;
// nil when it asks for no copies.
func (b *Boost) Checked() *Boost {
	if b == nil || b.Max < 2 {
		return nil
	}
	c := &Boost{
		Max:  min(b.Max, maxTimes),
		At:   []float64{5, 15, 20},
		Size: 600,
		Skip: []uint16{443, 53},
		Gaps: []int{20, 60, 100},
	}
	c.Min = min(max(b.Min, 1), c.Max)
	for i, v := range b.At[:min(len(b.At), len(c.At))] {
		c.At[i] = min(max(v, 1), 100)
	}
	for i := 1; i < len(c.At); i++ {
		c.At[i] = max(c.At[i], c.At[i-1])
	}
	for i, v := range b.Gaps[:min(len(b.Gaps), len(c.Gaps))] {
		c.Gaps[i] = min(max(v, 0), maxBoostGap)
	}
	if b.Size > 0 {
		c.Size = min(b.Size, maxBoostSize)
	}
	if b.Skip != nil {
		c.Skip = b.Skip[:min(len(b.Skip), 32)]
	}
	return c
}

// Takes tells whether a packet of size to or from port is repeated.
func (b *Boost) Takes(size int, port uint16) bool {
	return size <= b.Size && !slices.Contains(b.Skip, port)
}

// MayBoost tells whether the node repeats packets for a user, and takes theirs;
// nil: for nobody. The node's build sets it.
var MayBoost func(email string) bool

// Line is one QUIC connection as this side sees it.
type Line struct {
	conn   *quic.Conn
	counts *bbr.Line // nil with another congestion control
	client bool

	boost   atomic.Pointer[Boost] // what to repeat now; nil: nothing
	pending atomic.Int32          // copies waiting to go out
	copies  copyControl

	mu      sync.Mutex
	acked   uint64
	lost    uint64
	started time.Time
	loss    float64 // 0..1, smoothed
	seen    int     // packets loss is made of, up to a few hundred
	peer    float64 // the other side's loss, 0..1; under 0: not told
	want    *Boost  // the client: what the profile asks for
	told    time.Time
	tries   int
	agreed  bool
}

func newLine(conn *quic.Conn, counts *bbr.Line, client bool) *Line {
	l := &Line{conn: conn, counts: counts, client: client, peer: -1}
	if client {
		track(l)
	}
	return l
}

// measure takes in what was acknowledged and lost since the last time; the
// lock is held. True when there's a new number to go by.
func (l *Line) measure(now time.Time) (sent, lost int, ok bool) {
	if l.counts == nil {
		return 0, 0, false
	}
	a, x := l.counts.Acked.Load(), l.counts.Lost.Load()
	n := int(a - l.acked + x - l.lost)
	took := now.Sub(l.started)
	switch {
	case took > 10*time.Second && n < 20:
		// Too little to say anything: a new count.
		l.started, l.acked, l.lost = now, a, x
		return 0, 0, false
	case took < time.Second || n < 40 && took < 3*time.Second || n < 10:
		return 0, 0, false
	}
	lost = int(x - l.lost)
	sample := float64(lost) / float64(n)
	l.started, l.acked, l.lost = now, a, x
	l.loss += float64(n) / float64(n+min(l.seen, 100)) * (sample - l.loss)
	l.seen = min(l.seen+n, 1000)
	return n, lost, true
}

// Times is how many times to send the next small packet; under 2, once.
func (l *Line) Times() int { return l.timesAt(time.Now()) }

func (l *Line) timesAt(now time.Time) int {
	b := l.boost.Load()
	if b == nil {
		return 1
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if sent, lost, ok := l.measure(now); ok {
		l.copies.step(now, l.loss, sent, lost, b)
	}
	return l.copies.times(b)
}

// Boost is what to repeat now; nil: nothing.
func (l *Line) Boost() *Boost { return l.boost.Load() }

func (l *Line) setBoost(b *Boost) {
	old := l.boost.Load()
	if (old == nil) != (b == nil) {
		l.mu.Lock()
		l.copies = copyControl{}
		l.mu.Unlock()
	}
	l.boost.Store(b)
	if l.counts == nil {
		return
	}
	if b != nil {
		l.counts.Floor.Store(boostFloor)
	} else {
		l.counts.Floor.Store(0)
	}
}

// maxPending: the queue of datagrams holds 32, and whoever adds one more waits.
// Copies never wait there in crowds: late, they help nobody.
const maxPending = 64

// Later sends a copy after a while; send is called on its own.
func (l *Line) Later(after time.Duration, send func()) {
	if l.pending.Add(1) > maxPending {
		l.pending.Add(-1)
		return
	}
	time.AfterFunc(after, func() {
		defer l.pending.Add(-1)
		send()
	})
}

// copyControl picks how many times, between the profile's Min and Max.
type copyControl struct {
	now int // times; 0: not started

	// Since the last change: when it was, and the packets counted and lost.
	at         time.Time
	sent, lost int

	base  float64 // the loss before the last step up; under 0: not known
	doubt bool    // worse once; a run of losses looks like that too

	// trial: fewer copies for a moment, to see whether they were the cause.
	trial bool
	from  int     // the number to go back to if they weren't
	high  float64 // the loss with that many

	// limit holds the number down after they were, until the given time.
	limit    int
	limitEnd time.Time
	limitFor time.Duration
}

const (
	settleTime    = 3 * time.Second
	settlePackets = 120
	limitFirst    = time.Minute
	limitLongest  = 8 * time.Minute
)

// worse: the loss grew by more than chance.
func worse(loss, base float64) bool { return loss > base+max(0.1, 0.35*base) }

func (c *copyControl) times(b *Boost) int {
	if c.now == 0 {
		return b.Min
	}
	return min(c.now, b.Max)
}

// wanted goes by the profile's thresholds; back down once well under them.
func (c *copyControl) wanted(loss float64, b *Boost) int {
	n := 1
	for i, at := range b.At {
		at /= 100
		if loss >= at || c.now > i+1 && loss >= at*0.6 {
			n = i + 2
		}
	}
	return min(max(n, b.Min), b.Max)
}

func (c *copyControl) set(n int, now time.Time) {
	c.now, c.at, c.sent, c.lost = n, now, 0, 0
}

// step takes in the packets counted since the last call, and the smoothed loss.
func (c *copyControl) step(now time.Time, loss float64, sent, lost int, b *Boost) {
	if c.now == 0 {
		c.base = -1
		c.set(b.Min, now)
	}
	if c.now > b.Max {
		c.set(b.Max, now)
	}
	c.sent += sent
	c.lost += lost
	settled := now.Sub(c.at) >= settleTime && c.sent >= settlePackets
	since := float64(c.lost) / float64(c.sent)
	if c.limit > 0 && now.After(c.limitEnd) {
		c.limit = 0
	}

	if c.trial {
		if !settled {
			return
		}
		c.trial = false
		if since < c.high-max(0.06, 0.2*c.high) {
			// It was the copies: no more than this for a while, longer each time.
			c.limit = c.now
			c.limitFor = min(max(c.limitFor*2, limitFirst), limitLongest)
			c.limitEnd = now.Add(c.limitFor)
			if c.base < 0 {
				c.base = since
			}
			c.set(c.now, now)
		} else {
			// The line itself got worse.
			c.base = max(since, c.high)
			c.set(c.from, now)
		}
		return
	}

	if c.now > 1 && settled {
		unknown := c.base < 0 && since > 0.15
		if unknown || c.base >= 0 && worse(since, c.base) {
			if !unknown && !c.doubt {
				c.doubt = true
				c.set(c.now, now)
				return
			}
			c.doubt, c.trial = false, true
			c.from, c.high = c.now, since
			c.set(c.now/2, now)
			return
		}
		c.doubt = false
		c.base = max(c.base, since)
		c.set(c.now, now)
	}

	want := c.wanted(loss, b)
	if c.limit > 0 {
		want = min(want, c.limit)
	}
	switch {
	case want > c.now:
		if c.now == 1 || c.base < 0 {
			c.base = max(loss, float64(lost)/float64(sent))
		}
		c.set(want, now)
	case want < c.now:
		c.set(want, now)
	}
}

// What the two sides tell each other, inside a UDP message older builds drop
// (proxy/hysteria/boost.go).

type hello struct {
	Boost *Boost `json:"boost,omitempty"`
}

type answer struct {
	On   bool    `json:"on"`
	Loss float64 `json:"loss"` // per cent; under 0: not known
}

// Ask sets what the client's profile wants.
func (l *Line) Ask(b *Boost) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.want = b
	if b != nil && l.counts != nil {
		// Before the node has agreed: the first seconds may lose the most.
		l.counts.Floor.Store(boostFloor)
	}
}

// Hello is what the client has to say now, or nil.
func (l *Line) Hello() []byte {
	if !l.client {
		return nil
	}
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	every := time.Second
	if l.agreed {
		every = 10 * time.Second
	} else if l.tries >= 5 {
		every = 10 * time.Second // an old node, or a line this bad
	}
	if now.Sub(l.told) < every {
		return nil
	}
	if l.agreed {
		// Until the answer comes, back to asking often.
		l.agreed, l.tries = false, 0
	}
	l.told = now
	l.tries++
	b, _ := json.Marshal(hello{l.want})
	return b
}

// Heard takes what the other side said, and gives the answer to send, if any.
// may: whether this user may have copies; only the node asks.
func (l *Line) Heard(data []byte, may func() bool) []byte {
	if l.client {
		var a answer
		if json.Unmarshal(data, &a) != nil {
			return nil
		}
		l.mu.Lock()
		l.agreed = true
		if a.Loss >= 0 {
			l.peer = min(a.Loss/100, 1)
		} else {
			l.peer = -1
		}
		want := l.want
		l.mu.Unlock()
		if !a.On {
			want = nil
		}
		l.setBoost(want)
		return nil
	}
	var h hello
	if json.Unmarshal(data, &h) != nil {
		return nil
	}
	b := h.Boost.Checked()
	if b != nil && !may() {
		b = nil
	}
	l.setBoost(b)
	l.mu.Lock()
	l.measure(time.Now())
	a := answer{On: b != nil, Loss: -1}
	if l.seen >= 50 {
		a.Loss = math.Round(l.loss*1000) / 10
	}
	l.mu.Unlock()
	out, _ := json.Marshal(a)
	return out
}

// What the app shows (transport/internet/lines).

var (
	linesMu sync.Mutex
	open    []*Line
)

func track(l *Line) {
	linesMu.Lock()
	defer linesMu.Unlock()
	open = append(slices.DeleteFunc(open, (*Line).gone), l)
}

func (l *Line) gone() bool { return l.conn.Context().Err() != nil }

func init() {
	lines.Add("hysteria", func() (best *lines.Stats) {
		linesMu.Lock()
		all := slices.Clone(open)
		linesMu.Unlock()
		for _, l := range all {
			if s := l.stats(); s != nil && (best == nil || s.Age <= best.Age) {
				best = s
			}
		}
		return best
	})
}

func (l *Line) stats() *lines.Stats {
	if l.gone() {
		return nil
	}
	now := time.Now()
	s := &lines.Stats{RTT: int(l.conn.ConnectionStats().SmoothedRTT.Milliseconds())}
	b := l.boost.Load()
	l.mu.Lock()
	defer l.mu.Unlock()
	if sent, lost, ok := l.measure(now); ok && b != nil {
		l.copies.step(now, l.loss, sent, lost, b)
	}
	if l.counts != nil {
		if at := l.counts.Heard(); !at.IsZero() {
			s.Age = int(now.Sub(at).Seconds())
		}
	}
	if l.seen >= 50 {
		s.Loss = lines.Percent(l.loss)
	}
	if l.peer >= 0 {
		s.Down = lines.Percent(l.peer)
	}
	if b != nil {
		s.Times = l.copies.times(b)
	}
	return s
}
