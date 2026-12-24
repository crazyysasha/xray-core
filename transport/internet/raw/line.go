package raw

// CrazyCorp VPN patch: how the way to the node is, by the kernel's own count
// for the Reality connections open now (transport/internet/lines).

import (
	"net"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/xtls/xray-core/transport/internet/lines"
)

// tcpState is what the kernel tells of one connection.
type tcpState struct {
	rtt         time.Duration
	sent, again uint64 // packets, and how many of them were repeats
	came        uint64 // packets
	// quiet is how long ago the node was heard; under 0: the system says only
	// what came.
	quiet time.Duration
}

type line struct {
	conn        syscall.RawConn
	sent, again uint64
	came        uint64
	heard       time.Time
}

const maxLines = 512

var (
	lineMu   sync.Mutex
	watched  []*line
	lossSeen struct {
		sent, again float64
	}
)

func watchLine(conn net.Conn) {
	c, ok := conn.(syscall.Conn)
	if !ok {
		return
	}
	raw, err := c.SyscallConn()
	if err != nil {
		return
	}
	lineMu.Lock()
	defer lineMu.Unlock()
	if len(watched) >= maxLines {
		watched = slices.DeleteFunc(watched, func(l *line) bool { _, ok := readTCP(l.conn); return !ok })
		if len(watched) >= maxLines {
			watched = slices.Delete(watched, 0, len(watched)-maxLines+1)
		}
	}
	watched = append(watched, &line{conn: raw})
}

func init() { lines.Add("reality", readLines) }

func readLines() *lines.Stats {
	lineMu.Lock()
	defer lineMu.Unlock()
	var rtts []time.Duration
	quiet := time.Duration(-1)
	var fresh []time.Duration
	watched = slices.DeleteFunc(watched, func(l *line) bool {
		s, ok := readTCP(l.conn)
		if !ok {
			return true
		}
		lossSeen.sent += float64(s.sent - min(l.sent, s.sent))
		lossSeen.again += float64(s.again - min(l.again, s.again))
		l.sent, l.again = s.sent, s.again
		if s.quiet < 0 {
			if s.came != l.came || l.heard.IsZero() {
				l.came, l.heard = s.came, time.Now()
			}
			s.quiet = time.Since(l.heard)
		}
		if s.rtt <= 0 {
			return false
		}
		if quiet < 0 || s.quiet < quiet {
			quiet = s.quiet
		}
		rtts = append(rtts, s.rtt)
		if s.quiet < 10*time.Second {
			fresh = append(fresh, s.rtt)
		}
		return false
	})
	if len(rtts) == 0 {
		return nil
	}
	if len(fresh) > 0 {
		rtts = fresh
	}
	slices.Sort(rtts)
	out := &lines.Stats{RTT: int(rtts[len(rtts)/2].Milliseconds()), Age: int(quiet.Seconds())}
	if lossSeen.sent >= 50 {
		out.Loss = lines.Percent(min(lossSeen.again/lossSeen.sent, 1))
	}
	// Older ones count for less.
	for lossSeen.sent > 500 {
		lossSeen.sent /= 2
		lossSeen.again /= 2
	}
	return out
}
