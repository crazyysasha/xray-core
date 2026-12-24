package hysteria

import (
	"encoding/json"
	"math/rand"
	"testing"
	"time"

	"github.com/xtls/xray-core/transport/internet/hysteria/congestion/bbr"
)

// play sends 30 packets of 190 bytes a second for a while over a line that
// loses loss of them, by itself or in runs, and lets through capped bits a
// second (0: any). It gives the share that arrived and the times sent, by second.
func play(r *rand.Rand, b *Boost, secs int, capped float64, runs bool, loss func(sec int) float64) (arrived float64, times []int) {
	l := &Line{counts: &bbr.Line{}, peer: -1}
	l.setBoost(b)
	now := time.Unix(1e9, 0)
	type copyAt struct {
		at time.Duration
		id int
	}
	const step = time.Second / 30
	var queue []copyAt
	got := map[int]bool{}
	tokens, last := 15000.0, time.Duration(0)
	bad, turn := false, time.Duration(0)
	n := secs * 30
	send := func(at time.Duration, id int) {
		p := loss(int(at / time.Second))
		lost := r.Float64() < p
		if runs {
			for turn < at {
				bad = !bad
				mean := 0.08
				if !bad {
					mean *= (1 - p) / p
				}
				turn += time.Duration(r.ExpFloat64() * mean * float64(time.Second))
			}
			lost = bad
		}
		if capped > 0 {
			tokens = min(tokens+(at-last).Seconds()*capped/8, 15000)
			last = at
			if tokens < 190 {
				lost = true
			} else {
				tokens -= 190
			}
		}
		if lost {
			l.counts.Lost.Add(1)
		} else {
			l.counts.Acked.Add(1)
			got[id] = true
		}
	}
	for i := range n {
		at := time.Duration(i) * step
		for {
			first := -1
			for j, c := range queue {
				if c.at <= at && (first < 0 || c.at < queue[first].at) {
					first = j
				}
			}
			if first < 0 {
				break
			}
			send(queue[first].at, queue[first].id)
			queue = append(queue[:first], queue[first+1:]...)
		}
		k := l.timesAt(now.Add(at))
		send(at, i)
		for j := range k - 1 {
			queue = append(queue, copyAt{at + time.Duration(b.Gaps[j])*time.Millisecond, i})
		}
		if i%30 == 0 {
			times = append(times, k)
		}
	}
	return float64(len(got)) / float64(n), times
}

func always(p float64) func(int) float64 { return func(int) float64 { return p } }

func TestCopiesByLoss(t *testing.T) {
	auto := (&Boost{Min: 1, Max: 4}).Checked()
	for _, c := range []struct {
		name   string
		b      *Boost
		capped float64
		runs   bool
		loss   float64
		least  float64 // the share that arrives, over 20 plays
		mean   float64 // and the times sent, at most
	}{
		{"clean", auto, 0, false, 0, 1, 1},
		{"1 %", auto, 0, false, 0.01, 0.985, 1.1},
		{"8 %", auto, 0, false, 0.08, 0.98, 2.2},
		{"25 %", auto, 0, false, 0.25, 0.98, 4},
		{"40 %", auto, 0, false, 0.4, 0.95, 4},
		{"runs 20 %", auto, 0, true, 0.2, 0.88, 4},
		{"runs 40 %", auto, 0, true, 0.4, 0.82, 4},
		{"capped, 5 %", auto, 100e3, false, 0.05, 0.94, 4},
		{"capped, 20 %", auto, 100e3, false, 0.2, 0.92, 4},
		{"capped, always 3", (&Boost{Min: 3, Max: 3}).Checked(), 100e3, false, 0.2, 0.78, 3},
		{"capped below the game", auto, 40e3, false, 0.05, 0.82, 1.5},
	} {
		sum, times, n := 0.0, 0, 0
		for seed := range 20 {
			got, k := play(rand.New(rand.NewSource(int64(seed))), c.b, 120, c.capped, c.runs, always(c.loss))
			sum += got
			for _, v := range k {
				times += v
				n++
			}
		}
		mean := float64(times) / float64(n)
		t.Logf("%-22s arrived %.3f, sent %.2f times", c.name, sum/20, mean)
		if sum/20 < c.least || mean > c.mean {
			t.Errorf("%s: want at least %.2f, at most %.1f times", c.name, c.least, c.mean)
		}
	}
}

func TestCopiesFollowTheLine(t *testing.T) {
	auto := (&Boost{Min: 1, Max: 4}).Checked()
	// Good, then bad for a while, then good.
	_, k := play(rand.New(rand.NewSource(1)), auto, 180, 0, false, func(s int) float64 {
		if s >= 60 && s < 120 {
			return 0.3
		}
		return 0
	})
	if k[55] != 1 || k[70] != 4 || k[118] != 4 || k[150] != 1 {
		t.Fatalf("times by second: %v", k)
	}
}

func TestBoostLimits(t *testing.T) {
	if (*Boost)(nil).Checked() != nil || (&Boost{Min: 1, Max: 1}).Checked() != nil {
		t.Fatal("no copies asked for")
	}
	b := (&Boost{Min: 9, Max: 9, Size: 5000, At: []float64{50, 10}, Gaps: []int{-1, 9999}}).Checked()
	if b.Min != 4 || b.Max != 4 || b.Size != maxBoostSize || b.At[1] != 50 || b.Gaps[0] != 0 || b.Gaps[1] != maxBoostGap || len(b.Gaps) != 3 {
		t.Fatalf("%+v", b)
	}
	if b.Takes(100, 443) || b.Takes(100, 53) || b.Takes(1001, 7000) || !b.Takes(1000, 7000) {
		t.Fatal("sites, DNS and large packets go once")
	}
}

func TestNodeAsksForTheRight(t *testing.T) {
	phone := &Line{client: true, counts: &bbr.Line{}, peer: -1}
	node := &Line{counts: &bbr.Line{}, peer: -1}
	phone.Ask((&Boost{Min: 2, Max: 2}).Checked())
	may := true
	talk := func() {
		phone.told = time.Time{}
		phone.Heard(node.Heard(phone.Hello(), func() bool { return may }), nil)
	}
	talk()
	if phone.Boost() == nil || node.Boost() == nil || phone.Times() != 2 || node.counts.Floor.Load() != boostFloor {
		t.Fatal("both repeat")
	}
	may = false // the plan ended
	talk()
	if phone.Boost() != nil || node.Boost() != nil || phone.Times() != 1 || node.counts.Floor.Load() != 0 {
		t.Fatal("neither repeats")
	}
	var a answer
	if json.Unmarshal(node.Heard([]byte(`{}`), nil), &a) != nil || a.On || a.Loss != -1 {
		t.Fatal("an app without the boost still learns the loss")
	}
	if node.Heard([]byte(`nonsense`), nil) != nil {
		t.Fatal("no answer to nonsense")
	}
}
