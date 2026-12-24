// Package lines is a CrazyCorp VPN patch: how the way to the node is, for the
// app to show, under "cpn" in the metrics (/debug/vars). Taken from what QUIC
// and TCP know anyway, so asking sends nothing. No addresses, no counts of
// anyone's traffic.
package lines

import (
	"encoding/json"
	"expvar"
	"math"
	"sync"
)

type Stats struct {
	RTT  int      `json:"rtt"`            // ms
	Loss *float64 `json:"loss,omitempty"` // per cent, from here to the node
	Down *float64 `json:"down,omitempty"` // per cent, from the node, as it says
	Age  int      `json:"age"`            // seconds since the node was heard
	// Times a small packet is sent now; absent while there are no copies.
	Times int `json:"times,omitempty"`
}

var (
	mu   sync.Mutex
	from = map[string]func() *Stats{}
)

// Add says where to ask about a kind of connection; nil from it: none open.
func Add(kind string, ask func() *Stats) {
	mu.Lock()
	defer mu.Unlock()
	from[kind] = ask
}

func all() map[string]*Stats {
	mu.Lock()
	defer mu.Unlock()
	out := map[string]*Stats{}
	for kind, ask := range from {
		if s := ask(); s != nil {
			out[kind] = s
		}
	}
	return out
}

func Percent(share float64) *float64 {
	v := math.Round(share*1000) / 10
	return &v
}

type published struct{}

func (published) String() string {
	b, _ := json.Marshal(all())
	return string(b)
}

func init() { expvar.Publish("cpn", published{}) }
