package hysteria

import (
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/transport/internet/hysteria"
	"google.golang.org/protobuf/proto"
)

func TestBoostStaysInConfig(t *testing.T) {
	c := &ClientConfig{Server: &protocol.ServerEndpoint{Address: net.NewIPOrDomain(net.LocalHostIP), Port: 1}}
	if BoostOf(c) != nil {
		t.Fatal("none asked for")
	}
	SetBoost(c, &hysteria.Boost{Min: 1, Max: 3, Size: 300})
	raw, err := proto.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	back := new(ClientConfig)
	if err := proto.Unmarshal(raw, back); err != nil {
		t.Fatal(err)
	}
	if b := BoostOf(back); b == nil || b.Max != 3 || b.Size != 300 || len(b.Skip) != 2 {
		t.Fatalf("%+v", b)
	}
}

func TestNumbers(t *testing.T) {
	var n numbers
	for _, c := range []struct {
		id    uint16
		first bool
	}{
		{65000, true}, {65000, false}, {65002, true}, {65001, true}, {65001, false},
		{65535, true}, {1, true}, {65535, false}, {1, false}, {65002, false},
		{900, true}, {65535, false}, {900, false}, {899, true},
		{30000, true}, {30000, false}, {900, true}, // far away: a new count
	} {
		if got := n.first(c.id); got != c.first {
			t.Fatalf("%d: first %v", c.id, got)
		}
	}
	n = numbers{}
	for i := range 5000 {
		if id := uint16(i + 1); !n.first(id) || n.first(id) {
			t.Fatal(id)
		}
	}
}

func TestCopiesLookLikeNothingToOldBuilds(t *testing.T) {
	d := &Defragger{}
	for _, m := range []*UDPMessage{
		{PacketID: 7, FragID: fragCopy, FragCount: fragOfBoost, Addr: "a:1", Data: []byte("x")},
		{FragID: fragTalk, FragCount: fragOfBoost, Addr: "a:1", Data: []byte("{}")},
	} {
		if d.Feed(m) != nil {
			t.Fatal("an old build takes it for a packet")
		}
	}
	if d.Feed(&UDPMessage{PacketID: 7, FragCount: 1, Addr: "a:1", Data: []byte("x")}) == nil {
		t.Fatal("an old build takes a numbered packet")
	}
}

func TestReaderWithoutBoost(t *testing.T) {
	// No copies agreed: they are dropped, everything else goes on as before.
	r := boostReader{line: &hysteria.Line{}}
	for _, c := range []struct {
		m    UDPMessage
		take bool
	}{
		{UDPMessage{FragCount: 1}, true},
		{UDPMessage{FragCount: 1}, true},
		{UDPMessage{PacketID: 9, FragID: 1, FragCount: 3}, true},
		{UDPMessage{PacketID: 9, FragID: fragCopy, FragCount: fragOfBoost}, false},
		{UDPMessage{PacketID: 9, FragCount: 1}, true},
		{UDPMessage{PacketID: 9, FragCount: 1}, false},
		{UDPMessage{PacketID: 9, FragID: 200, FragCount: 3}, false},
	} {
		if got := r.take(&c.m); got != c.take {
			t.Fatalf("%+v: %v", c.m, got)
		}
	}
}
