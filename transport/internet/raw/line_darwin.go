package raw

import (
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

func readTCP(c syscall.RawConn) (s tcpState, ok bool) {
	err := c.Control(func(fd uintptr) {
		i, err := unix.GetsockoptTCPConnectionInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_CONNECTION_INFO)
		if err != nil {
			return
		}
		s = tcpState{
			rtt:   time.Duration(i.Srtt) * time.Millisecond,
			sent:  i.Txpackets,
			again: i.Txretransmitpackets,
			came:  i.Rxpackets,
			quiet: -1,
		}
		ok = i.State != 0
	})
	return s, ok && err == nil
}
