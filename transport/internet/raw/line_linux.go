package raw

import (
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

func readTCP(c syscall.RawConn) (s tcpState, ok bool) {
	err := c.Control(func(fd uintptr) {
		i, err := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
		if err != nil {
			return
		}
		s = tcpState{
			rtt:   time.Duration(i.Rtt) * time.Microsecond,
			sent:  uint64(i.Data_segs_out),
			again: uint64(i.Total_retrans),
			quiet: time.Duration(min(i.Last_ack_recv, i.Last_data_recv)) * time.Millisecond,
		}
		ok = i.State != 0 && i.State != 7 // closed
	})
	return s, ok && err == nil
}
