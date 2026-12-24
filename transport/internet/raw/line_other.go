//go:build !linux && !darwin

package raw

import "syscall"

func readTCP(syscall.RawConn) (tcpState, bool) { return tcpState{}, false }
