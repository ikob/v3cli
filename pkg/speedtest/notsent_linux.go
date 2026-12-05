package speedtest

import (
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

// setNotSentLowat limits the unsent data the kernel keeps for this socket
// (TCP_NOTSENT_LOWAT). Data in flight is not limited, so the throughput is
// not, but a write waits while more than n bytes are queued unsent.
func setNotSentLowat(c net.Conn, n int) error {
	sc, ok := c.(syscall.Conn)
	if !ok {
		return nil
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return err
	}
	var errSock error
	if err := rc.Control(func(fd uintptr) {
		errSock = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT, n)
	}); err != nil {
		return err
	}
	return errSock
}

// appliedNotSentLowat is the TCP_NOTSENT_LOWAT set on the sockets.
func appliedNotSentLowat() int { return notSentLowat }
