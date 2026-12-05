//go:build !linux

package speedtest

import "net"

// setNotSentLowat: TCP_NOTSENT_LOWAT is set on Linux only.
func setNotSentLowat(c net.Conn, n int) error { return nil }

// appliedNotSentLowat: not set outside Linux.
func appliedNotSentLowat() int { return 0 }
