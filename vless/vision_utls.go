//go:build with_utls

package vless

import (
	"net"

	N "github.com/sagernet/sing/common/network"

	utls "github.com/metacubex/utls"
)

func init() {
	tlsRegistry = append(tlsRegistry, func(conn net.Conn) netConnProvider {
		if uConn, ok := N.CastReader[*utls.UConn](conn); ok {
			return uConn.Conn
		}
		if tlsConn, ok := N.CastReader[*utls.Conn](conn); ok {
			return tlsConn
		}
		return nil
	})
}
