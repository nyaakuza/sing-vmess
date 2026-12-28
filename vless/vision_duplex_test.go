package vless

import (
	"crypto/tls"
	"io"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing/common/logger"
)

func TestVisionFullDuplex(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	deadline := time.Now().Add(5 * time.Second)
	done := make(chan error, 4)
	for _, raw := range []net.Conn{left, right} {
		if err := raw.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		// Exercise framing on the pipe without a TLS handshake.
		conn, err := NewVisionConn(raw, tls.Client(raw, &tls.Config{ServerName: "example.invalid"}), [16]byte{}, logger.NOP(), false)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			for i := 0; i < 12; i++ {
				if _, err := conn.Write([]byte{byte(i)}); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
		go func() {
			var b [12]byte
			_, err := io.ReadFull(conn, b[:])
			if err == nil && b != [12]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11} {
				t.Errorf("unexpected payload: %v", b)
			}
			done <- err
		}()
	}
	for i := 0; i < 4; i++ {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
}
