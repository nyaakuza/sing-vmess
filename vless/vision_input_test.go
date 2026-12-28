package vless

import (
	"bytes"
	"crypto/tls"
	"net"
	"testing"
)

func TestVisionInputBuffers(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	stream := tls.Client(left, &tls.Config{ServerName: "example.invalid"})
	info, err := extractVisionConnInfo(stream, stream)
	if err != nil || info.netConn != left || info.rawConn != left || info.input == nil || info.rawInput == nil {
		t.Fatalf("failed to locate TLS buffers: %v", err)
	}

	var fields struct {
		input    bytes.Reader
		rawInput bytes.Buffer
	}
	if err := extractInputFields(&fields, info); err != nil || info.input != &fields.input || info.rawInput != &fields.rawInput {
		t.Fatal("buffer references do not belong to the connection")
	}
	for _, invalid := range []any{nil, stream.NetConn(), &struct{ input, rawInput bytes.Buffer }{}} {
		if err := extractInputFields(invalid, info); err == nil {
			t.Fatal("accepted incompatible buffer layout")
		}
	}
}
