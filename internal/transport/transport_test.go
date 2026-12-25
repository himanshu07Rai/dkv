package transport

import (
	"net"
	"testing"

	"dkv/internal/protocol"
)

func TestSendRoundTrip(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(ln, func(m protocol.Message) protocol.Message {
		return protocol.Message{OK: true, Key: m.Key, Value: append([]byte("echo:"), m.Value...), From: m.From}
	})
	go srv.Serve()
	defer srv.Close()

	resp, err := Send(srv.Addr(), protocol.Message{Type: protocol.TypePut, Key: "k", Value: []byte("v"), From: 7})
	if err != nil {
		t.Fatal(err)
	}
	if !resp.OK || resp.Key != "k" || string(resp.Value) != "echo:v" || resp.From != 7 {
		t.Fatalf("response = %+v", resp)
	}
}

func TestSendToDeadAddressFails(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	if _, err := Send(addr, protocol.Message{Type: protocol.TypeGet, Key: "k"}); err == nil {
		t.Fatal("expected error dialing closed listener")
	}
}
