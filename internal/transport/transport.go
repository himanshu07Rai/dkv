// Package transport frames protocol.Message over TCP:
//
//	[4-byte big-endian length][gob payload]
//
// One request per connection; the server writes one response and closes.
package transport

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"dkv/internal/protocol"
)

const (
	maxFrameSize = 16 << 20 // 16 MiB cap on any message
	dialTimeout  = time.Second
	rpcTimeout   = 2 * time.Second
)

// Handler answers one decoded message.
type Handler func(protocol.Message) protocol.Message

// Server accepts connections on a listener and dispatches each message to h.
type Server struct {
	ln      net.Listener
	handler Handler
}

// NewServer wraps an already-bound listener.
func NewServer(ln net.Listener, h Handler) *Server {
	return &Server{ln: ln, handler: h}
}

// Addr returns the listener address.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Serve accepts connections until the listener is closed.
func (s *Server) Serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handle(conn)
	}
}

func (s *Server) handle(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(rpcTimeout))
	m, err := readMessage(conn)
	if err != nil {
		return
	}
	resp := s.handler(m)
	_ = writeMessage(conn, resp)
}

// Close stops accepting.
func (s *Server) Close() error { return s.ln.Close() }

// Send performs one request/response round trip with the node at addr.
func Send(addr string, m protocol.Message) (protocol.Message, error) {
	conn, err := net.DialTimeout("tcp", addr, dialTimeout)
	if err != nil {
		return protocol.Message{}, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(rpcTimeout))
	if err := writeMessage(conn, m); err != nil {
		return protocol.Message{}, err
	}
	return readMessage(conn)
}

func writeMessage(w io.Writer, m protocol.Message) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(m); err != nil {
		return err
	}
	if buf.Len() > maxFrameSize {
		return fmt.Errorf("transport: message too large: %d bytes", buf.Len())
	}
	frame := make([]byte, 4+buf.Len())
	binary.BigEndian.PutUint32(frame[:4], uint32(buf.Len()))
	copy(frame[4:], buf.Bytes())
	_, err := w.Write(frame)
	return err
}

func readMessage(r io.Reader) (protocol.Message, error) {
	var lb [4]byte
	if _, err := io.ReadFull(r, lb[:]); err != nil {
		return protocol.Message{}, err
	}
	n := binary.BigEndian.Uint32(lb[:])
	if n == 0 || n > maxFrameSize {
		return protocol.Message{}, errors.New("transport: frame size invalid")
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return protocol.Message{}, err
	}
	var m protocol.Message
	if err := gob.NewDecoder(bytes.NewReader(body)).Decode(&m); err != nil {
		return protocol.Message{}, err
	}
	return m, nil
}
