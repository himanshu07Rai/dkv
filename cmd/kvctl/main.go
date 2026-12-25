// kvctl talks to one node: kvctl -addr host:port put foo bar | get foo
package main

import (
	"flag"
	"fmt"
	"os"

	"dkv/internal/protocol"
	"dkv/internal/transport"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7001", "node address")
	flag.Parse()
	if flag.NArg() < 1 {
		usage()
	}
	var m protocol.Message
	switch flag.Arg(0) {
	case "put":
		if flag.NArg() != 3 {
			usage()
		}
		m = protocol.Message{Type: protocol.TypePut, Key: flag.Arg(1), Value: []byte(flag.Arg(2))}
	case "get":
		if flag.NArg() != 2 {
			usage()
		}
		m = protocol.Message{Type: protocol.TypeGet, Key: flag.Arg(1)}
	default:
		usage()
	}
	resp, err := transport.Send(*addr, m)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	if !resp.OK {
		fmt.Fprintln(os.Stderr, "error:", resp.Err)
		os.Exit(1)
	}
	if m.Type == protocol.TypeGet {
		if !resp.Found {
			fmt.Println("(not found)")
			return
		}
		fmt.Println(string(resp.Value))
		return
	}
	fmt.Printf("ok lsn=%d\n", resp.LSN)
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: kvctl -addr host:port put <key> <value> | get <key>")
	os.Exit(2)
}
