// kvctl talks to one node:
//
//	kvctl [-addr host:port] [-consistency one|quorum|all] put <key> <value>
//	kvctl [-addr host:port] [-consistency one|quorum|all] get <key>
//	kvctl [-addr host:port] [-consistency one|quorum|all] delete <key>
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
	consistency := flag.String("consistency", "quorum", "one|quorum|all")
	flag.Parse()
	if flag.NArg() < 1 {
		usage()
	}
	level, err := parseConsistency(*consistency)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(2)
	}
	var m protocol.Message
	switch flag.Arg(0) {
	case "put":
		if flag.NArg() != 3 {
			usage()
		}
		m = protocol.Message{Type: protocol.TypePut, Key: flag.Arg(1), Value: []byte(flag.Arg(2)), Consistency: level}
	case "get":
		if flag.NArg() != 2 {
			usage()
		}
		m = protocol.Message{Type: protocol.TypeGet, Key: flag.Arg(1), Consistency: level}
	case "delete":
		if flag.NArg() != 2 {
			usage()
		}
		m = protocol.Message{Type: protocol.TypeDelete, Key: flag.Arg(1), Consistency: level}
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
		if !resp.Found || resp.Deleted {
			fmt.Println("(not found)")
			return
		}
		fmt.Println(string(resp.Value))
		return
	}
	fmt.Printf("ok lsn=%d\n", resp.LSN)
}

func parseConsistency(s string) (protocol.Consistency, error) {
	switch s {
	case "one":
		return protocol.ConsistencyOne, nil
	case "quorum":
		return protocol.ConsistencyQuorum, nil
	case "all":
		return protocol.ConsistencyAll, nil
	default:
		return 0, fmt.Errorf("unknown consistency %q (use one|quorum|all)", s)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: kvctl [-addr host:port] [-consistency one|quorum|all] put <key> <value> | get <key> | delete <key>")
	os.Exit(2)
}
