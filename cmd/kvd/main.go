package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"dkv/internal/cluster"
)

func main() {
	id := flag.Uint("id", 1, "node id (1..65535), must appear in -peers")
	peersFlag := flag.String("peers", "", "all nodes: id=host:port,id=host:port,...")
	data := flag.String("data", "./data", "data directory")
	snapInterval := flag.Duration("snapshot-interval", time.Hour, "snapshot interval")
	aeInterval := flag.Duration("anti-entropy-interval", 30*time.Second, "anti-entropy interval")
	httpAddr := flag.String("http-addr", "", "optional HTTP status/metrics listen address, e.g. 127.0.0.1:18081")
	flag.Parse()

	if *id == 0 || *id > 65535 {
		log.Fatal("-id must be 1..65535")
	}
	selfAddr, peers, err := parsePeers(*peersFlag, uint16(*id))
	if err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(*data, 0o755); err != nil {
		log.Fatal(err)
	}
	ln, err := net.Listen("tcp", selfAddr)
	if err != nil {
		log.Fatal(err)
	}
	node, err := cluster.New(uint16(*id), ln, peers, *data)
	if err != nil {
		log.Fatal(err)
	}
	node.Serve()
	node.RunAntiEntropy(*aeInterval)
	if *httpAddr != "" {
		got, err := node.StartHTTP(*httpAddr)
		if err != nil {
			log.Fatal(err)
		}
		log.Printf("http status on http://%s/status", got)
	}
	go func() {
		t := time.NewTicker(*snapInterval)
		defer t.Stop()
		for range t.C {
			if err := node.CreateSnapshot(); err != nil {
				log.Printf("snapshot: %v", err)
			}
		}
	}()
	log.Printf("node %d listening on %s (peers=%d)", *id, node.Addr(), len(peers))

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	if err := node.Close(); err != nil {
		log.Fatal(err)
	}
}

func parsePeers(s string, selfID uint16) (string, []cluster.Peer, error) {
	var selfAddr string
	var peers []cluster.Peer
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		idStr, addr, ok := strings.Cut(part, "=")
		if !ok {
			return "", nil, fmt.Errorf("bad peer %q", part)
		}
		id, err := strconv.Atoi(idStr)
		if err != nil || id <= 0 || id > 65535 {
			return "", nil, fmt.Errorf("bad peer id in %q", part)
		}
		if uint16(id) == selfID {
			selfAddr = addr
			continue
		}
		peers = append(peers, cluster.Peer{ID: uint16(id), Addr: addr})
	}
	if selfAddr == "" {
		return "", nil, errors.New("self id not found in -peers")
	}
	return selfAddr, peers, nil
}
