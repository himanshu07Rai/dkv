package cluster

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
)

// stats holds node counters exposed on /metrics.
type stats struct {
	puts        atomic.Uint64
	gets        atomic.Uint64
	quorumErrs  atomic.Uint64
	readRepairs atomic.Uint64
	aeRepairs   atomic.Uint64
}

// StartHTTP serves /healthz, /status and /metrics on addr and returns the
// bound address (useful with "127.0.0.1:0" in tests). Node.Close stops it.
func (n *Node) StartHTTP(addr string) (string, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return "", err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("/status", n.handleStatus)
	mux.HandleFunc("/metrics", n.handleMetrics)
	srv := &http.Server{Handler: mux}
	n.httpSrv = srv
	go srv.Serve(ln)
	return ln.Addr().String(), nil
}

func (n *Node) handleStatus(w http.ResponseWriter, r *http.Request) {
	st := map[string]any{
		"node_id": n.ID,
		"peers":   len(n.peers),
		"n":       n.N,
		"w":       n.W,
		"r":       n.R,
		"lsn":     n.store.LSN(),
		"keys":    n.store.KeyCount(),
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(st)
}

func (n *Node) handleMetrics(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintf(w, "# TYPE kvd_puts_total counter\nkvd_puts_total %d\n", n.stats.puts.Load())
	fmt.Fprintf(w, "# TYPE kvd_gets_total counter\nkvd_gets_total %d\n", n.stats.gets.Load())
	fmt.Fprintf(w, "# TYPE kvd_quorum_errors_total counter\nkvd_quorum_errors_total %d\n", n.stats.quorumErrs.Load())
	fmt.Fprintf(w, "# TYPE kvd_read_repairs_total counter\nkvd_read_repairs_total %d\n", n.stats.readRepairs.Load())
	fmt.Fprintf(w, "# TYPE kvd_anti_entropy_repairs_total counter\nkvd_anti_entropy_repairs_total %d\n", n.stats.aeRepairs.Load())
	fmt.Fprintf(w, "# TYPE kvd_lsn gauge\nkvd_lsn %d\n", n.store.LSN())
	fmt.Fprintf(w, "# TYPE kvd_keys gauge\nkvd_keys %d\n", n.store.KeyCount())
}
