package cluster

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
)

func TestHTTPStatusAndMetrics(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	node, err := New(1, ln, nil, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node.Serve()
	t.Cleanup(func() { node.Close() })
	addr, err := node.StartHTTP("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Put("k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := node.Get("k"); err != nil {
		t.Fatal(err)
	}

	resp, err := http.Get("http://" + addr + "/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var st map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	if st["node_id"].(float64) != 1 || st["keys"].(float64) != 1 || st["n"].(float64) != 1 {
		t.Fatalf("status = %v", st)
	}

	mresp, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer mresp.Body.Close()
	body, err := io.ReadAll(mresp.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"kvd_puts_total 1", "kvd_gets_total 1", "kvd_quorum_errors_total 0"} {
		if !strings.Contains(string(body), want) {
			t.Fatalf("metrics missing %q:\n%s", want, body)
		}
	}
}
