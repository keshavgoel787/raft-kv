package viz

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/keshavgoel787/raft-kv/internal/kv"
	"github.com/keshavgoel787/raft-kv/internal/raft"
)

// newTestServer starts a 3-node cluster with stores and a viz Server, and
// returns the Server, an httptest server for node 0's admin routes, and the
// stores.
func newTestServer(t *testing.T) (*Server, *httptest.Server, []*kv.Store, *raft.Network) {
	t.Helper()
	const n = 3
	net := raft.NewNetwork()
	done := make(chan struct{})
	nodes := make([]*raft.Node, n)
	stores := make([]*kv.Store, n)
	for i := range nodes {
		var peers []int
		for j := 0; j < n; j++ {
			if j != i {
				peers = append(peers, j)
			}
		}
		applyCh := make(chan raft.ApplyMsg)
		nodes[i] = raft.NewNode(i, peers, net, applyCh)
		net.Register(nodes[i])
		stores[i] = kv.New(nodes[i], applyCh, done)
	}
	s := New(nodes, net, func(id int) string { return "http://node" + string(rune('0'+id)) }, done)
	for _, node := range nodes {
		node.Start()
	}
	srv := httptest.NewServer(s.Handler(0))
	t.Cleanup(func() {
		srv.Close()
		for _, node := range nodes {
			node.Stop()
		}
		close(done)
	})
	return s, srv, stores, net
}

// leaderIn returns the index of the leader in f, or -1.
func leaderIn(f Frame) int {
	for i, nv := range f.Nodes {
		if nv.Role == "leader" {
			return i
		}
	}
	return -1
}

func waitForLeader(t *testing.T, s *Server) Frame {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if f := s.Snapshot(); leaderIn(f) >= 0 {
			return f
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no leader within 3s")
	return Frame{}
}

func TestSnapshotShowsLogsAndMessages(t *testing.T) {
	s, _, stores, _ := newTestServer(t)
	f := waitForLeader(t, s)
	leader := leaderIn(f)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := stores[leader].Put(ctx, "color", "blue"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * raft.HeartbeatInterval)

	f = s.Snapshot()
	if len(f.Nodes) != 3 {
		t.Fatalf("frame has %d nodes, want 3", len(f.Nodes))
	}
	log := f.Nodes[leader].Log
	if len(log) < 2 || log[0].Command != "no-op" || log[len(log)-1].Command != "put color=blue" {
		t.Fatalf("leader log = %+v, want a no-op first and put color=blue last", log)
	}
	if !log[len(log)-1].Committed {
		t.Fatalf("put entry not marked committed: %+v", log[len(log)-1])
	}
	if f.Nodes[leader].ElectionTimeoutMs < raft.ElectionTimeoutMin.Milliseconds() {
		t.Fatalf("electionTimeoutMs = %d, want >= %d", f.Nodes[leader].ElectionTimeoutMs, raft.ElectionTimeoutMin.Milliseconds())
	}
}

func post(t *testing.T, url string) int {
	t.Helper()
	resp, err := http.Post(url, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func TestAdminEndpoints(t *testing.T) {
	_, srv, _, net := newTestServer(t)

	if code := post(t, srv.URL+"/admin/disconnect?node=2"); code != http.StatusNoContent || net.IsConnected(2) {
		t.Fatalf("disconnect node 2: code %d, connected=%v", code, net.IsConnected(2))
	}
	if code := post(t, srv.URL+"/admin/connect?node=2"); code != http.StatusNoContent || !net.IsConnected(2) {
		t.Fatalf("connect node 2: code %d, connected=%v", code, net.IsConnected(2))
	}
	if code := post(t, srv.URL+"/admin/disconnect"); code != http.StatusNoContent || net.IsConnected(0) {
		t.Fatalf("disconnect self: code %d, connected=%v", code, net.IsConnected(0))
	}
	if code := post(t, srv.URL+"/admin/disconnect?node=7"); code != http.StatusBadRequest {
		t.Fatalf("disconnect bad node: code %d, want 400", code)
	}

	if code := post(t, srv.URL+"/admin/network?drop=0.25&delay=30ms"); code != http.StatusNoContent {
		t.Fatalf("set network: code %d", code)
	}
	if drop, delay := net.Unreliable(); drop != 0.25 || delay != 30*time.Millisecond {
		t.Fatalf("network = %v, %v; want 0.25, 30ms", drop, delay)
	}
	for _, q := range []string{"drop=2&delay=0s", "drop=0.1&delay=5s", "drop=x&delay=0s"} {
		if code := post(t, srv.URL+"/admin/network?"+q); code != http.StatusBadRequest {
			t.Fatalf("network %s: code %d, want 400", q, code)
		}
	}
}

func TestEventStream(t *testing.T) {
	_, srv, _, _ := newTestServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+"/admin/events", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}

	// Read frames until one shows a delivered heartbeat from the leader:
	// that proves it streams repeatedly and carries the RPCs between frames.
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	frames, sawHeartbeat := 0, false
	for !sawHeartbeat && sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var f Frame
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &f); err != nil {
			t.Fatalf("frame is not JSON: %v", err)
		}
		if len(f.Nodes) != 3 {
			t.Fatalf("frame has %d nodes, want 3", len(f.Nodes))
		}
		frames++
		leader := leaderIn(f)
		for _, m := range f.Messages {
			if m.From == leader && m.Kind == "heartbeat" && m.Delivered {
				sawHeartbeat = true
			}
		}
	}
	if !sawHeartbeat {
		t.Fatalf("read %d frames without a delivered heartbeat from the leader (err: %v)", frames, sc.Err())
	}
}

func TestPageIsServed(t *testing.T) {
	rec := httptest.NewRecorder()
	Page().ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `new EventSource("/admin/events")`) {
		t.Fatalf("page: code %d, %d bytes; want 200 with the visualizer script", rec.Code, rec.Body.Len())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("Content-Type = %q, want text/html", ct)
	}
}
