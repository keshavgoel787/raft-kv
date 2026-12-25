package kv

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/keshavgoel787/raft-kv/internal/raft"
)

// startHTTP puts an httptest server in front of every node in c and returns
// their base URLs, indexed by node id.
func startHTTP(t *testing.T, c *testCluster) []string {
	t.Helper()
	urls := make([]string, len(c.nodes))
	addrOf := func(id int) string { return urls[id] }
	for i := range c.nodes {
		srv := httptest.NewServer(Handler(c.stores[i], c.nodes[i], addrOf))
		t.Cleanup(srv.Close)
		urls[i] = srv.URL
	}
	return urls
}

func do(t *testing.T, client *http.Client, method, url, body string) (int, string, http.Header) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), resp.Header
}

// waitForLeaderKnown waits until node id knows who the leader is, so that a
// follower test doesn't race the first heartbeat.
func waitForLeaderKnown(t *testing.T, node *raft.Node) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for node.Status().LeaderID < 0 {
		if time.Now().After(deadline) {
			t.Fatalf("node %d never learned the leader", node.ID())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestHTTPCrud(t *testing.T) {
	c := newTestCluster(t, 3)
	urls := startHTTP(t, c)
	base := urls[c.leader()] + "/keys/color"
	client := http.DefaultClient

	if code, _, _ := do(t, client, "GET", base, ""); code != http.StatusNotFound {
		t.Fatalf("GET missing key: %d, want 404", code)
	}
	if code, body, _ := do(t, client, "PUT", base, "blue"); code != http.StatusNoContent {
		t.Fatalf("PUT: %d %q, want 204", code, body)
	}
	if code, body, _ := do(t, client, "GET", base, ""); code != http.StatusOK || body != "blue" {
		t.Fatalf("GET: %d %q, want 200 \"blue\"", code, body)
	}
	if code, _, _ := do(t, client, "DELETE", base, ""); code != http.StatusNoContent {
		t.Fatalf("DELETE: %d, want 204", code)
	}
	if code, _, _ := do(t, client, "GET", base, ""); code != http.StatusNotFound {
		t.Fatalf("GET after DELETE: %d, want 404", code)
	}
}

// A follower redirects to the leader with 307 and says which node leads.
func TestHTTPFollowerRedirects(t *testing.T) {
	c := newTestCluster(t, 3)
	urls := startHTTP(t, c)
	leader := c.leader()
	follower := (leader + 1) % 3
	waitForLeaderKnown(t, c.nodes[follower])

	noFollow := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	code, _, hdr := do(t, noFollow, "PUT", urls[follower]+"/keys/a", "1")
	if code != http.StatusTemporaryRedirect {
		t.Fatalf("PUT on follower: %d, want 307", code)
	}
	if want := urls[leader] + "/keys/a"; hdr.Get("Location") != want {
		t.Fatalf("Location = %q, want %q", hdr.Get("Location"), want)
	}
}

// A normal client that follows redirects can use any node for everything.
func TestHTTPAnyNodeWorks(t *testing.T) {
	c := newTestCluster(t, 3)
	urls := startHTTP(t, c)
	follower := (c.leader() + 1) % 3
	waitForLeaderKnown(t, c.nodes[follower])

	if code, body, _ := do(t, http.DefaultClient, "PUT", urls[follower]+"/keys/a", "1"); code != http.StatusNoContent {
		t.Fatalf("PUT via follower: %d %q, want 204", code, body)
	}
	if code, body, _ := do(t, http.DefaultClient, "GET", urls[follower]+"/keys/a", ""); code != http.StatusOK || body != "1" {
		t.Fatalf("GET via follower: %d %q, want 200 \"1\"", code, body)
	}
}

func TestHTTPStatus(t *testing.T) {
	c := newTestCluster(t, 3)
	urls := startHTTP(t, c)
	leader := c.leader()

	_, body, _ := do(t, http.DefaultClient, "GET", urls[leader]+"/status", "")
	var st raft.Status
	if err := json.Unmarshal([]byte(body), &st); err != nil {
		t.Fatalf("status is not JSON: %v (%q)", err, body)
	}
	if st.ID != leader || st.Role != "leader" || st.LeaderID != leader || st.Term < 1 {
		t.Fatalf("status = %+v, want id=%d role=leader leader=%d term>=1", st, leader, leader)
	}
}
