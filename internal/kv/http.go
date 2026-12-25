package kv

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/keshavgoel787/raft-kv/internal/raft"
)

// requestTimeout bounds how long one HTTP request waits for its entry to
// commit. Long enough to ride out one election, short enough that a client
// talking to a cut-off node gets an answer.
const requestTimeout = 2 * time.Second

// maxValueBytes caps PUT bodies.
const maxValueBytes = 1 << 20

// Handler serves the key-value API for one node:
//
//	GET    /keys/{key}  200 with the value, or 404
//	PUT    /keys/{key}  body is the value; 204
//	DELETE /keys/{key}  204
//	GET    /status      this node's Raft state as JSON
//
// A follower answers 307 with the leader's address, so clients can start at
// any node. addrOf maps a node id to its base URL, e.g. "http://localhost:8001".
func Handler(store *Store, node *raft.Node, addrOf func(id int) string) http.Handler {
	h := &handler{store: store, node: node, addrOf: addrOf}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /keys/{key}", h.get)
	mux.HandleFunc("PUT /keys/{key}", h.put)
	mux.HandleFunc("DELETE /keys/{key}", h.delete)
	mux.HandleFunc("GET /status", h.status)
	return mux
}

type handler struct {
	store  *Store
	node   *raft.Node
	addrOf func(id int) string
}

func (h *handler) get(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	value, found, err := h.store.Get(ctx, r.PathValue("key"))
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	if !found {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	io.WriteString(w, value)
}

func (h *handler) put(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueBytes))
	if err != nil {
		http.Error(w, "value too large or unreadable", http.StatusRequestEntityTooLarge)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	if err := h.store.Put(ctx, r.PathValue("key"), string(body)); err != nil {
		h.writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) delete(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	if err := h.store.Delete(ctx, r.PathValue("key")); err != nil {
		h.writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) status(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(h.node.Status())
}

// writeError maps store errors to HTTP responses.
func (h *handler) writeError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, ErrNotLeader):
		leader := h.node.Status().LeaderID
		if leader < 0 || leader == h.node.ID() {
			// Mid-election: nobody to redirect to yet.
			w.Header().Set("Retry-After", "1")
			http.Error(w, "no leader elected yet; retry", http.StatusServiceUnavailable)
			return
		}
		// 307 (unlike 302) tells the client to resend the same method and body.
		w.Header().Set("X-Raft-Leader", strconv.Itoa(leader))
		http.Redirect(w, r, h.addrOf(leader)+r.URL.RequestURI(), http.StatusTemporaryRedirect)
	case errors.Is(err, ErrLeadershipLost):
		w.Header().Set("Retry-After", "1")
		http.Error(w, "leadership changed before the request committed; it did not take effect, retry", http.StatusServiceUnavailable)
	case errors.Is(err, context.DeadlineExceeded):
		// Not "failed": the entry may still commit. Say so.
		http.Error(w, "timed out waiting for commit; the request may or may not have taken effect", http.StatusGatewayTimeout)
	default:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}
