// Example CLI usage:
// ./raftd --id=1 --addr=:5001 --http=:8081 --data-dir=/tmp/raft1 --peers=1=localhost:5001,2=localhost:5002,3=localhost:5003 --http-peers=1=localhost:8081,2=localhost:8082,3=localhost:8083
//
// PUT/DELETE /kv/{key} wait for the write to commit, GET /kv/{key} reads the local copy (can be stale), GET /status
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/DylanBabitch/raft/raft"
)

type Cmd struct {
	Op    string // put or delete
	Key   string
	Value string
}

const (
	writeTimeout = 5 * time.Second
	maxValueSize = 1 << 20
)

func main() {
	id := flag.Uint64("id", 0, "this node's id (must appear in --peers)")
	addr := flag.String("addr", ":5000", "address for Raft traffic from other nodes")
	httpAddr := flag.String("http", ":8080", "address for the client HTTP API")
	peersFlag := flag.String("peers", "", "every node's Raft address: 1=host:port,2=host:port,...")
	httpPeersFlag := flag.String("http-peers", "", "optional: every node's client HTTP address, used to redirect writes to the leader")
	dataDir := flag.String("data-dir", "data", "directory for this node's persistent state")
	flag.Parse()

	peers, err := parsePeers(*peersFlag)
	if err != nil {
		log.Fatalf("--peers: %v", err)
	}
	if _, ok := peers[*id]; !ok {
		log.Fatalf("--id=%d does not appear in --peers", *id)
	}
	httpPeers := map[uint64]string{}
	if *httpPeersFlag != "" {
		if httpPeers, err = parsePeers(*httpPeersFlag); err != nil {
			log.Fatalf("--http-peers: %v", err)
		}
	}

	if err := os.MkdirAll(*dataDir, 0o700); err != nil {
		log.Fatalf("create data directory: %v", err)
	}
	storage, err := raft.NewFileStorage[Cmd](filepath.Join(*dataDir, "state.gob"))
	if err != nil {
		log.Fatal(err)
	}

	applyCh := make(chan raft.ApplyMsg[Cmd], 1024)
	node, err := raft.NewNode(*id, *addr, peers, storage, applyCh)
	if err != nil {
		log.Fatal(err)
	}
	kv := &kvServer{
		id:        *id,
		node:      node,
		httpPeers: httpPeers,
		data:      map[string]string{},
		waiters:   map[uint64]waiter{},
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	applyDone := make(chan struct{})
	go func() {
		defer close(applyDone)
		kv.applyLoop(ctx, applyCh)
	}()

	if err := node.Start(); err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("PUT /kv/{key}", kv.handlePut)
	mux.HandleFunc("DELETE /kv/{key}", kv.handleDelete)
	mux.HandleFunc("GET /kv/{key}", kv.handleGet)
	mux.HandleFunc("GET /status", kv.handleStatus)
	httpServer := &http.Server{Addr: *httpAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	httpErr := make(chan error, 1)
	go func() { httpErr <- httpServer.ListenAndServe() }()
	log.Printf("raftd: node %d: raft on %s, http on %s, data in %s", *id, *addr, *httpAddr, *dataDir)

	select {
	case <-ctx.Done():
		log.Printf("raftd: node %d: shutting down", *id)
	case err := <-httpErr:
		log.Printf("raftd: node %d: http server failed: %v", *id, err)
	}
	stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Printf("raftd: node %d: http shutdown: %v", *id, err)
	}
	node.Stop()
	<-applyDone
}

// parses 1=host:port,2=host:port
func parsePeers(s string) (map[uint64]string, error) {
	out := map[uint64]string{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		idStr, address, ok := strings.Cut(part, "=")
		if !ok || address == "" {
			return nil, fmt.Errorf("%q: want id=host:port", part)
		}
		id, err := strconv.ParseUint(idStr, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%q: id must be a number: %w", part, err)
		}
		if _, dup := out[id]; dup {
			return nil, fmt.Errorf("id %d listed twice", id)
		}
		out[id] = address
	}
	if len(out) == 0 {
		return nil, errors.New("no peers given")
	}
	return out, nil
}

// request waiting for its entry to be applied
type waiter struct {
	term uint64
	done chan<- bool // true if the entry at the index was ours
}

type kvServer struct {
	id        uint64
	node      *raft.Node[Cmd]
	httpPeers map[uint64]string

	// held across Propose and adding the waiter, so the entry can't apply first
	mu      sync.Mutex
	data    map[string]string
	waiters map[uint64]waiter
}

func (s *kvServer) applyLoop(ctx context.Context, applyCh <-chan raft.ApplyMsg[Cmd]) {
	for {
		select {
		case msg := <-applyCh:
			s.apply(msg)
		case <-ctx.Done():
			return
		}
	}
}

func (s *kvServer) apply(msg raft.ApplyMsg[Cmd]) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !msg.NoOp {
		switch msg.Command.Op {
		case "put":
			s.data[msg.Command.Key] = msg.Command.Value
		case "delete":
			delete(s.data, msg.Command.Key)
		}
	}
	if w, ok := s.waiters[msg.Index]; ok {
		// different term means a new leader overwrote it
		w.done <- msg.Term == w.term
		delete(s.waiters, msg.Index)
	}
}

// waits until cmd is applied, writes the response
func (s *kvServer) propose(w http.ResponseWriter, r *http.Request, cmd Cmd) {
	done := make(chan bool, 1)
	s.mu.Lock()
	index, term, isLeader := s.node.Propose(cmd)
	if !isLeader {
		s.mu.Unlock()
		s.redirectToLeader(w, r)
		return
	}
	if old, ok := s.waiters[index]; ok {
		// index was reused by a newer leader
		old.done <- false
	}
	s.waiters[index] = waiter{term: term, done: done}
	s.mu.Unlock()

	timer := time.NewTimer(writeTimeout)
	defer timer.Stop()
	select {
	case ok := <-done:
		if !ok {
			http.Error(w, "leadership changed before the write committed; retry", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case <-timer.C:
		s.dropWaiter(index, done)
		// might still commit later
		http.Error(w, "timed out waiting for the write to commit; it may or may not have been applied", http.StatusGatewayTimeout)
	case <-r.Context().Done():
		s.dropWaiter(index, done)
	}
}

func (s *kvServer) dropWaiter(index uint64, done chan<- bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if w, ok := s.waiters[index]; ok && w.done == done {
		delete(s.waiters, index)
	}
}

func (s *kvServer) redirectToLeader(w http.ResponseWriter, r *http.Request) {
	leader, ok := s.node.Leader()
	if !ok {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "no leader is known right now; retry", http.StatusServiceUnavailable)
		return
	}
	address, ok := s.httpPeers[leader]
	if !ok {
		http.Error(w, fmt.Sprintf("not the leader; node %d is", leader), http.StatusMisdirectedRequest)
		return
	}
	// 307 keeps the method and body
	http.Redirect(w, r, "http://"+address+r.URL.RequestURI(), http.StatusTemporaryRedirect)
}

func (s *kvServer) handlePut(w http.ResponseWriter, r *http.Request) {
	value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueSize))
	if err != nil {
		http.Error(w, "read body: "+err.Error(), http.StatusBadRequest)
		return
	}
	s.propose(w, r, Cmd{Op: "put", Key: r.PathValue("key"), Value: string(value)})
}

func (s *kvServer) handleDelete(w http.ResponseWriter, r *http.Request) {
	s.propose(w, r, Cmd{Op: "delete", Key: r.PathValue("key")})
}

func (s *kvServer) handleGet(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	value, ok := s.data[r.PathValue("key")]
	s.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	io.WriteString(w, value)
}

func (s *kvServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	term, isLeader := s.node.State()
	leader, hasLeader := s.node.Leader()
	status := map[string]any{
		"id":          s.id,
		"term":        term,
		"isLeader":    isLeader,
		"commitIndex": s.node.CommitIndex(),
	}
	if hasLeader {
		status["leader"] = leader
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(status)
}
