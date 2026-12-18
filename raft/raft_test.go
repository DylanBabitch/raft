package raft

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	pb "github.com/DylanBabitch/raft/proto/gen"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", msg)
}

// not started, no peers
func newTestNode(t *testing.T, id uint64, st Storage[string]) *Node[string] {
	t.Helper()
	n, err := NewNode[string](id, freeAddr(t), nil, st, make(chan ApplyMsg[string], 100))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	return n
}

// terms[0] is the placeholder
func setLog(n *Node[string], terms ...uint64) {
	n.log = nil
	for i, term := range terms {
		n.log = append(n.log, LogEntry[string]{Command: fmt.Sprintf("c%d", i), Term: term})
	}
}

func voteReq(term, candidate, lastIndex, lastTerm uint64) *pb.RequestVoteRequest {
	return &pb.RequestVoteRequest{Term: term, CandidateId: candidate, LastLogIndex: lastIndex, LastLogTerm: lastTerm}
}

type testCluster struct {
	t       *testing.T
	addrs   map[uint64]string
	stores  map[uint64]*MemoryStorage[string]
	nodes   map[uint64]*Node[string] // nil when stopped
	readers map[uint64]chan struct{}

	mu      sync.Mutex
	applied map[uint64][]ApplyMsg[string]
}

func newTestCluster(t *testing.T, size int) *testCluster {
	c := &testCluster{
		t:       t,
		addrs:   map[uint64]string{},
		stores:  map[uint64]*MemoryStorage[string]{},
		nodes:   map[uint64]*Node[string]{},
		readers: map[uint64]chan struct{}{},
		applied: map[uint64][]ApplyMsg[string]{},
	}
	used := map[string]bool{}
	for id := uint64(1); id <= uint64(size); id++ {
		addr := freeAddr(t)
		for used[addr] { // the OS can hand out the same free port twice
			addr = freeAddr(t)
		}
		used[addr] = true
		c.addrs[id] = addr
		c.stores[id] = NewMemoryStorage[string]()
	}
	for id := range c.addrs {
		c.start(id)
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.stop(id)
		}
	})
	return c
}

// starts from the node's saved state
func (c *testCluster) start(id uint64) {
	ch := make(chan ApplyMsg[string], 10000)
	n, err := NewNode[string](id, c.addrs[id], c.addrs, c.stores[id], ch)
	if err != nil {
		c.t.Fatal(err)
	}
	if err := n.Start(); err != nil {
		c.t.Fatal(err)
	}
	stop := make(chan struct{})
	c.mu.Lock()
	c.applied[id] = nil // re-applies from index 1 after a restart
	c.mu.Unlock()
	c.nodes[id] = n
	c.readers[id] = stop
	go func() {
		for {
			select {
			case m := <-ch:
				c.mu.Lock()
				c.applied[id] = append(c.applied[id], m)
				c.mu.Unlock()
			case <-stop:
				return
			}
		}
	}()
}

func (c *testCluster) stop(id uint64) {
	if n := c.nodes[id]; n != nil {
		n.Stop()
		close(c.readers[id])
		c.nodes[id] = nil
	}
}

func (c *testCluster) waitLeader() uint64 {
	var leader uint64
	waitFor(c.t, 3*time.Second, func() bool {
		var best uint64
		found := false
		for id, n := range c.nodes {
			if n == nil {
				continue
			}
			if term, isLeader := n.State(); isLeader && (!found || term > best) {
				leader, best, found = id, term, true
			}
		}
		return found
	}, "a leader")
	return leader
}

// waits until every node follows the same leader
func (c *testCluster) waitStableLeader() uint64 {
	leader := c.waitLeader()
	waitFor(c.t, 3*time.Second, func() bool {
		for _, n := range c.nodes {
			if n == nil {
				continue
			}
			if id, ok := n.Leader(); !ok || id != leader {
				return false
			}
		}
		return true
	}, "all nodes to follow the leader")
	return leader
}

func (c *testCluster) waitAllApplied(count int) {
	waitFor(c.t, 5*time.Second, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		for id, n := range c.nodes {
			if n != nil && len(c.applied[id]) < count {
				return false
			}
		}
		return true
	}, fmt.Sprintf("every node to apply %d entries", count))
}

// each node's applied list has to be a prefix of the longest one
func (c *testCluster) checkSameApplied() {
	c.mu.Lock()
	defer c.mu.Unlock()
	var longest []ApplyMsg[string]
	for _, a := range c.applied {
		if len(a) > len(longest) {
			longest = a
		}
	}
	for id, a := range c.applied {
		for i, m := range a {
			if m.Index != uint64(i+1) || m != longest[i] {
				c.t.Fatalf("node %d applied %+v at position %d, expected %+v", id, m, i, longest[i])
			}
		}
	}
}

func TestRequestVoteOneVotePerTerm(t *testing.T) {
	st := NewMemoryStorage[string]()
	n := newTestNode(t, 1, st)

	steps := []struct {
		candidate uint64
		want      bool
	}{
		{2, true},
		{3, false}, // already voted for 2
		{2, true},  // same candidate again
	}
	for _, s := range steps {
		resp, err := n.RequestVote(context.Background(), voteReq(1, s.candidate, 0, 0))
		if err != nil {
			t.Fatal(err)
		}
		if resp.VoteGranted != s.want {
			t.Fatalf("candidate %d: granted=%v, want %v", s.candidate, resp.VoteGranted, s.want)
		}
	}
	saved, _ := st.Load()
	if saved.CurrentTerm != 1 || !saved.HasVote || saved.VotedFor != 2 {
		t.Fatalf("saved %+v, want term 1 vote for 2", saved)
	}
}

func TestRequestVoteUpToDateCheck(t *testing.T) {
	// voter's last entry is index 3, term 2
	cases := []struct {
		name                string
		lastIndex, lastTerm uint64
		want                bool
	}{
		{"higher term, shorter log", 1, 3, true},
		{"same term, same length", 3, 2, true},
		{"same term, shorter log", 2, 2, false},
		{"lower term, longer log", 10, 1, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestNode(t, 1, NewMemoryStorage[string]())
			setLog(n, 0, 1, 2, 2)
			resp, err := n.RequestVote(context.Background(), voteReq(5, 2, tc.lastIndex, tc.lastTerm))
			if err != nil {
				t.Fatal(err)
			}
			if resp.VoteGranted != tc.want {
				t.Fatalf("granted=%v, want %v", resp.VoteGranted, tc.want)
			}
		})
	}
}

func TestRequestVoteSurvivesRestart(t *testing.T) {
	st := NewMemoryStorage[string]()
	n := newTestNode(t, 1, st)
	// node 0 checks the vote isn't lost as a zero value
	if resp, _ := n.RequestVote(context.Background(), voteReq(3, 0, 0, 0)); !resp.VoteGranted {
		t.Fatal("vote not granted")
	}
	n.Stop()

	restarted := newTestNode(t, 1, st)
	if resp, _ := restarted.RequestVote(context.Background(), voteReq(3, 2, 0, 0)); resp.VoteGranted {
		t.Fatal("voted twice in term 3 after restart")
	}
}

func TestPreVote(t *testing.T) {
	st := NewMemoryStorage[string]()
	n := newTestNode(t, 1, st)
	n.currentTerm = 2
	n.mustSave()
	before, _ := st.Load()

	req := voteReq(3, 2, 0, 0)
	req.PreVote = true
	if resp, _ := n.RequestVote(context.Background(), req); !resp.VoteGranted {
		t.Fatal("pre-vote not granted")
	}
	after, _ := st.Load()
	if n.currentTerm != 2 || n.votedFor != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("pre-vote changed state")
	}

	// refuse while there's an active leader
	n.lastHeard = time.Now()
	if resp, _ := n.RequestVote(context.Background(), req); resp.VoteGranted {
		t.Fatal("pre-vote granted with an active leader")
	}
}

func TestAppendEntriesTruncatesConflict(t *testing.T) {
	st := NewMemoryStorage[string]()
	n := newTestNode(t, 1, st)
	setLog(n, 0, 1, 1, 1)

	var cmd bytes.Buffer
	gob.NewEncoder(&cmd).Encode("new")
	req := &pb.AppendEntriesRequest{Term: 2, LeaderId: 9, PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []*pb.LogEntry{{Term: 2, Command: cmd.Bytes()}}}
	resp, err := n.AppendEntries(context.Background(), req)
	if err != nil || !resp.Success {
		t.Fatalf("resp=%v err=%v", resp, err)
	}

	saved, _ := st.Load()
	if len(n.log) != 3 || n.log[2].Command != "new" || len(saved.Log) != 3 {
		t.Fatalf("log %+v, saved %+v", n.log, saved.Log)
	}
}

func TestAdvanceCommit(t *testing.T) {
	// 5 nodes, match is peers 2-5
	cases := []struct {
		name       string
		term       uint64
		logTerms   []uint64
		commit     uint64
		match      map[uint64]uint64
		wantCommit uint64
	}{
		{"majority at 5", 3, []uint64{0, 1, 1, 2, 2, 3, 3, 3}, 3,
			map[uint64]uint64{2: 7, 3: 5, 4: 4, 5: 2}, 5},
		{"majority entry from old term", 3, []uint64{0, 1, 1, 2, 2, 2, 3, 3}, 3,
			map[uint64]uint64{2: 7, 3: 5, 4: 4, 5: 2}, 3},
		{"figure 8, old term only", 4, []uint64{0, 1, 2}, 1,
			map[uint64]uint64{2: 2, 3: 2, 4: 1, 5: 1}, 1},
		{"figure 8, current term commits both", 4, []uint64{0, 1, 2, 4}, 1,
			map[uint64]uint64{2: 3, 3: 3, 4: 1, 5: 1}, 3},
		{"never decreases", 3, []uint64{0, 3, 3, 3}, 3,
			map[uint64]uint64{2: 1, 3: 1, 4: 0, 5: 0}, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestNode(t, 1, NewMemoryStorage[string]())
			setLog(n, tc.logTerms...)
			for id := uint64(2); id <= 5; id++ {
				n.peers[id] = pb.NewRaftServiceClient(nil) // only counted
			}
			n.state = Leader
			n.currentTerm, n.commitIndex, n.matchIndex = tc.term, tc.commit, tc.match
			n.advanceCommit()
			if n.commitIndex != tc.wantCommit {
				t.Fatalf("commitIndex %d, want %d", n.commitIndex, tc.wantCommit)
			}
		})
	}
}

func TestStorageRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.gob")
	mem := NewMemoryStorage[string]()
	impls := map[string]func() Storage[string]{
		"memory": func() Storage[string] { return mem },
		// new instance each time so it reads the file
		"file": func() Storage[string] {
			s, err := NewFileStorage[string](path)
			if err != nil {
				t.Fatal(err)
			}
			return s
		},
	}
	states := []PersistentState[string]{
		{CurrentTerm: 7, HasVote: true, VotedFor: 0, Log: []LogEntry[string]{
			{Term: 0}, {Command: "a", Term: 2}, {Term: 7, NoOp: true}}},
		{CurrentTerm: 8, Log: []LogEntry[string]{{Term: 0}}},
	}
	for name, open := range impls {
		t.Run(name, func(t *testing.T) {
			if got, err := open().Load(); err != nil || !reflect.DeepEqual(got, PersistentState[string]{}) {
				t.Fatalf("never saved: got %+v, %v", got, err)
			}
			for _, want := range states {
				if err := open().Save(want); err != nil {
					t.Fatal(err)
				}
				got, err := open().Load()
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("saved %+v, loaded %+v (%v)", want, got, err)
				}
			}
		})
	}
}

func TestFileStorageCorruptFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.gob")
	os.WriteFile(path, []byte("not gob"), 0o600)
	s, err := NewFileStorage[string](path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Load(); err == nil {
		t.Fatal("loaded a corrupt file")
	}
}

func TestSingleNodeCluster(t *testing.T) {
	c := newTestCluster(t, 1)
	n := c.nodes[c.waitLeader()]
	n.Propose("a")
	n.Propose("b")
	c.waitAllApplied(3)

	c.mu.Lock()
	defer c.mu.Unlock()
	got := c.applied[1]
	if !got[0].NoOp || got[1].Command != "a" || got[2].Command != "b" {
		t.Fatalf("applied %+v, want no-op, a, b", got)
	}
}

func TestOneLeaderPerTerm(t *testing.T) {
	c := newTestCluster(t, 5)
	leaders := map[uint64]map[uint64]bool{} // term -> leader ids
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		for id, n := range c.nodes {
			if term, isLeader := n.State(); isLeader {
				if leaders[term] == nil {
					leaders[term] = map[uint64]bool{}
				}
				leaders[term][id] = true
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	if len(leaders) == 0 {
		t.Fatal("no leader elected")
	}
	for term, ids := range leaders {
		if len(ids) > 1 {
			t.Fatalf("term %d had leaders %v", term, ids)
		}
	}
}

func TestNewLeaderAfterLeaderStops(t *testing.T) {
	c := newTestCluster(t, 3)
	old := c.waitLeader()
	oldTerm, _ := c.nodes[old].State()
	c.stop(old)

	leader := c.waitLeader()
	if term, _ := c.nodes[leader].State(); term <= oldTerm {
		t.Fatalf("new leader in term %d, old term was %d", term, oldTerm)
	}
}

func TestAllNodesApplySameEntries(t *testing.T) {
	c := newTestCluster(t, 3)
	c.waitLeader()

	// everyone proposes, only the leader accepts
	done := make(chan struct{})
	var wg sync.WaitGroup
	for id, n := range c.nodes {
		wg.Go(func() {
			for k := 0; ; k++ {
				select {
				case <-done:
					return
				default:
					n.Propose(fmt.Sprintf("n%d-%d", id, k))
					time.Sleep(time.Millisecond)
				}
			}
		})
	}
	time.Sleep(300 * time.Millisecond)
	close(done)
	wg.Wait()

	commit := int(c.nodes[c.waitLeader()].CommitIndex())
	if commit < 10 {
		t.Fatalf("only %d entries committed", commit)
	}
	c.waitAllApplied(commit)
	c.checkSameApplied()
}

func TestRestartedFollowerCatchesUp(t *testing.T) {
	c := newTestCluster(t, 3)
	leader := c.waitStableLeader()
	c.waitAllApplied(1)
	term, _ := c.nodes[leader].State()
	follower := leader%3 + 1
	c.stop(follower)

	for i := 0; i < 300; i++ {
		c.nodes[leader].Propose(fmt.Sprintf("c%d", i))
	}
	c.start(follower)
	c.waitAllApplied(301) // + no-op
	c.checkSameApplied()

	// pre-vote should stop the restarted node from forcing an election
	if now, isLeader := c.nodes[leader].State(); !isLeader || now != term {
		t.Fatalf("leader moved from term %d to %d (still leader: %v)", term, now, isLeader)
	}
}
