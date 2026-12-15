package raft
import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"sync"
	"time"
	pb "github.com/DylanBabitch/raft/proto/gen"
	"google.golang.org/grpc"
)
type State int
const (
	Follower State = iota
	Candidate
	Leader
)
type LogEntry[T any] struct {
	Command T
	term uint64
}
type ApplyMsg[T any] struct {
	Command T
	Index uint64
}
type Node[T any] struct {
	pb.UnimplementedRaftServiceServer
	id uint64
	address string
	mu sync.Mutex
	state State
	leaderId *uint64
	currentTerm uint64
	votedFor *uint64
	log []LogEntry[T]
	commitIndex uint64
	lastApplied uint64
	nextIndex map[uint64]uint64
	matchIndex map[uint64]uint64
	server *grpc.Server
	peers map[uint64]pb.RaftServiceClient
	connections map[uint64]*grpc.ClientConn
	electionTimer *time.Timer
	heartbeatTimer *time.Timer
	storage Storage[T]
	applyCh chan ApplyMsg[T]
	resetTimerCh chan struct{}
}
func NewNode[T any](
	id uint64,
	address string,
	peerAddresses map[uint64]string,
	storage Storage[T],
	applyCh chan ApplyMsg[T],
) (*Node[T], error) {
	n := &Node[T]{
		id: id,
		address: address,
		state: Follower,
		leaderId: nil,
		currentTerm: 0,
		votedFor: nil,
		log: []LogEntry[T]{{term: 0}},
		commitIndex: 0,
		lastApplied: 0,
		nextIndex: make(map[uint64]uint64),
		matchIndex: make(map[uint64]uint64),
		peers: make(map[uint64]pb.RaftServiceClient),
		connections: make(map[uint64]*grpc.ClientConn),
		storage: storage,
		applyCh: applyCh,
		resetTimerCh: make(chan struct{}, 1),
	}
	n.initalizeServer()
	if err := n.initializePeers(peerAddresses); err != nil {
		n.closeConnections()
		return nil, fmt.Errorf("failed to initialize peers: %w", err)
	}
	return n, nil
}
func (n *Node[T]) initalizeServer() {
	n.server = grpc.NewServer()
	pb.RegisterRaftServiceServer(n.server, n)
}
func (n *Node[T]) initializePeers(peerAddresses map[uint64]string) error {
	for peer, address := range peerAddresses {
		conn, err := grpc.NewClient(address)
		if err != nil {
			return err
		}
		n.connections[peer] = conn
		n.peers[peer] = pb.NewRaftServiceClient(conn)
	}
	return nil
}
func (n *Node[T]) closeConnections() {
	for _, conn := range n.connections {
		conn.Close()
	}
}
func (n *Node[T]) Start() {
	go n.startServer()
	go n.runTimer()
}
func (n *Node[T]) startServer() {
	listener, err := net.Listen("tcp", n.address)
	if err != nil {
		//listener init failed
	}
	if n.server.Serve(listener) != nil {
		//serve failed
	}
}
func (n *Node[T]) Stop() {
	n.stopServer()
}
func (n *Node[T]) stopServer() {
	n.server.GracefulStop()
}
func (n *Node[T]) runTimer() {
	const (
		minElectionTimeout = 150 * time.Millisecond
		maxElectionTimeout = 300 * time.Millisecond
		heartbeatInterval = 50 * time.Millisecond
	)
	randomElectionTimeout := func() time.Duration {
		return minElectionTimeout +
			time.Duration(rand.Int63n(int64(maxElectionTimeout-minElectionTimeout)))
	}
	timer := time.NewTimer(randomElectionTimeout())
	defer timer.Stop()
	for {
		<-timer.C
		n.mu.Lock()
		state := n.state
		n.mu.Unlock()
		switch state {
		case Follower, Candidate:
			n.startElection()
		case Leader:
			n.sendHeartbeats()
		}
		n.mu.Lock()
		delay := heartbeatInterval
		if n.state != Leader {
			delay = randomElectionTimeout()
		}
		n.mu.Unlock()
		timer.Reset(delay)
	}
}
func (n *Node[T]) startElection() {
	//perform election logic
	n.mu.Lock()
	n.state = Candidate
	n.currentTerm += 1
	votes := 1
	n.votedFor = &n.id
	lastLogIndex := len(n.log()) - 1
	n.mu.Unlock()
	n.resetElectionTimer()
	for _, client := range n.peers {
		go func(c pb.RaftServiceClient) {
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			n.mu.Lock()
			if n.state != Candidate {
				n.mu.Unlock()
				return
			}
			last_log_index := len(n.log()) - 1
			last_log_term := n.log[last_log_index].term
			req := &pb.RequestVoteRequest{
				Term: n.currentTerm,
				CandidateId: n.id,
				LastLogIndex: last_log_index,
				LastLogTerm: last_log_term,
			}
			resp, err := c.RequestVote(ctx, req)
			if err != nil || resp == nil {
				return
			}
			if resp.Term != n.currentTerm {
				//ignores stale requests and resets if a newer term is found
				n.currentTerm = max(n.currentTerm, resp.Term)
				n.state = Follower
				return
			}
			if n.state != Candidate {
				return
			}
			if resp.VoteGranted {
				votes += 1
				if votes >= len(n.peers) / 2 {
					n.state = Leader
					n.sendHeartbeats()
				}
			}
			n.mu.Unlock()
		}(client)
	}
}
func (n *Node[T]) resetElectionTimer() {
	select{
	case n.resetTimerCh <- struct{}{}:
	default:
	}
}
func (n *Node[T]) sendHeartbeats() {
	for peer, client := range n.peers {
		go func(id uint64, c pb.RaftServiceClient) {
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			n.mu.Lock()
			if n.state != Leader {
				n.mu.Unlock()
				return
			}
			requestTerm := n.currentTerm
			nextIndex, ok := n.nextIndex[id]
			if !ok {
				nextIndex = uint64(len(n.log))
			}
			if nextIndex < 1 {
				nextIndex = 1
			}
			if logLength := uint64(len(n.log)); logLength == 0 || nextIndex > logLength {
				if logLength == 0 {
					nextIndex = 1
				} else {
					nextIndex = logLength
				}
			}
			n.nextIndex[id] = nextIndex
			sentNextIndex := nextIndex
			prevLogIndex := nextIndex - 1
			prevLogTerm := uint64(0)
			if prevLogIndex < uint64(len(n.log)) {
				prevLogTerm = n.log[prevLogIndex].term
			}
			req := &pb.AppendEntriesRequest{
				Term: requestTerm,
				LeaderId: n.id,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm: prevLogTerm,
				Entries: nil,
				LeaderCommit: n.commitIndex,
			}
			n.mu.Unlock()
			resp, err := c.AppendEntries(ctx, req)
			if err != nil || resp == nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.state != Leader || n.currentTerm != requestTerm {
				//stale request
				return
			}
			if resp.Term > n.currentTerm {
				n.currentTerm = resp.Term
				n.votedFor = nil
				n.state = Follower
				n.leaderId = nil
				n.nextIndex = make(map[uint64]uint64)
				n.matchIndex = make(map[uint64]uint64)
				return
			}
			if resp.Term != n.currentTerm {
				return
			}
			if !resp.Success {
				nextIndex, ok := n.nextIndex[id]
				if ok && nextIndex == sentNextIndex {
					n.nextIndex[id] = max(uint64(1), sentNextIndex-1)
				}
			} else {
				if n.matchIndex[id] < prevLogIndex {
					n.matchIndex[id] = prevLogIndex
				}
				n.nextIndex[id] = n.matchIndex[id] + 1
			}
		}(peer, client)
	}
}
func (n *Node[T]) AppendEntries(ctx context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	//deal with heartbeats and append entries
	if req.Term < n.currentTerm {
		return &pb.AppendEntriesResponse{
			Term: n.currentTerm,
			Success: false,
		}, nil
	}
	if req.Term > n.currentTerm {
		n.currentTerm = req.Term
		n.votedFor = nil
	}
	n.state = Follower
	n.reset
	entry, ok := get(n.log, int(req.PrevLogIndex))
	if ok == false || entry.term != req.PrevLogTerm {
		return &pb.AppendEntriesResponse{
			Term: n.currentTerm,
			Success: false,
		}
	}
	//Heartbeat
	if req.Entries == nil {
		n.currentTerm = req.Term
		return &pb.AppendEntriesResponse{
			Term: req.Term,
			Success: true,
		}
	} else { // Append entries
		entry, ok = get(n.log, int(req.PrevLogIndex + 1))
		if
	}
}