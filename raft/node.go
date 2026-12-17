package raft

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	pb "github.com/DylanBabitch/raft/proto/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

type LogEntry[T any] struct {
	Command T
	Term    uint64
	NoOp    bool // empty entry a new leader appends
}

type ApplyMsg[T any] struct {
	Command T
	Index   uint64
	Term    uint64 // compare with the term from Propose
	NoOp    bool   // don't apply these
}

type Node[T any] struct {
	pb.UnimplementedRaftServiceServer
	id           uint64
	address      string
	mu           sync.Mutex
	state        State
	leaderId     *uint64
	currentTerm  uint64
	votedFor     *uint64
	log          []LogEntry[T]
	commitIndex  uint64
	lastApplied  uint64
	nextIndex    map[uint64]uint64
	matchIndex   map[uint64]uint64
	server       *grpc.Server
	peers        map[uint64]pb.RaftServiceClient
	connections  map[uint64]*grpc.ClientConn
	storage      Storage[T]
	applyCh      chan ApplyMsg[T]
	applyNotify  chan struct{}
	resetTimerCh chan struct{}
	replicateCh  chan struct{}
	lastHeard    time.Time // last heartbeat or vote granted
	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup
}

func NewNode[T any](
	id uint64,
	address string,
	peerAddresses map[uint64]string,
	storage Storage[T],
	applyCh chan ApplyMsg[T],
) (*Node[T], error) {
	if applyCh == nil {
		return nil, fmt.Errorf("raft: node %d: applyCh must not be nil", id)
	} else if storage == nil {
		return nil, fmt.Errorf("raft: node %d: storage must not be nil", id)
	}
	current_term, voted_for, log, err := restore(storage)
	if err != nil {
		return nil, fmt.Errorf("raft: node %d: load persistent state: %w", id, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node[T]{
		id:           id,
		address:      address,
		state:        Follower,
		leaderId:     nil,
		currentTerm:  current_term,
		votedFor:     voted_for,
		log:          log,
		commitIndex:  0,
		lastApplied:  0,
		nextIndex:    make(map[uint64]uint64),
		matchIndex:   make(map[uint64]uint64),
		peers:        make(map[uint64]pb.RaftServiceClient),
		connections:  make(map[uint64]*grpc.ClientConn),
		storage:      storage,
		applyCh:      applyCh,
		applyNotify:  make(chan struct{}, 1),
		resetTimerCh: make(chan struct{}, 1),
		replicateCh:  make(chan struct{}, 1),
		ctx:          ctx,
		cancel:       cancel,
	}
	n.initializeServer()
	if err := n.initializePeers(peerAddresses); err != nil {
		n.closeConnections()
		cancel()
		return nil, fmt.Errorf("raft: node %d: connect to peers: %w", id, err)
	}
	return n, nil
}

func (n *Node[T]) initializeServer() {
	n.server = grpc.NewServer()
	pb.RegisterRaftServiceServer(n.server, n)
}

// default backoff starts at 1s, longer than an election timeout
var peerConnectParams = grpc.ConnectParams{
	Backoff: backoff.Config{
		BaseDelay:  50 * time.Millisecond,
		Multiplier: 1.6,
		Jitter:     0.2,
		MaxDelay:   time.Second,
	},
	MinConnectTimeout: time.Second,
}

func (n *Node[T]) initializePeers(peerAddresses map[uint64]string) error {
	for peer, address := range peerAddresses {
		if peer == n.id {
			continue
		}
		conn, err := grpc.NewClient(address,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithConnectParams(peerConnectParams),
		)
		if err != nil {
			return fmt.Errorf("peer %d at %s: %w", peer, address, err)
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

func (n *Node[T]) Start() error {
	listener, err := net.Listen("tcp", n.address)
	if err != nil {
		//listener init failed
		n.cancel()
		n.closeConnections()
		return fmt.Errorf("raft: node %d: listen on %s: %w", n.id, n.address, err)
	}

	n.wg.Go(func() {
		if err := n.server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			log.Printf("raft: node %d: gRPC server failed: %v", n.id, err)
			n.cancel()
		}
	})
	n.wg.Go(n.runTimer)
	n.wg.Go(n.runApplier)
	return nil
}

func (n *Node[T]) Stop() {
	n.cancel()
	n.stopServer()
	n.wg.Wait()
	n.closeConnections()
}

func (n *Node[T]) stopServer() {
	n.server.GracefulStop()
}

// Returns current term and whether this node thinks it's leader
func (n *Node[T]) State() (term uint64, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.state == Leader
}

// ok is false if no leader is known
func (n *Node[T]) Leader() (id uint64, ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.leaderId == nil {
		return 0, false
	}
	return *n.leaderId, true
}

func (n *Node[T]) CommitIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.commitIndex
}

func (n *Node[T]) buildIndices() {
	for peer := range n.connections {
		n.nextIndex[peer] = uint64(len(n.log))
		n.matchIndex[peer] = 0
	}
}
