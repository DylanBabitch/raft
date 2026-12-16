package raft

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"

	pb "github.com/DylanBabitch/raft/proto/gen"
	"google.golang.org/grpc"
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
}

type ApplyMsg[T any] struct {
	Command T
	Index   uint64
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
		return nil, fmt.Errorf("ApplyCh must not be nil")
	} else if storage == nil {
		return nil, fmt.Errorf("Storage must not be nil")
	}
	current_term, voted_for, log, err := restore(storage)
	if err != nil {
		return nil, fmt.Errorf("Failed loading state: %w", err)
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
		ctx:          ctx,
		cancel:       cancel,
	}
	n.initializeServer()
	if err := n.initializePeers(peerAddresses); err != nil {
		n.closeConnections()
		cancel()
		return nil, fmt.Errorf("failed to initialize peers: %w", err)
	}
	return n, nil
}

func (n *Node[T]) initializeServer() {
	n.server = grpc.NewServer()
	pb.RegisterRaftServiceServer(n.server, n)
}

func (n *Node[T]) initializePeers(peerAddresses map[uint64]string) error {
	for peer, address := range peerAddresses {
		if peer == n.id {
			continue
		}
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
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

func (n *Node[T]) Start() error {
	listener, err := net.Listen("tcp", n.address)
	if err != nil {
		//listener init failed
		n.cancel()
		n.closeConnections()
		return fmt.Errorf("Error during listener creation: %w Shutting down", err)
	}
	// Serve blocks until the server stops, so it runs in its own goroutine.
	// Its error can't be returned from Start (Start has already returned by
	// then), so it is logged instead. On failure, cancel the context so the
	// timer and applier exit; the caller still calls Stop to wait for them.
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

func (n *Node[T]) buildIndices() {
	for peer, _ := range n.connections {
		n.nextIndex[peer] = uint64(len(n.log))
		n.matchIndex[peer] = 0
	}
}
