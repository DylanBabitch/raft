package raft

import (
	"fmt"
	"net"
	"sync"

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
	term    uint64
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
}

func NewNode[T any](
	id uint64,
	address string,
	peerAddresses map[uint64]string,
	storage Storage[T],
	applyCh chan ApplyMsg[T],
) (*Node[T], error) {
	n := &Node[T]{
		id:           id,
		address:      address,
		state:        Follower,
		leaderId:     nil,
		currentTerm:  0,
		votedFor:     nil,
		log:          []LogEntry[T]{{term: 0}},
		commitIndex:  0,
		lastApplied:  0,
		nextIndex:    make(map[uint64]uint64),
		matchIndex:   make(map[uint64]uint64),
		peers:        make(map[uint64]pb.RaftServiceClient),
		connections:  make(map[uint64]*grpc.ClientConn),
		storage:      storage,
		applyCh:      applyCh,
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
	go n.runApplier()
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

func (n *Node[T]) buildIndices() {
	for peer, _ := range n.connections {
		n.nextIndex[peer] = uint64(len(n.log) + 1)
		n.matchIndex[peer] = 0
	}
}
