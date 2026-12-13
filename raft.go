type State int

package raft

import (
	"sync"
	"time"

	pb "raft/proto/gen"
)


const (
	Follower State = iota
	Candidate
	Leader
)

type LogEntry[T any] struct {
	Command T
	Term uint64
}

type ApplyMsg[T any] struct {
	Command T
	Index   uint64
}

type Storage[T any] interface {
	Save(currentTerm uint64, votedFor *uint64, log []LogEntry[T]) error
	Load() (uint64, *uint64, []LogEntry[T], error)
}

type Node[T any] struct {
	pb.UnimplementedRaftService

	// Node identification
	id       uint64
	state    State
	leaderID *uint64

	// Persistent state on all servers
	currentTerm uint64
	votedFor    *uint64
	log         []LogEntry[T]

	// Volatile state on all servers
	commitIndex uint64
	lastApplied uint64

	// Volatile state on leaders
	nextIndex  []uint64
	matchIndex []uint64

	// Networking
	peers []pb.RaftClient

	// Concurrency
	mu sync.Mutex

	// Timing
	electionTimer   *time.Timer
	heartbeatTicker *time.Ticker

	// Persistent storage
	storage Storage[T]

	// State machine communication
	applyCh chan ApplyMsg[T]
}