// Storage[T] Interface & Disk/Memory impls
package raft

import (
	"fmt"
	"log"
)

type PersistentState[T any] struct {
	CurrentTerm uint64
	HasVote     bool
	VotedFor    uint64 // valid only when HasVote is true
	Log         []LogEntry[T]
}

type Storage[T any] interface {
	Save(PersistentState[T]) error
	Load() (PersistentState[T], error)
}

// Exits if save fails
func (n *Node[T]) mustSave() {
	has_vote := n.votedFor != nil
	voted_for := uint64(0)
	if has_vote {
		voted_for = *n.votedFor
	}
	if err := n.storage.Save(PersistentState[T]{n.currentTerm, has_vote, voted_for, n.log}); err != nil {
		log.Fatalf("raft: node %d: failed to persist state (term %d): %v", n.id, n.currentTerm, err)
	}
}

func restore[T any](storage Storage[T]) (uint64, *uint64, []LogEntry[T], error) {
	state, err := storage.Load()
	if err != nil {
		return 0, nil, nil, fmt.Errorf("Error while loading: %w", err)
	}
	log := state.Log
	if len(log) == 0 {
		log = []LogEntry[T]{{Term: 0}}
	}
	var voted_for *uint64
	if state.HasVote {
		voted_for = &state.VotedFor
	}
	return state.CurrentTerm, voted_for, log, nil
}
