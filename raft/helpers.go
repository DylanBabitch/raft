package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"

	pb "github.com/DylanBabitch/raft/proto/gen"
)

func get[T any](s []T, i int) (T, bool) {
	var zero T
	if i < 0 || i >= len(s) {
		return zero, false
	}
	return s[i], true
}

func toLogEntries[T any](in []*pb.LogEntry) ([]LogEntry[T], error) {
	out := make([]LogEntry[T], 0, len(in))
	for _, e := range in {
		var cmd T
		if err := gob.NewDecoder(bytes.NewReader(e.Command)).Decode(&cmd); err != nil {
			return nil, fmt.Errorf("decode entry: %w", err)
		}
		out = append(out, LogEntry[T]{Command: cmd, Term: e.Term})
	}
	return out, nil
}

// lastLogIndexAndTerm returns the index and term of the last entry in n.log.
// the caller must hold n.mu.
func (n *Node[T]) lastLogIndexAndTerm() (uint64, uint64) {
	if len(n.log) == 0 {
		return 0, 0
	}
	last := len(n.log) - 1
	return uint64(last), n.log[last].Term
}
