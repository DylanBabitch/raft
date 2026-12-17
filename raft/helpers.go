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
		if e.NoOp {
			out = append(out, LogEntry[T]{Term: e.Term, NoOp: true})
			continue
		}
		var cmd T
		if err := gob.NewDecoder(bytes.NewReader(e.Command)).Decode(&cmd); err != nil {
			return nil, fmt.Errorf("decode entry: %w", err)
		}
		out = append(out, LogEntry[T]{Command: cmd, Term: e.Term})
	}
	return out, nil
}

// the caller must hold n.mu.
func (n *Node[T]) lastLogIndexAndTerm() (uint64, uint64) {
	if len(n.log) == 0 {
		return 0, 0
	}
	last := len(n.log) - 1
	return uint64(last), n.log[last].Term
}

func toProtoEntries[T any](le []LogEntry[T]) ([]*pb.LogEntry, error) {
	out := make([]*pb.LogEntry, 0, len(le))
	for _, e := range le {
		if e.NoOp {
			out = append(out, &pb.LogEntry{Term: e.Term, NoOp: true})
			continue
		}
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(e.Command); err != nil {
			return nil, fmt.Errorf("encode entry: %w", err)
		}
		out = append(out, &pb.LogEntry{
			Term:    e.Term,
			Index:   0,
			Command: buf.Bytes(),
		})
	}
	return out, nil
}
