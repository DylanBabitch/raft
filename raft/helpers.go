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
		out = append(out, LogEntry[T]{Command: cmd, term: e.Term})
	}
	return out, nil
}
