// Heartbeat loop, append entries RPC handler, commit logic
package raft

import (
	"context"
	"time"

	pb "github.com/DylanBabitch/raft/proto/gen"
)

func (n *Node[T]) sendHeartbeats() {
	for id, c := range n.peers {
		n.wg.Go(func() {
			n.mu.Lock()
			ctx, cancel := context.WithTimeout(n.ctx, 100*time.Millisecond)
			defer cancel()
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
				prevLogTerm = n.log[prevLogIndex].Term
			}
			req := &pb.AppendEntriesRequest{
				Term:         requestTerm,
				LeaderId:     n.id,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      nil,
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
				n.mustSave()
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
		})
	}
}

func (n *Node[T]) AppendEntries(ctx context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	//reject stale leader
	if req.Term < n.currentTerm {
		return &pb.AppendEntriesResponse{Term: n.currentTerm, Success: false}, nil
	}

	// adopt newer term
	dirty := false
	if req.Term > n.currentTerm {
		n.currentTerm = req.Term
		n.votedFor = nil
		dirty = true
	}

	// leader is legitimate: step down, record it, reset timer
	n.state = Follower
	leader := req.LeaderId
	n.leaderId = &leader
	n.resetTimer()

	// consistency check
	prev, ok := get(n.log, int(req.PrevLogIndex))
	if !ok || prev.Term != req.PrevLogTerm {
		if dirty {
			n.mustSave()
		}
		return &pb.AppendEntriesResponse{Term: n.currentTerm, Success: false}, nil
	}

	//check that all logs match term
	for i, e := range req.Entries {
		newEntries, err := toLogEntries[T](req.Entries[i:])
		if err != nil {
			return nil, err
		}
		idx := req.PrevLogIndex + 1 + uint64(i)
		if existing, ok := get(n.log, int(idx)); ok {
			if existing.Term == e.Term {
				continue
			}
			n.log = n.log[:idx]
		}
		n.log = append(n.log, newEntries...)
		dirty = true
		break
	}

	if dirty {
		n.mustSave()
	}

	// advance commit, bounded by the last entry this RPC verified.
	lastNew := req.PrevLogIndex + uint64(len(req.Entries))
	newCommit := min(req.LeaderCommit, lastNew)
	if newCommit > n.commitIndex {
		n.commitIndex = newCommit
		//wake the applier; never block under the lock.
		select {
		case n.applyNotify <- struct{}{}:
		default:
		}
	}

	return &pb.AppendEntriesResponse{Term: n.currentTerm, Success: true}, nil
}

func (n *Node[T]) runApplier() {
	for {
		select {
		case <-n.applyNotify:
			n.mu.Lock()
			var msgs []ApplyMsg[T]
			for n.lastApplied < n.commitIndex {
				n.lastApplied++
				msgs = append(msgs, ApplyMsg[T]{Command: n.log[n.lastApplied].Command, Index: n.lastApplied})
			}
			n.mu.Unlock()
			for _, m := range msgs {
				select {
				case n.applyCh <- m:
				case <-n.ctx.Done():
					return
				}
			}
		case <-n.ctx.Done():
			return
		}
	}
}
