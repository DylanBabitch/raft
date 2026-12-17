// Heartbeat loop, append entries RPC handler, commit logic
package raft

import (
	"context"
	"log"
	"time"

	pb "github.com/DylanBabitch/raft/proto/gen"
)

// max entries sent in one AppendEntries
const maxEntriesPerAppend = 100

// Also sends any entries a peer is missing
func (n *Node[T]) sendHeartbeats() {
	for id, c := range n.peers {
		n.wg.Go(func() {
			n.mu.Lock()
			ctx, cancel := context.WithTimeout(n.ctx, rpcTimeout)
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

			// empty if the peer is up to date
			var batch []LogEntry[T]
			if nextIndex < uint64(len(n.log)) {
				end := min(nextIndex+maxEntriesPerAppend, uint64(len(n.log)))
				batch = n.log[nextIndex:end]
			}
			entries, err := toProtoEntries(batch)
			if err != nil {
				n.mu.Unlock()
				log.Printf("raft: node %d: encode entries for peer %d: %v", n.id, id, err)
				return
			}
			// log can grow during the RPC
			sentCount := uint64(len(entries))

			req := &pb.AppendEntriesRequest{
				Term:         requestTerm,
				LeaderId:     n.id,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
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
				n.stepDownLocked(resp.Term)
				return
			}
			if resp.Term != n.currentTerm {
				return
			}
			if !resp.Success {
				// back up one and retry now
				nextIndex, ok := n.nextIndex[id]
				if ok && nextIndex == sentNextIndex {
					n.nextIndex[id] = max(uint64(1), sentNextIndex-1)
					n.triggerReplication()
				}
			} else {
				// max in case responses arrive out of order
				n.matchIndex[id] = max(n.matchIndex[id], prevLogIndex+sentCount)
				n.nextIndex[id] = n.matchIndex[id] + 1
				n.advanceCommit()
				// still behind, send next batch
				if n.nextIndex[id] < uint64(len(n.log)) {
					n.triggerReplication()
				}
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

	// leader is legitimate, step down, record it, reset timer
	n.state = Follower
	leader := req.LeaderId
	n.leaderId = &leader
	n.lastHeard = time.Now()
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
		idx := req.PrevLogIndex + 1 + uint64(i)
		if existing, ok := get(n.log, int(idx)); ok && existing.Term == e.Term {
			continue // already have it
		}
		// decode before changing the log
		newEntries, err := toLogEntries[T](req.Entries[i:])
		if err != nil {
			// new term still has to be saved
			if dirty {
				n.mustSave()
			}
			return nil, err
		}
		if idx < uint64(len(n.log)) {
			n.log = n.log[:idx] // drop conflict and everything after
		}
		n.log = append(n.log, newEntries...)
		dirty = true
		break
	}

	if dirty {
		n.mustSave()
	}

	// advance commit, bounded by the last new entry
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
				entry := n.log[n.lastApplied]
				msgs = append(msgs, ApplyMsg[T]{Command: entry.Command, Index: n.lastApplied, Term: entry.Term, NoOp: entry.NoOp})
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

func (n *Node[T]) Propose(cmd T) (index uint64, term uint64, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.ctx.Err() != nil || n.state != Leader {
		return 0, n.currentTerm, false
	}
	n.log = append(n.log, LogEntry[T]{Command: cmd, Term: n.currentTerm})
	n.mustSave()
	index = uint64(len(n.log) - 1)
	term = n.currentTerm
	n.advanceCommit()
	n.triggerReplication()
	return index, term, true
}

func (n *Node[T]) triggerReplication() {
	select {
	case n.replicateCh <- struct{}{}:
	default:
	}
}

// Requires: n holds a lock to n.mu
func (n *Node[T]) advanceCommit() {
	if n.state != Leader {
		return
	}
	majority := (len(n.peers)+1)/2 + 1
	lastIndex, _ := n.lastLogIndexAndTerm()

	for N := lastIndex; N > n.commitIndex; N-- {
		if n.log[N].Term != n.currentTerm {
			return
		}

		count := 1
		for _, match := range n.matchIndex {
			if match >= N {
				count++
			}
		}
		if count >= majority {
			n.commitIndex = N
			select {
			case n.applyNotify <- struct{}{}:
			default:
			}
			return
		}
	}
}
