// Election loop, startElection(), RequestVote RPC handler
package raft

import (
	"context"
	"math/rand"
	"time"

	pb "github.com/DylanBabitch/raft/proto/gen"
)

const (
	minElectionTimeout = 150 * time.Millisecond
	maxElectionTimeout = 300 * time.Millisecond
	heartbeatInterval  = 50 * time.Millisecond
	rpcTimeout         = 100 * time.Millisecond
)

func randomElectionTimeout() time.Duration {
	return minElectionTimeout +
		time.Duration(rand.Int63n(int64(maxElectionTimeout-minElectionTimeout)))
}

func (n *Node[T]) runTimer() {
	timer := time.NewTimer(randomElectionTimeout())
	defer timer.Stop()
	for {
		select {
		case <-n.resetTimerCh:
			delay := heartbeatInterval
			n.mu.Lock()
			state := n.state
			n.mu.Unlock()
			if state != Leader {
				delay = randomElectionTimeout()
			}
			timer.Reset(delay)
		case <-n.replicateCh:
			if n.ctx.Err() != nil {
				return
			}
			n.mu.Lock()
			state := n.state
			n.mu.Unlock()
			if state == Leader {
				n.sendHeartbeats()
			}
		case <-timer.C:
			if n.ctx.Err() != nil {
				return
			}
			n.mu.Lock()
			state := n.state
			n.mu.Unlock()
			switch state {
			case Follower, Candidate:
				n.startElection()
			case Leader:
				n.sendHeartbeats()
			}
			n.mu.Lock()
			delay := heartbeatInterval
			if n.state != Leader {
				delay = randomElectionTimeout()
			}
			n.mu.Unlock()
			timer.Reset(delay)
		case <-n.ctx.Done():
			return
		}
	}
}

// pre-vote first so a node rejoining can't bump the term and disrupt the leader
func (n *Node[T]) startElection() {
	n.mu.Lock()
	// heard from a leader recently
	if n.state == Leader || time.Since(n.lastHeard) < minElectionTimeout {
		n.mu.Unlock()
		return
	}
	if len(n.peers) == 0 {
		// single node, no votes needed
		won := n.campaignLocked()
		n.mu.Unlock()
		if won {
			n.sendHeartbeats()
		}
		return
	}

	preTerm := n.currentTerm
	lastLogIndex, lastLogTerm := n.lastLogIndexAndTerm()
	req := &pb.RequestVoteRequest{
		Term:         preTerm + 1,
		CandidateId:  n.id,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
		PreVote:      true,
	}
	votes := 1
	majority := n.majority()
	started := false
	n.mu.Unlock()

	for _, client := range n.peers {
		n.wg.Go(func() {
			ctx, cancel := context.WithTimeout(n.ctx, rpcTimeout)
			defer cancel()
			resp, err := client.RequestVote(ctx, req)
			if err != nil || resp == nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if resp.Term > n.currentTerm {
				n.stepDownLocked(resp.Term)
				return
			}
			// round is stale
			if started || n.state == Leader || n.currentTerm != preTerm ||
				time.Since(n.lastHeard) < minElectionTimeout {
				return
			}
			if !resp.VoteGranted {
				return
			}
			votes++
			if votes < majority {
				return
			}
			started = true
			if n.campaignLocked() {
				n.triggerReplication()
			}
		})
	}
}

// Returns true if it won right away (single node)
// Requires: n holds a lock to n.mu
func (n *Node[T]) campaignLocked() bool {
	n.state = Candidate
	n.leaderId = nil
	newTerm := n.currentTerm + 1
	n.currentTerm = newTerm
	n.votedFor = &n.id
	n.mustSave()
	votes := 1
	majority := n.majority()
	if votes >= majority {
		n.becomeLeaderLocked()
		return true
	}

	lastLogIndex, lastLogTerm := n.lastLogIndexAndTerm()
	req := &pb.RequestVoteRequest{
		Term:         newTerm,
		CandidateId:  n.id,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}
	for _, client := range n.peers {
		n.wg.Go(func() {
			ctx, cancel := context.WithTimeout(n.ctx, rpcTimeout)
			defer cancel()
			resp, err := client.RequestVote(ctx, req)
			if err != nil || resp == nil {
				return
			}
			n.mu.Lock()
			if resp.Term > n.currentTerm {
				n.stepDownLocked(resp.Term)
				n.mu.Unlock()
				return
			}
			if n.state != Candidate || n.currentTerm != newTerm {
				n.mu.Unlock()
				return
			}
			if resp.VoteGranted {
				votes++
				if votes >= majority {
					n.becomeLeaderLocked()
					n.mu.Unlock()
					n.sendHeartbeats()
					return
				}
			}
			n.mu.Unlock()
		})
	}
	return false
}

// Appends a no-op so entries from older terms can commit
// Requires: n holds a lock to n.mu
func (n *Node[T]) becomeLeaderLocked() {
	n.state = Leader
	n.leaderId = &n.id
	// nextIndex points at the no-op
	n.buildIndices()
	n.log = append(n.log, LogEntry[T]{Term: n.currentTerm, NoOp: true})
	n.mustSave()
	n.advanceCommit() // single node commits here
	n.resetTimer()
}

// Requires: n holds a lock to n.mu
func (n *Node[T]) stepDownLocked(term uint64) {
	n.currentTerm = term
	n.state = Follower
	n.votedFor = nil
	n.leaderId = nil
	n.nextIndex = make(map[uint64]uint64)
	n.matchIndex = make(map[uint64]uint64)
	n.mustSave()
}

func (n *Node[T]) majority() int {
	return (len(n.peers)+1)/2 + 1
}

// compares last term first, then index
// Requires: n holds a lock to n.mu
func (n *Node[T]) logUpToDate(lastIndex, lastTerm uint64) bool {
	myIndex, myTerm := n.lastLogIndexAndTerm()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= myIndex
}

func (n *Node[T]) resetTimer() {
	select {
	case n.resetTimerCh <- struct{}{}:
	default:
	}
}

func (n *Node[T]) RequestVote(ctx context.Context, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.PreVote {
		return &pb.RequestVoteResponse{
			Term:        n.currentTerm,
			VoteGranted: n.wouldVoteLocked(req),
		}, nil
	}

	// Stale candidate
	if req.Term < n.currentTerm {
		return &pb.RequestVoteResponse{
			Term:        n.currentTerm,
			VoteGranted: false,
		}, nil
	}

	dirty := false
	if req.Term > n.currentTerm {
		n.votedFor = nil
		n.state = Follower
		n.currentTerm = req.Term
		n.leaderId = nil
		dirty = true
	}

	grant := true
	if n.votedFor != nil && *n.votedFor != req.CandidateId {
		grant = false
	}
	if !n.logUpToDate(req.LastLogIndex, req.LastLogTerm) {
		grant = false
	}

	if grant {
		vote := req.CandidateId
		n.votedFor = &vote
		dirty = true
	}

	if dirty {
		n.mustSave()
	}

	if grant {
		n.lastHeard = time.Now()
		n.resetTimer()
	}
	return &pb.RequestVoteResponse{
		Term:        n.currentTerm,
		VoteGranted: grant,
	}, nil
}

// Pre-vote check, doesn't change any state
// Requires: n holds a lock to n.mu
func (n *Node[T]) wouldVoteLocked(req *pb.RequestVoteRequest) bool {
	if n.state == Leader || time.Since(n.lastHeard) < minElectionTimeout {
		return false
	}
	if req.Term < n.currentTerm {
		return false
	}
	if req.Term == n.currentTerm && n.votedFor != nil && *n.votedFor != req.CandidateId {
		return false
	}
	return n.logUpToDate(req.LastLogIndex, req.LastLogTerm)
}
