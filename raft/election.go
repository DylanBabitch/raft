// Election loop, startElection(), RequestVote RPC handler
package raft

import (
	"context"
	"math/rand"
	"time"

	pb "github.com/DylanBabitch/raft/proto/gen"
)

func (n *Node[T]) runTimer() {
	const (
		minElectionTimeout = 150 * time.Millisecond
		maxElectionTimeout = 300 * time.Millisecond
		heartbeatInterval  = 50 * time.Millisecond
	)
	randomElectionTimeout := func() time.Duration {
		return minElectionTimeout +
			time.Duration(rand.Int63n(int64(maxElectionTimeout-minElectionTimeout)))
	}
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

func (n *Node[T]) startElection() {
	//perform election logic
	n.mu.Lock()
	n.state = Candidate
	n.leaderId = nil
	new_term := n.currentTerm + 1
	n.currentTerm = new_term
	votes := 1
	majority := (len(n.peers)+1)/2 + 1
	n.votedFor = &n.id
	n.mustSave()
	if votes >= majority {
		n.state = Leader
		n.leaderId = &n.id
		n.buildIndices()
		n.mu.Unlock()
		n.sendHeartbeats()
		return
	}

	//copy peers with lock held
	peers := make([]pb.RaftServiceClient, 0, len(n.peers))
	for _, c := range n.peers {
		peers = append(peers, c)
	}
	n.mu.Unlock()
	for _, client := range peers {
		n.wg.Go(func() {
			n.mu.Lock()
			if n.state != Candidate || n.currentTerm != new_term {
				n.mu.Unlock()
				return
			}
			last_log_index, last_log_term := n.lastLogIndexAndTerm()
			req := &pb.RequestVoteRequest{
				Term:         new_term,
				CandidateId:  n.id,
				LastLogIndex: last_log_index,
				LastLogTerm:  last_log_term,
			}
			n.mu.Unlock()

			ctx, cancel := context.WithTimeout(n.ctx, 100*time.Millisecond)
			defer cancel()
			resp, err := client.RequestVote(ctx, req)
			if err != nil || resp == nil {

				return
			}
			n.mu.Lock()
			if resp.Term > n.currentTerm {
				//steps down
				n.currentTerm = resp.Term
				n.state = Follower
				n.votedFor = nil
				n.leaderId = nil
				n.mustSave()
				n.mu.Unlock()
				return
			}
			if n.state != Candidate || n.currentTerm != new_term {
				n.mu.Unlock()
				return
			}
			if resp.VoteGranted {
				votes += 1
				if votes >= majority {
					n.state = Leader
					n.resetTimer()
					n.leaderId = &n.id
					n.buildIndices()
					n.mu.Unlock()
					n.sendHeartbeats()
					return
				}
			}
			n.mu.Unlock()
		})
	}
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

	last_log_index, last_log_term := n.lastLogIndexAndTerm()
	if last_log_term > req.LastLogTerm {
		grant = false
	}
	if last_log_term == req.LastLogTerm && last_log_index > req.LastLogIndex {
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
		n.resetTimer()
	}
	return &pb.RequestVoteResponse{
		Term:        n.currentTerm,
		VoteGranted: grant,
	}, nil
}
