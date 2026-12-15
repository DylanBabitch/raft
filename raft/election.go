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
			n.mu.Lock()
			timer.Reset(randomElectionTimeout())
		case <-timer.C:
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
		}
	}
}

func (n *Node[T]) startElection() {
	//perform election logic
	n.mu.Lock()
	n.state = Candidate
	new_term := n.currentTerm + 1
	n.currentTerm = new_term
	votes := 1
	majority := (len(n.peers)+1)/2 + 1
	n.votedFor = &n.id
	if votes >= majority {
		n.state = Leader
		n.sendHeartbeats()
		n.save()
		n.mu.Unlock()
		return
	}
	n.save()
	n.mu.Unlock()
	for _, client := range n.peers {
		go func(c pb.RaftServiceClient) {
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			n.mu.Lock()
			if n.state != Candidate || n.currentTerm != new_term {
				n.mu.Unlock()
				return
			}
			last_log_index := uint64(len(n.log) - 1)
			last_log_term := n.log[last_log_index].term
			req := &pb.RequestVoteRequest{
				Term:         new_term,
				CandidateId:  n.id,
				LastLogIndex: last_log_index,
				LastLogTerm:  last_log_term,
			}
			n.mu.Unlock()
			resp, err := c.RequestVote(ctx, req)
			if err != nil || resp == nil {

				return
			}
			n.mu.Lock()
			if resp.Term > new_term {
				//ignores stale requests and resets if a newer term is found
				n.currentTerm = max(new_term, resp.Term, n.currentTerm)
				n.state = Follower
				n.votedFor = nil
				n.save()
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
					n.sendHeartbeats()
					n.leaderId = &n.id
				}
			}
			n.mu.Unlock()
		}(client)
	}
}

func (n *Node[T]) resetElectionTimer() {
	select {
	case n.resetTimerCh <- struct{}{}:
	default:
	}
}
