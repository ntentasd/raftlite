package raftlite

import (
	"context"
	"log/slog"
	"math/rand"
	"sync"
	"time"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

type NodeID string

type RequestVoteArgs struct {
	Term        int
	CandidateID NodeID
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term     int
	LeaderID NodeID
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

// Node is a single Raft participant. It knows nothing about sockets.
// It only knows how to react to two RPCs and a clock.
type Node struct {
	mu sync.Mutex

	id    NodeID
	peers []NodeID

	state       State
	currentTerm int
	votedFor    NodeID // empty string means "no vote cast this term"
	resetTimer  chan struct{}
}

func NewNode(id NodeID, peers []NodeID) *Node {
	return &Node{
		id:         id,
		peers:      peers,
		state:      Follower,
		resetTimer: make(chan struct{}, 1),
	}
}

// HandleRequestVote is the entire safety contract of Raft elections
// in one method.
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		slog.Debug("rejected vote: stale term",
			"node", n.id, "candidate", args.CandidateID,
			"candidateTerm", args.Term, "currentTerm", n.currentTerm)
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}

	if args.Term > n.currentTerm {
		if n.state != Follower {
			slog.Warn("stepping down: higher term seen in RequestVote",
				"node", n.id, "state", n.state,
				"oldTerm", n.currentTerm, "newTerm", args.Term,
				"candidate", args.CandidateID)
		}
		n.currentTerm = args.Term
		n.votedFor = ""
		n.state = Follower
	}

	if n.votedFor == "" || n.votedFor == args.CandidateID {
		n.votedFor = args.CandidateID
		select {
		case n.resetTimer <- struct{}{}:
		default:
		}
		slog.Debug("granted vote", "node", n.id, "candidate", args.CandidateID, "term", args.Term)
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
	}

	slog.Debug("rejected vote: already voted",
		"node", n.id, "candidate", args.CandidateID, "votedFor", n.votedFor, "term", args.Term)
	return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
}

func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		slog.Debug("rejected AppendEntries: stale term",
			"node", n.id, "leader", args.LeaderID,
			"leaderTerm", args.Term, "currentTerm", n.currentTerm)
		return AppendEntriesReply{
			Term:    n.currentTerm,
			Success: false,
		}
	}

	prev := n.state
	n.state = Follower
	n.currentTerm = args.Term
	n.votedFor = ""
	n.resetTimer <- struct{}{}

	switch prev {
	case Candidate:
		slog.Info("candidate stepped down: leader elected",
			"node", n.id, "leader", args.LeaderID, "term", args.Term)
	case Leader:
		slog.Warn("leader stepped down: higher-term leader appeared",
			"node", n.id, "leader", args.LeaderID, "term", args.Term)
	}

	return AppendEntriesReply{
		Term:    args.Term,
		Success: true,
	}
}

func (n *Node) Run(ctx context.Context, t *Transport) {
	slog.InfoContext(ctx, "node started", "id", n.id)

	timer := time.NewTimer(electionTimeout())
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.InfoContext(ctx, "node stopped", "id", n.id)
			return
		case <-n.resetTimer:
			timer.Reset(electionTimeout())
			continue
		case <-timer.C:
			n.mu.Lock()
			wasLeader := n.state == Leader
			n.mu.Unlock()

			if wasLeader {
				n.sendHeartbeats(t)
			} else {
				n.startElection(t)
			}

			n.mu.Lock()
			isLeader := n.state == Leader
			n.mu.Unlock()

			if isLeader {
				timer.Reset(heartbeatInterval())
			} else {
				timer.Reset(electionTimeout())
			}
		}
	}
}

func (n *Node) startElection(t *Transport) {
	votes := 1

	n.mu.Lock()
	n.state = Candidate
	n.votedFor = n.id
	n.currentTerm++
	term := n.currentTerm
	n.mu.Unlock()

	slog.Info("starting election", "node", n.id, "term", term)

	for _, peer := range n.peers {
		if peer == n.id {
			continue
		}
		// Not registered node replies get discarded
		reply, _ := t.SendRequestVote(peer, RequestVoteArgs{
			Term:        term,
			CandidateID: n.id,
		})
		// It doesn't act on a stale term revealed in a reply
		if reply.Term == term && reply.VoteGranted {
			votes++
			slog.Debug("received vote", "node", n.id, "from", peer, "term", term, "votes", votes)
		}
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// n.currentTerm == term could be true even if another node won the leader
	// election in this term and sent an AppendEntries RPC
	if 2*votes > len(n.peers)+1 && n.state == Candidate && n.currentTerm == term {
		slog.Info("became leader", "node", n.id, "term", term, "votes", votes)
		n.state = Leader
		return
	}

	if n.state == Candidate && n.currentTerm == term {
		slog.Info("election lost: split vote", "node", n.id, "term", term, "votes", votes)
	}
}

func (n *Node) sendHeartbeats(t *Transport) {
	n.mu.Lock()
	term := n.currentTerm
	n.mu.Unlock()

	for _, peer := range n.peers {
		if peer == n.id {
			continue
		}
		reply, _ := t.SendAppendEntries(peer, AppendEntriesArgs{
			Term:     term,
			LeaderID: n.id,
		})
		if reply.Success {
			slog.Debug("heartbeat sent", "from", n.id, "to", peer, "term", term)
		} else {
			slog.Warn("heartbeat rejected: peer has higher term",
				"from", n.id, "to", peer, "leaderTerm", term, "peerTerm", reply.Term)
		}
	}
}

func heartbeatInterval() time.Duration {
	const min = 150 * time.Millisecond
	const max = 300 * time.Millisecond
	return min + time.Duration(rand.Int63n(int64(max-min)))
}

func electionTimeout() time.Duration {
	// const min = 150 * time.Millisecond
	// const max = 300 * time.Millisecond
	const min = 1 * time.Second
	const max = 2 * time.Second
	return min + time.Duration(rand.Int63n(int64(max-min)))
}
