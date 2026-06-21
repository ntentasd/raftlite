package raftlite

import (
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/lmittmann/tint"
)

func TestMain(m *testing.M) {
	logger := slog.New(
		tint.NewHandler(
			os.Stdout,
			&tint.Options{Level: slog.LevelDebug, TimeFormat: time.TimeOnly},
		),
	)
	slog.SetDefault(logger)

	exitCode := m.Run()

	os.Exit(exitCode)
}

func TestRequestVote_OneVotePerTerm(t *testing.T) {
	n := NewNode("n1", nil)
	n.currentTerm = 5
	reply := n.HandleRequestVote(RequestVoteArgs{Term: 6, CandidateID: "n2"})
	if !reply.VoteGranted {
		t.Fatal("must grant vote for a term greater than ours")
	}
	if reply.Term != 6 {
		t.Fatal("must accept incoming term")
	}

	reply = n.HandleRequestVote(RequestVoteArgs{Term: 6, CandidateID: "n3"})
	if reply.VoteGranted {
		t.Fatal("must not grant vote for different node")
	}
}

func TestRequestVote(t *testing.T) {
	tests := []struct {
		name          string
		startTerm     int
		startVotedFor NodeID
		argTerm       int
		argCandidate  NodeID
		wantGranted   bool
		wantTerm      int
	}{
		{
			name:          "stale term is rejected",
			startTerm:     5,
			startVotedFor: "",
			argTerm:       3,
			argCandidate:  "n2",
			wantGranted:   false,
			wantTerm:      5,
		},
		{
			name:          "stale term, already voted for same candidate",
			startTerm:     5,
			startVotedFor: "n2",
			argTerm:       3,
			argCandidate:  "n2",
			wantGranted:   false,
			wantTerm:      5,
		},
		{
			name:          "stale term, already voted for different candidate",
			startTerm:     5,
			startVotedFor: "n3",
			argTerm:       3,
			argCandidate:  "n2",
			wantGranted:   false,
			wantTerm:      5,
		},
		{
			name:          "equal term, unvoted",
			startTerm:     5,
			startVotedFor: "",
			argTerm:       5,
			argCandidate:  "n2",
			wantGranted:   true,
			wantTerm:      5,
		},
		{
			name:          "equal term, voted for same candidate",
			startTerm:     5,
			startVotedFor: "n2",
			argTerm:       5,
			argCandidate:  "n2",
			wantGranted:   true,
			wantTerm:      5,
		},
		{
			name:          "equal term, voted for different candidate",
			startTerm:     5,
			startVotedFor: "n3",
			argTerm:       5,
			argCandidate:  "n2",
			wantGranted:   false,
			wantTerm:      5,
		},
		{
			name:          "newer term, unvoted",
			startTerm:     5,
			startVotedFor: "",
			argTerm:       6,
			argCandidate:  "n2",
			wantGranted:   true,
			wantTerm:      6,
		},
		{
			name:          "newer term, voted for same requester",
			startTerm:     5,
			startVotedFor: "n2",
			argTerm:       6,
			argCandidate:  "n2",
			wantGranted:   true,
			wantTerm:      6,
		},
		{
			name:          "newer term, voted for different requester",
			startTerm:     5,
			startVotedFor: "n3",
			argTerm:       6,
			argCandidate:  "n2",
			wantGranted:   true,
			wantTerm:      6,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := NewNode("n1", nil)
			n.currentTerm = tc.startTerm
			n.votedFor = tc.startVotedFor

			reply := n.HandleRequestVote(RequestVoteArgs{
				Term:        tc.argTerm,
				CandidateID: tc.argCandidate,
			})

			if reply.VoteGranted != tc.wantGranted {
				t.Errorf("VoteGranted = %v, want %v", reply.VoteGranted, tc.wantGranted)
			}
			if reply.Term != tc.wantTerm {
				t.Errorf("Term = %d, want %d", reply.Term, tc.wantTerm)
			}
		})
	}
}

func TestAppendEntries(t *testing.T) {
	tests := []struct {
		name          string
		startState    State
		startTerm     int
		startVotedFor NodeID
		argTerm       int
		argLeader     NodeID
		wantSuccess   bool
		wantTerm      int
		wantState     State
		wantVotedFor  NodeID
	}{
		{
			name:          "stale term is rejected",
			startState:    Follower,
			startTerm:     5,
			startVotedFor: "",
			argTerm:       3,
			argLeader:     "n2",
			wantSuccess:   false,
			wantTerm:      5,
			wantState:     Follower,
			wantVotedFor:  "",
		},
		{
			name:          "equal term is accepted, node remains a follower",
			startState:    Follower,
			startTerm:     5,
			startVotedFor: "",
			argTerm:       5,
			argLeader:     "n2",
			wantSuccess:   true,
			wantTerm:      5,
			wantState:     Follower,
			wantVotedFor:  "",
		},
		{
			name:          "newer term is adopted, node becomes follower",
			startState:    Candidate,
			startTerm:     5,
			startVotedFor: "n1",
			argTerm:       6,
			argLeader:     "n2",
			wantSuccess:   true,
			wantTerm:      6,
			wantState:     Follower,
			wantVotedFor:  "",
		},
		{
			name:          "leader steps down on new term heartbeat",
			startState:    Leader,
			startTerm:     5,
			startVotedFor: "n1",
			argTerm:       6,
			argLeader:     "n2",
			wantSuccess:   true,
			wantTerm:      6,
			wantState:     Follower,
			wantVotedFor:  "",
		},
		{
			name:          "newer term via heartbeat clears stale vote",
			startState:    Follower,
			startTerm:     5,
			startVotedFor: "n3",
			argTerm:       6,
			argLeader:     "n2",
			wantSuccess:   true,
			wantTerm:      6,
			wantState:     Follower,
			wantVotedFor:  "",
		},
		{
			name:          "candidate steps down on equal-term heartbeat",
			startState:    Candidate,
			startTerm:     5,
			startVotedFor: "n1",
			argTerm:       5,
			argLeader:     "n2",
			wantSuccess:   true,
			wantTerm:      5,
			wantState:     Follower,
			wantVotedFor:  "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := NewNode("n1", nil)
			n.state = tc.startState
			n.currentTerm = tc.startTerm
			n.votedFor = tc.startVotedFor

			reply := n.HandleAppendEntries(
				AppendEntriesArgs{Term: tc.argTerm, LeaderID: tc.argLeader},
			)

			if reply.Success != tc.wantSuccess {
				t.Errorf("Success = %t, want %t", reply.Success, tc.wantSuccess)
			}
			if reply.Term != tc.wantTerm {
				t.Errorf("Term = %d, want %d", reply.Term, tc.wantTerm)
			}
			if n.state != tc.wantState {
				t.Errorf("State = %s, want %s", n.state.String(), tc.wantState.String())
			}
			if n.votedFor != tc.wantVotedFor {
				t.Errorf("VotedFor = %s, want %s", n.votedFor, tc.wantVotedFor)
			}
		})
	}
}
