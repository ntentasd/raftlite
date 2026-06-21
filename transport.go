package raftlite

import "sync"

type Transport struct {
	mu    sync.Mutex
	nodes map[NodeID]*Node
}

func NewTransport() *Transport {
	return &Transport{nodes: make(map[NodeID]*Node)}
}

func (t *Transport) Register(n *Node) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nodes[n.id] = n
}

func (t *Transport) SendRequestVote(
	to NodeID,
	args RequestVoteArgs,
) (RequestVoteReply, bool) {
	t.mu.Lock()
	node, ok := t.nodes[to]
	t.mu.Unlock()
	if !ok {
		return RequestVoteReply{}, false
	}

	return node.HandleRequestVote(args), true
}

func (t *Transport) SendAppendEntries(
	to NodeID,
	args AppendEntriesArgs,
) (AppendEntriesReply, bool) {
	t.mu.Lock()
	node, ok := t.nodes[to]
	t.mu.Unlock()
	if !ok {
		return AppendEntriesReply{}, false
	}

	return node.HandleAppendEntries(args), true
}
