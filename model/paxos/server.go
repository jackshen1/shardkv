package paxos

import (
	"shardkv/model/base"
)

const (
	Propose = "propose"
	Accept  = "accept"
	Decide  = "decide"
)

type Proposer struct {
	N             int
	Round         int
	Phase         string
	N_a_max       int
	V             interface{}
	SuccessCount  int
	ResponseCount int
	// To indicate if response from peer is received, should be initialized as []bool of len(server.peers)
	Responses []bool
	// Use this field to check if a message is latest.
	SessionId int

	// in case node will propose again - restore initial value
	InitialValue interface{}
}

type ServerAttribute struct {
	peers []base.Address
	me    int

	// Paxos parameter
	n_p int
	n_a int
	v_a interface{}

	// final result
	agreedValue interface{}

	// Propose parameter
	proposer Proposer

	// retry
	timeout *TimeoutTimer
}

type Server struct {
	base.CoreNode
	ServerAttribute
}

func NewServer(peers []base.Address, me int, proposedValue interface{}) *Server {
	response := make([]bool, len(peers))
	return &Server{
		CoreNode: base.CoreNode{},
		ServerAttribute: ServerAttribute{
			peers: peers,
			me:    me,
			proposer: Proposer{
				InitialValue: proposedValue,
				Responses:    response,
			},
			timeout: &TimeoutTimer{},
		},
	}
}

func (server *Server) MessageHandler(message base.Message) []base.Node {
	switch request := message.(type) {
	case *ProposeRequest:
		clone := server.copy()
		reply := &ProposeResponse{
			CoreMessage: base.MakeCoreMessage(clone.Address(), request.From()),
			SessionId:   request.SessionId,
		}

		if request.N > clone.n_p {
			clone.n_p = request.N
			reply.Ok = true
			reply.N_a = clone.n_a
			reply.V_a = clone.v_a
		}

		reply.N_p = clone.n_p
		clone.Response = []base.Message{reply}
		return []base.Node{clone}

	case *ProposeResponse:
		clone := server.copy()

		if clone.proposer.Phase != Propose || request.SessionId != clone.proposer.SessionId {
			return []base.Node{clone}
		}

		for i, address := range clone.peers {
			if address == request.From() {
				if clone.proposer.Responses[i] {
					return []base.Node{clone}
				}

				clone.proposer.Responses[i] = true
				clone.proposer.ResponseCount++

				if request.Ok {
					clone.proposer.SuccessCount++
					if request.N_a > clone.proposer.N_a_max {
						clone.proposer.N_a_max = request.N_a
						clone.proposer.V = request.V_a
					}
				} else if request.N_p > 0 {
					rejectedRound := (request.N_p - 1) / len(clone.peers)
					if rejectedRound > clone.proposer.Round {
						clone.proposer.Round = rejectedRound
					}
				}

				if clone.proposer.SuccessCount < len(clone.peers)/2+1 {
					return []base.Node{clone}
				}

				accept := clone.copy()
				accept.proposer.Phase = Accept
				accept.proposer.Responses = make([]bool, len(accept.peers))
				accept.proposer.ResponseCount = 0
				accept.proposer.SuccessCount = 0

				for _, peerAddress := range accept.peers {
					accept.Response = append(accept.Response, &AcceptRequest{
						CoreMessage: base.MakeCoreMessage(accept.Address(), peerAddress),
						N:           accept.proposer.N,
						V:           accept.proposer.V,
						SessionId:   accept.proposer.SessionId,
					})
				}

				if clone.proposer.ResponseCount < len(clone.peers) {
					return []base.Node{clone, accept}
				}
				return []base.Node{accept}
			}
		}

		return []base.Node{clone}

	case *AcceptRequest:
		clone := server.copy()
		reply := &AcceptResponse{
			CoreMessage: base.MakeCoreMessage(clone.Address(), request.From()),
			SessionId:   request.SessionId,
		}

		if request.N >= clone.n_p {
			clone.n_p = request.N
			clone.n_a = request.N
			clone.v_a = request.V
			reply.Ok = true
		}

		reply.N_p = clone.n_p
		clone.Response = []base.Message{reply}
		return []base.Node{clone}

	case *AcceptResponse:
		clone := server.copy()

		if clone.proposer.Phase != Accept || request.SessionId != clone.proposer.SessionId {
			return []base.Node{clone}
		}

		for i, address := range clone.peers {
			if address == request.From() {
				if clone.proposer.Responses[i] {
					return []base.Node{clone}
				}

				clone.proposer.Responses[i] = true
				clone.proposer.ResponseCount++

				if request.Ok {
					clone.proposer.SuccessCount++
				} else if request.N_p > 0 {
					rejectedRound := (request.N_p - 1) / len(clone.peers)
					if rejectedRound > clone.proposer.Round {
						clone.proposer.Round = rejectedRound
					}
				}

				if clone.proposer.SuccessCount < len(clone.peers)/2+1 {
					return []base.Node{clone}
				}

				decide := clone.copy()
				decide.proposer.Phase = Decide
				decide.proposer.Responses = make([]bool, len(decide.peers))
				decide.proposer.ResponseCount = 0
				decide.proposer.SuccessCount = 0

				for _, peerAddress := range decide.peers {
					decide.Response = append(decide.Response, &DecideRequest{
						CoreMessage: base.MakeCoreMessage(decide.Address(), peerAddress),
						V:           decide.proposer.V,
						SessionId:   decide.proposer.SessionId,
					})
				}

				if clone.proposer.ResponseCount < len(clone.peers) {
					return []base.Node{clone, decide}
				}
				return []base.Node{decide}
			}
		}

		return []base.Node{clone}
	case *DecideRequest:
		clone := server.copy()
		clone.agreedValue = request.V
		clone.timeout = nil
		return []base.Node{clone}

	}

	panic("unimplemented Paxos message type")
}

// To start a new round of Paxos.
func (server *Server) StartPropose() {
	if base.IsNil(server.proposer.InitialValue) {
		return
	}

	if server.proposer.N > 0 {
		server.proposer.Round++
	}

	server.proposer.N = server.proposer.Round*len(server.peers) + server.me + 1
	server.proposer.SessionId++
	server.proposer.Phase = Propose
	server.proposer.N_a_max = 0
	server.proposer.V = server.proposer.InitialValue
	server.proposer.SuccessCount = 0
	server.proposer.ResponseCount = 0
	server.proposer.Responses = make([]bool, len(server.peers))

	server.Response = []base.Message{}
	for _, peerAddress := range server.peers {
		request := &ProposeRequest{
			CoreMessage: base.MakeCoreMessage(server.Address(), peerAddress),
			N:           server.proposer.N,
			SessionId:   server.proposer.SessionId,
		}
		server.Response = append(server.Response, request)
	}
}

// Returns a deep copy of server node
func (server *Server) copy() *Server {
	response := make([]bool, len(server.peers))
	for i, flag := range server.proposer.Responses {
		response[i] = flag
	}

	var copyServer Server
	copyServer.me = server.me
	// shallow copy is enough, assuming it won't change
	copyServer.peers = server.peers
	copyServer.n_a = server.n_a
	copyServer.n_p = server.n_p
	copyServer.v_a = server.v_a
	copyServer.agreedValue = server.agreedValue
	copyServer.proposer = Proposer{
		N:             server.proposer.N,
		Round:         server.proposer.Round,
		Phase:         server.proposer.Phase,
		N_a_max:       server.proposer.N_a_max,
		V:             server.proposer.V,
		SuccessCount:  server.proposer.SuccessCount,
		ResponseCount: server.proposer.ResponseCount,
		Responses:     response,
		InitialValue:  server.proposer.InitialValue,
		SessionId:     server.proposer.SessionId,
	}

	// doesn't matter, timeout timer is state-less
	copyServer.timeout = server.timeout

	return &copyServer
}

func (server *Server) NextTimer() base.Timer {
	return server.timeout
}

func (server *Server) TriggerTimer() []base.Node {
	if server.timeout == nil {
		return nil
	}

	subNode := server.copy()
	subNode.StartPropose()

	return []base.Node{subNode}
}

func (server *Server) Attribute() interface{} {
	return server.ServerAttribute
}

func (server *Server) Copy() base.Node {
	return server.copy()
}

func (server *Server) Hash() uint64 {
	return base.Hash("paxos", server.ServerAttribute)
}

func (server *Server) Equals(other base.Node) bool {
	otherServer, ok := other.(*Server)

	if !ok || server.me != otherServer.me ||
		server.n_p != otherServer.n_p || server.n_a != otherServer.n_a || server.v_a != otherServer.v_a ||
		(server.timeout == nil) != (otherServer.timeout == nil) {
		return false
	}

	if server.proposer.Round != otherServer.proposer.Round ||
		server.proposer.N != otherServer.proposer.N || server.proposer.V != otherServer.proposer.V ||
		server.proposer.N_a_max != otherServer.proposer.N_a_max || server.proposer.Phase != otherServer.proposer.Phase ||
		server.proposer.InitialValue != otherServer.proposer.InitialValue ||
		server.proposer.SuccessCount != otherServer.proposer.SuccessCount ||
		server.proposer.ResponseCount != otherServer.proposer.ResponseCount {
		return false
	}

	for i, response := range server.proposer.Responses {
		if response != otherServer.proposer.Responses[i] {
			return false
		}
	}

	return true
}

func (server *Server) Address() base.Address {
	return server.peers[server.me]
}
