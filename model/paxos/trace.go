package paxos

import "fmt"
import "io"
import "shardkv/model/base"

func Trace(w io.Writer, partition bool) error {
	peers := []base.Address{"s1", "s2", "s3"}
	s := base.NewState(0, false, false)
	checks := concurrentProposerChecks()
	var blocked1, blocked3 []base.Address
	if partition {
		blocked1 = []base.Address{"s3"}
		blocked3 = []base.Address{"s1"}
		checks = checksForCase5Failures()
		fmt.Fprintln(w, "s1 and s3 are disconnected. both can reach s2.")
	}
	s.AddNode("s1", NewServer(peers, 0, "v1"), blocked1)
	s.AddNode("s2", NewServer(peers, 1, nil), nil)
	s.AddNode("s3", NewServer(peers, 2, "v3"), blocked3)

	s = reachState(s, checks, 5)
	if s == nil {
		return fmt.Errorf("couldn't find a path")
	}

	//go back and see what actually happened
	_, path := base.FindPath(s)
	for i, edge := range path {
		fmt.Fprintf(w, "%2d  %s\n", i+1, describe(edge))
	}
	return nil
}

func describe(edge base.StateEdge) string {
	event := edge.Event
	if timer, ok := event.Instance.(base.TimerInstance); ok {
		server := edge.To.GetNode(timer.Address).(*Server)
		return fmt.Sprintf("%s starts proposal %d with %v", timer.Address, server.proposer.N, server.proposer.V)
	}

	m := event.Instance.(base.Message)
	from, to := m.From(), m.To()
	if event.Action == base.Partition {
		return fmt.Sprintf("%s can't reach %s", from, to)
	}
	route := fmt.Sprintf("%s -> %s   ", from, to)
	switch msg := m.(type) {
	case *ProposeRequest:
		return route + fmt.Sprintf("prepare %d", msg.N)
	case *ProposeResponse:
		if !msg.Ok {
			return route + fmt.Sprintf("prepare rejected, already promised %d", msg.N_p)
		}
		return route + fmt.Sprintf("promise %d", msg.N_p)
	case *AcceptRequest:
		return route + fmt.Sprintf("accept %v for proposal %d?", msg.V, msg.N)
	case *AcceptResponse:
		if !msg.Ok {
			return route + fmt.Sprintf("rejected, already promised %d", msg.N_p)
		}
		return route + "accepted"
	case *DecideRequest:
		return route + fmt.Sprintf("decided %v", msg.V)
	}
	return event.Action
}
