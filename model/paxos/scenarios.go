package paxos

import "shardkv/model/base"

func globalAgreedValue(state *base.State) (int, interface{}) {
	var v interface{}

	for _, node := range state.Nodes() {
		server := node.(*Server)

		if !base.IsNil(server.agreedValue) {
			if base.IsNil(v) {
				v = server.agreedValue
			} else if v != server.agreedValue {
				return -1, nil
			}
		}
	}

	if v == nil {
		return 0, nil
	}

	return 1, v
}

func validate(state *base.State) bool {
	flag, v := globalAgreedValue(state)

	if flag == -1 {
		return false
	}

	old := state.Prev

	if old != nil {
		_, oldV := globalAgreedValue(old)

		if !base.IsNil(oldV) && oldV != v {
			return false
		}
	}

	return true
}

func reachState(start *base.State,
	checks []func(s *base.State) bool,
	depthLimit int) *base.State {

	s := start
	for _, check := range checks {

		res := base.BfsFind(s, validate, check, s.Depth+depthLimit)
		if !res.Success {
			return nil
		}
		s = res.Targets[0]
	}

	return s
}

func checksForCase5Failures() []func(s *base.State) bool {
	checks := ToA2RejectP1()

	checks = append(checks, func(s *base.State) bool {
		event := s.Event
		if event.Action != base.Handle && event.Action != base.HandleDuplicate {
			return false
		}
		m, ok := event.Instance.(*AcceptResponse)
		return ok && !m.Ok && m.From() == "s2" && m.To() == "s1"
	})

	checks = append(checks, ToConsensusCase5()...)

	checks = append(checks, func(s *base.State) bool {
		for addr, node := range s.Nodes() {
			server := node.(*Server)
			if addr == "s3" && server.agreedValue != "v3" {
				return false
			}

			if addr != "s3" && server.agreedValue != nil {
				return false
			}
		}
		return true
	})
	return checks
}

func noConsensus(s *base.State) bool {
	for _, node := range s.Nodes() {
		server := node.(*Server)
		if server.agreedValue != nil {
			return false
		}
	}

	return true
}

func concurrentProposerChecks() []func(s *base.State) bool {
	p1GetsAllRejects := func(s *base.State) bool {
		if !noConsensus(s) {
			return false
		}
		s1 := s.Nodes()["s1"].(*Server)
		valid := s1.proposer.Phase == Accept && s1.proposer.ResponseCount == 3 && s1.proposer.SuccessCount == 0
		return valid
	}

	allKnowConsensus := func(s *base.State) bool {
		s1 := s.Nodes()["s1"].(*Server)
		s2 := s.Nodes()["s2"].(*Server)
		s3 := s.Nodes()["s3"].(*Server)
		valid := s1.agreedValue == "v3" && s2.agreedValue == "v3" && s3.agreedValue == "v3"
		return valid
	}

	checks := concurrentProposer1()
	checks = append(checks, p1GetsAllRejects)
	checks = append(checks, concurrentProposer2()...)
	checks = append(checks, allKnowConsensus)
	return checks
}
