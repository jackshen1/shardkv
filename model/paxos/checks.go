package paxos

import (
	"shardkv/model/base"
)

func ToA2RejectP1() []func(s *base.State) bool {
	checks := make([]func(s *base.State) bool, 0)

	checkRequest := func(s *base.State) bool {
		for _, message := range s.Network {
			request, ok := message.(*AcceptRequest)
			if ok && request.From() == "s1" && request.To() == "s2" {
				return true
			}
		}
		return false
	}
	checks = append(checks, checkRequest)

	checkRejection := func(s *base.State) bool {
		foundRejection := false
		foundPromise := false

		for _, message := range s.Network {
			acceptReply, ok := message.(*AcceptResponse)
			if ok && acceptReply.From() == "s2" && acceptReply.To() == "s1" && !acceptReply.Ok {
				foundRejection = true
			}

			proposeReply, ok := message.(*ProposeResponse)
			if ok && proposeReply.From() == "s2" && proposeReply.To() == "s3" && proposeReply.Ok {
				foundPromise = true
			}
		}

		return foundRejection && foundPromise
	}
	checks = append(checks, checkRejection)

	return checks
}

func ToConsensusCase5() []func(s *base.State) bool {
	checks := make([]func(s *base.State) bool, 0)

	checkMajority := func(s *base.State) bool {
		counts := make(map[int]int)

		for _, node := range s.Nodes() {
			server := node.(*Server)
			if server.v_a == "v3" {
				counts[server.n_a]++
				if counts[server.n_a] >= 2 {
					return true
				}
			}
		}
		return false
	}
	checks = append(checks, checkMajority)

	checkAnnouncement := func(s *base.State) bool {
		for _, message := range s.Network {
			request, ok := message.(*DecideRequest)
			if ok && request.To() == "s3" && request.V == "v3" {
				return true
			}
		}
		return false
	}
	checks = append(checks, checkAnnouncement)

	return checks
}

func NotTerminate1() []func(s *base.State) bool {
	checks := make([]func(s *base.State) bool, 0)

	checkAccept := func(s *base.State) bool {
		s1 := s.Nodes()["s1"].(*Server)
		return s1.proposer.Phase == Accept
	}
	checks = append(checks, checkAccept)

	checkOneNo := func(s *base.State) bool {
		s1 := s.Nodes()["s1"].(*Server)
		return s1.proposer.Phase == Accept &&
			s1.proposer.ResponseCount == 1 &&
			s1.proposer.SuccessCount == 0
	}
	checks = append(checks, checkOneNo)

	checkTwoNos := func(s *base.State) bool {
		s1 := s.Nodes()["s1"].(*Server)
		return s1.proposer.Phase == Accept &&
			s1.proposer.ResponseCount == 2 &&
			s1.proposer.SuccessCount == 0
	}
	checks = append(checks, checkTwoNos)

	return checks
}

func NotTerminate2() []func(s *base.State) bool {
	checks := make([]func(s *base.State) bool, 0)

	checkAccept := func(s *base.State) bool {
		s3 := s.Nodes()["s3"].(*Server)
		return s3.proposer.Phase == Accept
	}
	checks = append(checks, checkAccept)

	checkOneNo := func(s *base.State) bool {
		s3 := s.Nodes()["s3"].(*Server)
		return s3.proposer.Phase == Accept &&
			s3.proposer.ResponseCount == 1 &&
			s3.proposer.SuccessCount == 0
	}
	checks = append(checks, checkOneNo)

	checkTwoNos := func(s *base.State) bool {
		s3 := s.Nodes()["s3"].(*Server)
		return s3.proposer.Phase == Accept &&
			s3.proposer.ResponseCount == 2 &&
			s3.proposer.SuccessCount == 0
	}
	checks = append(checks, checkTwoNos)

	return checks
}

func NotTerminate3() []func(s *base.State) bool {
	checks := make([]func(s *base.State) bool, 0)

	checkAccept := func(s *base.State) bool {
		s1 := s.Nodes()["s1"].(*Server)
		return s1.proposer.Phase == Accept &&
			s1.proposer.ResponseCount == 0
	}
	checks = append(checks, checkAccept)

	checkOneNo := func(s *base.State) bool {
		s1 := s.Nodes()["s1"].(*Server)
		return s1.proposer.Phase == Accept &&
			s1.proposer.ResponseCount == 1 &&
			s1.proposer.SuccessCount == 0
	}
	checks = append(checks, checkOneNo)

	checkTwoNos := func(s *base.State) bool {
		s1 := s.Nodes()["s1"].(*Server)
		return s1.proposer.Phase == Accept &&
			s1.proposer.ResponseCount == 2 &&
			s1.proposer.SuccessCount == 0
	}
	checks = append(checks, checkTwoNos)

	return checks
}

func concurrentProposer1() []func(s *base.State) bool {
	checks := make([]func(s *base.State) bool, 0)

	checkS1Starts := func(s *base.State) bool {
		s1 := s.Nodes()["s1"].(*Server)
		s3 := s.Nodes()["s3"].(*Server)
		return s1.proposer.Phase == Propose && s3.proposer.SessionId == 0
	}
	checks = append(checks, checkS1Starts)

	checkAccept := func(s *base.State) bool {
		s1 := s.Nodes()["s1"].(*Server)
		return s1.proposer.Phase == Accept
	}
	checks = append(checks, checkAccept)

	checkOneNo := func(s *base.State) bool {
		s1 := s.Nodes()["s1"].(*Server)
		return s1.proposer.Phase == Accept &&
			s1.proposer.ResponseCount == 1 &&
			s1.proposer.SuccessCount == 0
	}
	checks = append(checks, checkOneNo)

	checkTwoNos := func(s *base.State) bool {
		s1 := s.Nodes()["s1"].(*Server)
		return s1.proposer.Phase == Accept &&
			s1.proposer.ResponseCount == 2 &&
			s1.proposer.SuccessCount == 0
	}
	checks = append(checks, checkTwoNos)

	checkS3Started := func(s *base.State) bool {
		s3 := s.Nodes()["s3"].(*Server)
		return s3.proposer.SessionId > 0
	}
	checks = append(checks, checkS3Started)

	return checks
}

func concurrentProposer2() []func(s *base.State) bool {
	checks := make([]func(s *base.State) bool, 0)

	checkAccept := func(s *base.State) bool {
		s3 := s.Nodes()["s3"].(*Server)
		return s3.proposer.Phase == Accept && s3.proposer.V == "v3"
	}
	checks = append(checks, checkAccept)

	checkOneYes := func(s *base.State) bool {
		s3 := s.Nodes()["s3"].(*Server)
		return s3.proposer.Phase == Accept &&
			s3.proposer.ResponseCount == 1 &&
			s3.proposer.SuccessCount == 1
	}
	checks = append(checks, checkOneYes)

	checkTwoYes := func(s *base.State) bool {
		s3 := s.Nodes()["s3"].(*Server)
		return s3.proposer.Phase == Accept &&
			s3.proposer.ResponseCount == 2 &&
			s3.proposer.SuccessCount == 2
	}
	checks = append(checks, checkTwoYes)

	checkThirdYes := func(s *base.State) bool {
		s3 := s.Nodes()["s3"].(*Server)
		return s3.proposer.Phase == Decide && s3.proposer.V == "v3"
	}
	checks = append(checks, checkThirdYes)

	checkOneLearned := func(s *base.State) bool {
		count := 0
		for _, node := range s.Nodes() {
			server := node.(*Server)
			if server.agreedValue == "v3" {
				count++
			}
		}
		return count == 1
	}
	checks = append(checks, checkOneLearned)

	checkTwoLearned := func(s *base.State) bool {
		count := 0
		for _, node := range s.Nodes() {
			server := node.(*Server)
			if server.agreedValue == "v3" {
				count++
			}
		}
		return count == 2
	}
	checks = append(checks, checkTwoLearned)

	return checks
}
