package paxos

import "net"
import "errors"
import "net/rpc"
import "log"
import "os"
import "syscall"
import "sync"
import "sync/atomic"
import "fmt"
import "math/rand"
import "time"

type Paxos struct {
	mu         sync.Mutex
	l          net.Listener
	dead       atomic.Bool
	unreliable atomic.Bool
	rpcCount   atomic.Int64
	peers      []string
	me         int // index into peers[]

	promised map[int]int
	accepted map[int]AcceptedProposal
	decided  map[int]interface{}
	round    int
	maxSeq   int
	maxDone  map[int]int
	minSeq   int
}

type AcceptedProposal struct {
	Number int
	Value  interface{}
}

type PrepareReply struct {
	OK          bool
	HasAccepted bool
	Accepted    AcceptedProposal
	Done        int
	Promised    int
}

type PrepareRequest struct {
	LogNum int
	Number int
	PeerID int
	Done   int
}

type AcceptRequest struct {
	LogNum int
	Number int
	Value  interface{}
	PeerID int
	Done   int
}

type AcceptReply struct {
	OK   bool
	Done int
	Promised    int
}

func (px *Paxos) Prepare(args *PrepareRequest, reply *PrepareReply) error {
	px.mu.Lock()
	defer px.mu.Unlock()
	reply.Done = px.maxDone[px.me]

	if args.Done > px.maxDone[args.PeerID] {
		px.maxDone[args.PeerID] = args.Done
		px.forgetOldInstances()
	}

	if args.LogNum < px.minSeq {
		reply.OK = false
		return nil
	}

	if args.LogNum > px.maxSeq {
		px.maxSeq = args.LogNum
	}

	LogNum := args.LogNum
	Number := args.Number
	promised, exists := px.promised[LogNum]
	if !exists || Number > promised {
		px.promised[LogNum] = Number
		reply.OK = true
		accepted, exists := px.accepted[LogNum]
		if exists {
			reply.HasAccepted = true
			reply.Accepted = accepted
		} else {
			reply.HasAccepted = false
		}

	} else {
		reply.OK = false
		reply.Promised = promised
	}
	return nil
}

func (px *Paxos) Accept(args *AcceptRequest, reply *AcceptReply) error {
	px.mu.Lock()
	defer px.mu.Unlock()
	reply.Done = px.maxDone[px.me]

	if args.Done > px.maxDone[args.PeerID] {
		px.maxDone[args.PeerID] = args.Done
		px.forgetOldInstances()
	}

	if args.LogNum < px.minSeq {
		reply.OK = false
		return nil
	}

	if args.LogNum > px.maxSeq {
		px.maxSeq = args.LogNum
	}

	LogNum := args.LogNum
	Number := args.Number
	Value := args.Value

	promised, exists := px.promised[LogNum]
	if !exists || Number >= promised {
		px.promised[LogNum] = Number
		px.accepted[LogNum] = AcceptedProposal{Number: Number, Value: Value}
		reply.OK = true
	} else {
		reply.OK = false
    	reply.Promised = promised
	}
	return nil
}

type DecideRequest struct {
	LogNum int
	Value  interface{}
	PeerID int
	Done   int
}

type DecideReply struct {
	Done int
}

func (px *Paxos) Decide(args *DecideRequest, reply *DecideReply) error {
	px.mu.Lock()
	defer px.mu.Unlock()
	reply.Done = px.maxDone[px.me]

	if args.Done > px.maxDone[args.PeerID] {
		px.maxDone[args.PeerID] = args.Done
		px.forgetOldInstances()
	}

	if args.LogNum < px.minSeq {
		return nil
	}

	if args.LogNum > px.maxSeq {
		px.maxSeq = args.LogNum
	}

	px.decided[args.LogNum] = args.Value
	return nil
}

func call(srv string, name string, args interface{}, reply interface{}) bool {
	c, err := rpc.Dial("unix", srv)
	if err != nil {
		if !errors.Is(err, syscall.ENOENT) && !errors.Is(err, syscall.ECONNREFUSED) {
			fmt.Printf("paxos Dial() failed: %v\n", err)
		}
		return false
	}
	defer c.Close()

	err = c.Call(name, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}

func (px *Paxos) Start(seq int, v interface{}) {
	px.mu.Lock()
	if seq > px.maxSeq {
		px.maxSeq = seq
	}

	if seq < px.minSeq {
		px.mu.Unlock()
		return
	}

	px.mu.Unlock()
	go px.propose(seq, v)
}

func (px *Paxos) propose(seq int, v interface{}) {
	for {
		px.mu.Lock()
		_, decided := px.decided[seq]

		if px.dead.Load() {
			px.mu.Unlock()
			return
		}

		if seq < px.minSeq {
			px.mu.Unlock()
			return
		}

		if decided {
			px.mu.Unlock()
			return
		}

		px.round++
		n := px.round*len(px.peers) + px.me
		prepareRequest := PrepareRequest{LogNum: seq, Number: n, PeerID: px.me, Done: px.maxDone[px.me]}
		px.mu.Unlock()
		count := 0
		highest := -1
		value := v
		for i, peerAddress := range px.peers {
			var reply PrepareReply
			var ok bool
			if i == px.me {
				err := px.Prepare(&prepareRequest, &reply)
				ok = err == nil
			} else {
				ok = call(peerAddress, "Paxos.Prepare", &prepareRequest, &reply)
			}

			if ok {
				px.mu.Lock()
				if !reply.OK {
    				rejectedRound := reply.Promised / len(px.peers)
    				if rejectedRound > px.round {
       					px.round = rejectedRound
    				}
				}
				
				if reply.Done > px.maxDone[i] { 
					px.maxDone[i] = reply.Done
					px.forgetOldInstances()
				}
				px.mu.Unlock()
				if reply.OK {
					count += 1
					if reply.HasAccepted && reply.Accepted.Number > highest {
						value = reply.Accepted.Value
						highest = reply.Accepted.Number
					}
				}
			}

		}

		if count > len(px.peers)/2 {
			px.mu.Lock()
			acceptRequest := AcceptRequest{LogNum: seq, Number: n, Value: value, PeerID: px.me, Done: px.maxDone[px.me]}
			px.mu.Unlock()
			acceptCount := 0

			for i, peerAddress := range px.peers {
				var reply AcceptReply
				var ok bool
				if i == px.me {
					err := px.Accept(&acceptRequest, &reply)
					ok = err == nil
				} else {
					ok = call(peerAddress, "Paxos.Accept", &acceptRequest, &reply)
				}

				if ok {
					px.mu.Lock()
					if !reply.OK {
    					rejectedRound := reply.Promised / len(px.peers)
    					if rejectedRound > px.round {
       						px.round = rejectedRound
    					}
					}

					if reply.Done > px.maxDone[i] {
						px.maxDone[i] = reply.Done
						px.forgetOldInstances()
					}
					px.mu.Unlock()

					if reply.OK {
						acceptCount++
					}
				}
			}
			if acceptCount > len(px.peers)/2 {
				px.mu.Lock()
				decideRequest := DecideRequest{LogNum: seq, Value: value, PeerID: px.me, Done: px.maxDone[px.me]}
				px.mu.Unlock()
				for i, peerAddress := range px.peers {
					var reply DecideReply
					var ok bool

					if i == px.me {
						err := px.Decide(&decideRequest, &reply)
						ok = err == nil
					} else {
						ok = call(peerAddress, "Paxos.Decide", &decideRequest, &reply)
					}

					if ok {
						px.mu.Lock()
						if reply.Done > px.maxDone[i] {
							px.maxDone[i] = reply.Done
							px.forgetOldInstances()
						}
						px.mu.Unlock()
					}
				}
				return
			}
		}
		    time.Sleep(10 * time.Millisecond)
	}
}

func (px *Paxos) forgetOldInstances() {
	minDone := px.maxDone[px.me]
	for _, done := range px.maxDone {
		if done < minDone {
			minDone = done
		}
	}
	px.minSeq = minDone + 1

	for LogNum := range px.promised {
		if LogNum <= minDone {
			delete(px.promised, LogNum)
		}
	}

	for LogNum := range px.accepted {
		if LogNum <= minDone {
			delete(px.accepted, LogNum)
		}
	}

	for LogNum := range px.decided {
		if LogNum <= minDone {
			delete(px.decided, LogNum)
		}
	}
}

func (px *Paxos) Done(seq int) {
	px.mu.Lock()
	defer px.mu.Unlock()

	if seq > px.maxDone[px.me] {
		px.maxDone[px.me] = seq
		px.forgetOldInstances()
	}
}

func (px *Paxos) Max() int {
	px.mu.Lock()
	defer px.mu.Unlock()
	return px.maxSeq
}

func (px *Paxos) Min() int {
	px.mu.Lock()
	defer px.mu.Unlock()
	return px.minSeq
}

func (px *Paxos) Status(seq int) (bool, interface{}) {
	px.mu.Lock()
	defer px.mu.Unlock()

	if seq < px.minSeq {
		return false, nil
	}

	val, exists := px.decided[seq]
	if exists {
		return exists, val
	} else {
		return false, nil
	}
}

func (px *Paxos) Kill() {
	px.dead.Store(true)
	if px.l != nil {
		px.l.Close()
	}
}

func Make(peers []string, me int, rpcs *rpc.Server) *Paxos {
	px := &Paxos{}
	px.peers = peers
	px.me = me

	px.promised = make(map[int]int)
	px.accepted = make(map[int]AcceptedProposal)
	px.decided = make(map[int]interface{})
	px.maxSeq = -1
	px.minSeq = 0

	px.maxDone = make(map[int]int)
	for i := range peers {
		px.maxDone[i] = -1
	}

	if rpcs != nil {
		// caller will create socket &c
		rpcs.Register(px)
	} else {
		rpcs = rpc.NewServer()
		rpcs.Register(px)

		// prepare to receive connections from clients.
		// change "unix" to "tcp" to use over a network.
		os.Remove(peers[me]) // only needed for "unix"
		l, e := net.Listen("unix", peers[me])
		if e != nil {
			log.Fatal("listen error: ", e)
		}
		px.l = l

		// create a thread to accept RPC connections
		go func() {
			for !px.dead.Load() {
				conn, err := px.l.Accept()
				if err == nil && !px.dead.Load() {
					if px.unreliable.Load() && (rand.Int63()%1000) < 100 {
						// discard the request.
						conn.Close()
					} else if px.unreliable.Load() && (rand.Int63()%1000) < 200 {
						// process the request but force discard of reply.
						c1 := conn.(*net.UnixConn)
						f, _ := c1.File()
						err := syscall.Shutdown(int(f.Fd()), syscall.SHUT_WR)
						f.Close()
						if err != nil {
							fmt.Printf("shutdown: %v\n", err)
						}
						px.rpcCount.Add(1)
						go rpcs.ServeConn(conn)
					} else {
						px.rpcCount.Add(1)
						go rpcs.ServeConn(conn)
					}
				} else if err == nil {
					conn.Close()
				}
				if err != nil && !px.dead.Load() {
					fmt.Printf("Paxos(%v) accept: %v\n", me, err.Error())
				}
			}
		}()
	}

	return px
}
