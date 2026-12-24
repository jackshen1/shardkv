package shardmaster

import "net"
import "fmt"
import "net/rpc"
import "log"
import "shardkv/src/paxos"
import "sync"
import "sync/atomic"
import "os"
import "syscall"
import "encoding/gob"
import "math/rand"
import crand "crypto/rand"
import "math/big"
import "time"

type ShardMaster struct {
	mu         sync.Mutex
	l          net.Listener
	me         int
	dead       atomic.Bool // for testing
	unreliable bool // for testing
	px         *paxos.Paxos

	configs []Config // indexed by config num

	next int
}

type Op struct {
	Type      string // join, leave, move, or query
	ID        int64
	GID       int64    // only for join, leave, and move
	Servers   []string // only for join
	Shard     int      // only for move
	ConfigNum int      // only for query
}

func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := crand.Int(crand.Reader, max)
	return bigx.Int64()
}

// moves shard from group with the most to the group with the least until balanced.
func redistribute(temp *Config) {
	if len(temp.Groups) < 2 {
		return
	}

	currentCount := make(map[int64]int)
	for currentID := range temp.Groups {
		currentCount[currentID] = 0
	}
	for _, currentID := range temp.Shards {
		currentCount[currentID]++
	}

	for {
		fewest := NShards + 1
		most := -1
		var fewestGroup, mostGroup int64

		for currentID, count := range currentCount {
			if count < fewest ||
				(count == fewest && currentID < fewestGroup) {
				fewest = count
				fewestGroup = currentID
			}

			if count > most ||
				(count == most && currentID < mostGroup) {
				most = count
				mostGroup = currentID
			}
		}

		if most-fewest <= 1 {
			break
		}

		toMove := -1
		for currentShard, currentID := range temp.Shards {
			if currentID == mostGroup {
				toMove = currentShard
				break
			}
		}

		temp.Shards[toMove] = fewestGroup
		currentCount[mostGroup]--
		currentCount[fewestGroup]++
	}
}

func (sm *ShardMaster) Join(args *JoinArgs, reply *JoinReply) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	todo := Op{Type: "join", ID: nrand(), GID: args.GID, Servers: args.Servers}

	for {
		if sm.dead.Load() {
			return fmt.Errorf("server stopped")
		}

		// check next
		full, val := sm.px.Status(sm.next)
		if full {
			//do what it says
			op := val.(Op)
			//check if already done
			switch op.Type {
			case "move":
				prev := sm.configs[len(sm.configs)-1]
				next := prev
				next.Groups = make(map[int64][]string)
				for id, servers := range prev.Groups {
					next.Groups[id] = append([]string(nil), servers...)
				}
				next.Num++
				next.Shards[op.Shard] = op.GID
				sm.configs = append(sm.configs, next)

			case "join":
				// add new group then redistribute
				prev := sm.configs[len(sm.configs)-1]
				temp := prev
				temp.Num++

				temp.Groups = make(map[int64][]string)
				for id, servers := range prev.Groups {
					temp.Groups[id] = append([]string(nil), servers...)
				}

				temp.Groups[op.GID] = append([]string(nil), op.Servers...)

				if len(prev.Groups) == 0 {
					for currentShard := range temp.Shards {
						temp.Shards[currentShard] = op.GID
					}
				}

				redistribute(&temp)
				sm.configs = append(sm.configs, temp)

			case "leave":
				// give the shards from the leaving group then redistribute
				prev := sm.configs[len(sm.configs)-1]
				temp := prev
				temp.Num++

				temp.Groups = make(map[int64][]string)
				for id, servers := range prev.Groups {
					temp.Groups[id] = append([]string(nil), servers...)
				}

				leavingID := op.GID
				delete(temp.Groups, leavingID)

				if len(temp.Groups) == 0 {
					for currentShard := range temp.Shards {
						temp.Shards[currentShard] = 0
					}
				} else {
					leftover := []int{}
					currentCount := make(map[int64]int)

					for currentID := range temp.Groups {
						currentCount[currentID] = 0
					}

					for currentShard, currentID := range temp.Shards {
						if currentID == leavingID {
							leftover = append(leftover, currentShard)
						} else {
							currentCount[currentID]++
						}
					}

					for _, currentShard := range leftover {
						fewest := NShards + 1
						var smallest int64

						for currentID, count := range currentCount {
							if count < fewest ||
								(count == fewest && currentID < smallest) {
								fewest = count
								smallest = currentID
							}
						}

						temp.Shards[currentShard] = smallest
						currentCount[smallest]++
					}

					redistribute(&temp)
				}

				sm.configs = append(sm.configs, temp)
			case "query":
			}

			sm.px.Done(sm.next)
			sm.next++

			if op.ID == todo.ID {
				return nil
			}
		} else {
			// try this slot
			sm.px.Start(sm.next, todo)
			to := 10 * time.Millisecond
			for {
				if sm.dead.Load() {
					return fmt.Errorf("server stopped")
				}
				full, _ := sm.px.Status(sm.next)
				if full {
					break
				}
				time.Sleep(to)
				if to < 10*time.Second {
					to *= 2
				}
			}
			continue
		}
	}
}

func (sm *ShardMaster) Leave(args *LeaveArgs, reply *LeaveReply) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	todo := Op{Type: "leave", ID: nrand(), GID: args.GID}

	for {
		if sm.dead.Load() {
			return fmt.Errorf("server stopped")
		}

		// check next
		full, val := sm.px.Status(sm.next)
		if full {
			//do what it says
			op := val.(Op)
			//check if already done
			switch op.Type {
			case "move":
				prev := sm.configs[len(sm.configs)-1]
				next := prev
				next.Groups = make(map[int64][]string)
				for id, servers := range prev.Groups {
					next.Groups[id] = append([]string(nil), servers...)
				}
				next.Num++
				next.Shards[op.Shard] = op.GID
				sm.configs = append(sm.configs, next)

			case "join":
				// add new group then redistribute
				prev := sm.configs[len(sm.configs)-1]
				temp := prev
				temp.Num++

				temp.Groups = make(map[int64][]string)
				for id, servers := range prev.Groups {
					temp.Groups[id] = append([]string(nil), servers...)
				}

				temp.Groups[op.GID] = append([]string(nil), op.Servers...)

				if len(prev.Groups) == 0 {
					for currentShard := range temp.Shards {
						temp.Shards[currentShard] = op.GID
					}
				}

				redistribute(&temp)
				sm.configs = append(sm.configs, temp)

			case "leave":
				// give the shards from the leaving group then redistribute
				prev := sm.configs[len(sm.configs)-1]
				temp := prev
				temp.Num++

				temp.Groups = make(map[int64][]string)
				for id, servers := range prev.Groups {
					temp.Groups[id] = append([]string(nil), servers...)
				}

				leavingID := op.GID
				delete(temp.Groups, leavingID)

				if len(temp.Groups) == 0 {
					for currentShard := range temp.Shards {
						temp.Shards[currentShard] = 0
					}
				} else {
					leftover := []int{}
					currentCount := make(map[int64]int)

					for currentID := range temp.Groups {
						currentCount[currentID] = 0
					}

					for currentShard, currentID := range temp.Shards {
						if currentID == leavingID {
							leftover = append(leftover, currentShard)
						} else {
							currentCount[currentID]++
						}
					}

					for _, currentShard := range leftover {
						fewest := NShards + 1
						var smallest int64

						for currentID, count := range currentCount {
							if count < fewest ||
								(count == fewest && currentID < smallest) {
								fewest = count
								smallest = currentID
							}
						}

						temp.Shards[currentShard] = smallest
						currentCount[smallest]++
					}

					redistribute(&temp)
				}

				sm.configs = append(sm.configs, temp)
			case "query":
			}

			sm.px.Done(sm.next)
			sm.next++

			if op.ID == todo.ID {
				return nil
			}
		} else {
			// try this slot
			sm.px.Start(sm.next, todo)
			to := 10 * time.Millisecond
			for {
				if sm.dead.Load() {
					return fmt.Errorf("server stopped")
				}
				full, _ := sm.px.Status(sm.next)
				if full {
					break
				}
				time.Sleep(to)
				if to < 10*time.Second {
					to *= 2
				}
			}
			continue
		}
	}
}

func (sm *ShardMaster) Move(args *MoveArgs, reply *MoveReply) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	todo := Op{Type: "move", ID: nrand(), GID: args.GID, Shard: args.Shard}

	for {
		if sm.dead.Load() {
			return fmt.Errorf("server stopped")
		}

		// check next
		full, val := sm.px.Status(sm.next)
		if full {
			//do what it says
			op := val.(Op)
			//check if already done
			switch op.Type {
			case "move":
				prev := sm.configs[len(sm.configs)-1]
				next := prev
				next.Groups = make(map[int64][]string)
				for id, servers := range prev.Groups {
					next.Groups[id] = append([]string(nil), servers...)
				}
				next.Num++
				next.Shards[op.Shard] = op.GID
				sm.configs = append(sm.configs, next)

			case "join":
				// add new group then redistribute
				prev := sm.configs[len(sm.configs)-1]
				temp := prev
				temp.Num++

				temp.Groups = make(map[int64][]string)
				for id, servers := range prev.Groups {
					temp.Groups[id] = append([]string(nil), servers...)
				}

				temp.Groups[op.GID] = append([]string(nil), op.Servers...)

				if len(prev.Groups) == 0 {
					for currentShard := range temp.Shards {
						temp.Shards[currentShard] = op.GID
					}
				}

				redistribute(&temp)
				sm.configs = append(sm.configs, temp)

			case "leave":
				// give the shards from the leaving group then redistribute
				prev := sm.configs[len(sm.configs)-1]
				temp := prev
				temp.Num++

				temp.Groups = make(map[int64][]string)
				for id, servers := range prev.Groups {
					temp.Groups[id] = append([]string(nil), servers...)
				}

				leavingID := op.GID
				delete(temp.Groups, leavingID)

				if len(temp.Groups) == 0 {
					for currentShard := range temp.Shards {
						temp.Shards[currentShard] = 0
					}
				} else {
					leftover := []int{}
					currentCount := make(map[int64]int)

					for currentID := range temp.Groups {
						currentCount[currentID] = 0
					}

					for currentShard, currentID := range temp.Shards {
						if currentID == leavingID {
							leftover = append(leftover, currentShard)
						} else {
							currentCount[currentID]++
						}
					}

					for _, currentShard := range leftover {
						fewest := NShards + 1
						var smallest int64

						for currentID, count := range currentCount {
							if count < fewest ||
								(count == fewest && currentID < smallest) {
								fewest = count
								smallest = currentID
							}
						}

						temp.Shards[currentShard] = smallest
						currentCount[smallest]++
					}

					redistribute(&temp)
				}

				sm.configs = append(sm.configs, temp)
			case "query":
			}

			sm.px.Done(sm.next)
			sm.next++

			if op.ID == todo.ID {
				return nil
			}
		} else {
			// try this slot
			sm.px.Start(sm.next, todo)
			to := 10 * time.Millisecond
			for {
				if sm.dead.Load() {
					return fmt.Errorf("server stopped")
				}
				full, _ := sm.px.Status(sm.next)
				if full {
					break
				}
				time.Sleep(to)
				if to < 10*time.Second {
					to *= 2
				}
			}
			continue
		}
	}
}

func (sm *ShardMaster) Query(args *QueryArgs, reply *QueryReply) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	todo := Op{Type: "query", ID: nrand(), ConfigNum: args.Num}

	for {
		if sm.dead.Load() {
			return fmt.Errorf("server stopped")
		}

		// check next
		full, val := sm.px.Status(sm.next)
		if full {
			//do what it says
			op := val.(Op)
			//check if already done
			switch op.Type {
			case "move":
				prev := sm.configs[len(sm.configs)-1]
				next := prev
				next.Groups = make(map[int64][]string)
				for id, servers := range prev.Groups {
					next.Groups[id] = append([]string(nil), servers...)
				}
				next.Num++
				next.Shards[op.Shard] = op.GID
				sm.configs = append(sm.configs, next)

			case "join":
				// add new group then redistribute
				prev := sm.configs[len(sm.configs)-1]
				temp := prev
				temp.Num++

				temp.Groups = make(map[int64][]string)
				for id, servers := range prev.Groups {
					temp.Groups[id] = append([]string(nil), servers...)
				}

				temp.Groups[op.GID] = append([]string(nil), op.Servers...)

				if len(prev.Groups) == 0 {
					for currentShard := range temp.Shards {
						temp.Shards[currentShard] = op.GID
					}
				}

				redistribute(&temp)
				sm.configs = append(sm.configs, temp)

			case "leave":
				// give the shards from the leaving group then redistribute
				prev := sm.configs[len(sm.configs)-1]
				temp := prev
				temp.Num++

				temp.Groups = make(map[int64][]string)
				for id, servers := range prev.Groups {
					temp.Groups[id] = append([]string(nil), servers...)
				}

				leavingID := op.GID
				delete(temp.Groups, leavingID)

				if len(temp.Groups) == 0 {
					for currentShard := range temp.Shards {
						temp.Shards[currentShard] = 0
					}
				} else {
					leftover := []int{}
					currentCount := make(map[int64]int)

					for currentID := range temp.Groups {
						currentCount[currentID] = 0
					}

					for currentShard, currentID := range temp.Shards {
						if currentID == leavingID {
							leftover = append(leftover, currentShard)
						} else {
							currentCount[currentID]++
						}
					}

					for _, currentShard := range leftover {
						fewest := NShards + 1
						var smallest int64

						for currentID, count := range currentCount {
							if count < fewest ||
								(count == fewest && currentID < smallest) {
								fewest = count
								smallest = currentID
							}
						}

						temp.Shards[currentShard] = smallest
						currentCount[smallest]++
					}

					redistribute(&temp)
				}

				sm.configs = append(sm.configs, temp)
			case "query":
			}

			sm.px.Done(sm.next)
			sm.next++

			if op.ID == todo.ID {
				if op.ConfigNum == -1 || op.ConfigNum >= len(sm.configs) {
					reply.Config = sm.configs[len(sm.configs)-1]
				} else {
					reply.Config = sm.configs[op.ConfigNum]
				}
				return nil
			}

		} else {
			// try this slot
			sm.px.Start(sm.next, todo)
			to := 10 * time.Millisecond
			for {
				if sm.dead.Load() {
					return fmt.Errorf("server stopped")
				}
				full, _ := sm.px.Status(sm.next)
				if full {
					break
				}
				time.Sleep(to)
				if to < 10*time.Second {
					to *= 2
				}
			}
			continue
		}
	}
}

func (sm *ShardMaster) Kill() {
	sm.dead.Store(true)
	sm.l.Close()
	sm.px.Kill()
}

func StartServer(servers []string, me int) *ShardMaster {
	gob.Register(Op{})

	sm := new(ShardMaster)
	sm.me = me

	sm.configs = make([]Config, 1)
	sm.configs[0].Groups = map[int64][]string{}

	rpcs := rpc.NewServer()
	rpcs.Register(sm)

	sm.px = paxos.Make(servers, me, rpcs)

	os.Remove(servers[me])
	l, e := net.Listen("unix", servers[me])
	if e != nil {
		log.Fatal("listen error: ", e)
	}
	sm.l = l

	go func() {
		for !sm.dead.Load() {
			conn, err := sm.l.Accept()
			if err == nil && !sm.dead.Load() {
				if sm.unreliable && (rand.Int63()%1000) < 100 {
					// discard the request.
					conn.Close()
				} else if sm.unreliable && (rand.Int63()%1000) < 200 {
					// process the request but force discard of reply.
					c1 := conn.(*net.UnixConn)
					f, _ := c1.File()
					err := syscall.Shutdown(int(f.Fd()), syscall.SHUT_WR)
					f.Close()
					if err != nil {
						fmt.Printf("shutdown: %v\n", err)
					}
					go rpcs.ServeConn(conn)
				} else {
					go rpcs.ServeConn(conn)
				}
			} else if err == nil {
				conn.Close()
			}
			if err != nil && !sm.dead.Load() {
				fmt.Printf("ShardMaster(%v) accept: %v\n", me, err.Error())
				sm.Kill()
			}
		}
	}()

	return sm
}
