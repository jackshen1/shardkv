package shardkv

import "net"
import "fmt"
import "net/rpc"
import "log"
import "time"
import "shardkv/src/paxos"
import "sync"
import "sync/atomic"
import "os"
import "syscall"
import "encoding/gob"
import "math/rand"
import "shardkv/src/shardmaster"
import "strconv"

const Debug = 0

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug > 0 {
		log.Printf(format, a...)
	}
	return
}

type Op struct {
	OperationName string 
	Value         string
	Key           string
	ID            int64
	ClientID      int64
	RequestNum    int64
	Config        shardmaster.Config 
	Handoff       PullShardArgs
	Info          PullShardReply
}

type ShardKV struct {
	mu         sync.Mutex
	l          net.Listener
	me         int
	dead       atomic.Bool
	stopped    chan struct{}
	unreliable atomic.Bool // for testing
	sm         *shardmaster.Clerk
	px         *paxos.Paxos

	gid int64 // my replica group ID

	kvStore          map[string]string
	next             int
	results          map[int64]string
	resultErrors     map[int64]Err
	latestRequest    map[int64]int64
	latestRequestNum map[int64]int64
	valid            [shardmaster.NShards]bool //is this group ready to serve the shard
	config           shardmaster.Config 
	pendingPulls     map[int]pendingPull //waiting for data
	handoffs         map[PullShardArgs]PullShardReply //snapshots getting sent out
}

type pendingPull struct {
	configNum int
	servers   []string
}

func (kv *ShardKV) PullShard(args *PullShardArgs, reply *PullShardReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	handoff, exists := kv.handoffs[*args]
	if exists {
		*reply = handoff
	}
	return nil
}

//do operations in order until it reaches the "todo"
func (kv *ShardKV) doOp(todo Op) (Err, error) {
	for {
		if kv.dead.Load() {
			return "", fmt.Errorf("server stopped")
		}

		full, val := kv.px.Status(kv.next)
		if full {
			//do what is here if it's not the todo
			op := val.(Op)
			wrongGroup := false
			//check if already done
			
      //new assignment, see what's new and what's lost
      if op.OperationName == "Reconfigure" {
        if op.Config.Num == kv.config.Num+1 {
					for shard, oldOwner := range kv.config.Shards {
						newOwner := op.Config.Shards[shard]
						if oldOwner == kv.gid && newOwner != kv.gid {
							handoffKey := PullShardArgs{Shard: shard, ConfigNum: op.Config.Num}
							reply := PullShardReply{Ready: true, KVStore: make(map[string]string), Results: make(map[int64]string), ResultErrors: make(map[int64]Err), LatestRequest: make(map[int64]int64), LatestRequestNum: make(map[int64]int64)}
							for key, value := range kv.kvStore {
								if key2shard(key) == shard {
									reply.KVStore[key] = value
								}
							}
							for requestID, result := range kv.results {
								reply.Results[requestID] = result
							}
							for requestID, resultErr := range kv.resultErrors {
								reply.ResultErrors[requestID] = resultErr
							}
							for clientID, requestID := range kv.latestRequest {
								reply.LatestRequest[clientID] = requestID
							}
							for clientID, requestNum := range kv.latestRequestNum {
								reply.LatestRequestNum[clientID] = requestNum
							}
							kv.handoffs[handoffKey] = reply
							kv.valid[shard] = false
						} else if oldOwner != kv.gid && newOwner == kv.gid {
							if oldOwner == 0 {
								kv.valid[shard] = true
							} else {
								kv.valid[shard] = false
								kv.pendingPulls[shard] = pendingPull{configNum: op.Config.Num, servers: kv.config.Groups[oldOwner]}
							}
						}
					}
					kv.config = op.Config
				}

			} else if op.OperationName == "InstallShard" {
				//install data for this shard
				pull, exists := kv.pendingPulls[op.Handoff.Shard]
				if exists && pull.configNum == op.Handoff.ConfigNum {
					
          //copy over the kv
          for key, value := range op.Info.KVStore {
						kv.kvStore[key] = value
					}

          //copy over all the history
					for clientID, requestNum := range op.Info.LatestRequestNum {
						latest, seen := kv.latestRequestNum[clientID]
						if !seen || requestNum > latest {
							if seen {
								previousRequest := kv.latestRequest[clientID]
								delete(kv.results, previousRequest)
								delete(kv.resultErrors, previousRequest)
							}

							requestID := op.Info.LatestRequest[clientID]
							kv.latestRequestNum[clientID] = requestNum
							kv.latestRequest[clientID] = requestID
							kv.results[requestID] = op.Info.Results[requestID]
							if resultErr, exists := op.Info.ResultErrors[requestID]; exists {
								kv.resultErrors[requestID] = resultErr
							}
						}
					}
					kv.valid[op.Handoff.Shard] = true
					delete(kv.pendingPulls, op.Handoff.Shard)
				}
			} else {
				wrongGroup = !kv.valid[key2shard(op.Key)]
				latest, seen := kv.latestRequestNum[op.ClientID]
				if !wrongGroup && (!seen || op.RequestNum > latest) {
					switch op.OperationName {
					case "Put":
						kv.kvStore[op.Key] = op.Value
						kv.results[op.ID] = ""
					case "Get":
						value, exists := kv.kvStore[op.Key]
						kv.results[op.ID] = value
						if exists {
							kv.resultErrors[op.ID] = OK
						} else {
							kv.resultErrors[op.ID] = ErrNoKey
						}
					case "PutHash":
						previous := kv.kvStore[op.Key]
						kv.results[op.ID] = previous
						kv.kvStore[op.Key] = strconv.FormatUint(uint64(hash(previous+op.Value)), 10)
					}
					previousRequest, exists := kv.latestRequest[op.ClientID]
					if exists {
						delete(kv.results, previousRequest)
						delete(kv.resultErrors, previousRequest)
					}
					kv.latestRequest[op.ClientID] = op.ID
					kv.latestRequestNum[op.ClientID] = op.RequestNum
				}
			}

			kv.px.Done(kv.next)
			kv.next++

			if op.ID == todo.ID {
				if wrongGroup {
					return ErrWrongGroup, nil
				}
				if op.OperationName == "Get" {
					return kv.resultErrors[op.ID], nil
				}
				return OK, nil
			}
		} else {
			kv.px.Start(kv.next, todo)
			to := 10 * time.Millisecond
			for {
				if kv.dead.Load() {
					return "", fmt.Errorf("server stopped")
				}
				full, _ := kv.px.Status(kv.next)
				if full {
					break
				}
				time.Sleep(to)
				if to < 80*time.Millisecond {
					to *= 2
				}
			}
			continue
		}
	}
}

func (kv *ShardKV) Get(args *GetArgs, reply *GetReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	todo := Op{OperationName: "Get", Key: args.Key, ID: args.ID, ClientID: args.ClientID, RequestNum: args.RequestNum}

	status, err := kv.doOp(todo)
	if err != nil {
		return err
	}

	reply.Err = status
	if status == OK {
		reply.Value = kv.results[todo.ID]
	}
	return nil
}

func (kv *ShardKV) Put(args *PutArgs, reply *PutReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	todo := Op{OperationName: "Put", Key: args.Key, Value: args.Value, ID: args.ID, ClientID: args.ClientID, RequestNum: args.RequestNum}
	if args.DoHash {
		todo.OperationName = "PutHash"
	}

	status, err := kv.doOp(todo)
	if err != nil {
		return err
	}

	reply.Err = status
	if status == OK {
		reply.PreviousValue = kv.results[todo.ID]
	}
	return nil
}

// periodically see if there's new config, and if so reconfigure
func (kv *ShardKV) tick() {
	kv.mu.Lock()
	nextNum := kv.config.Num + 1
	kv.mu.Unlock()

	config := kv.sm.Query(nextNum)

	kv.mu.Lock()
	if config.Num == nextNum && kv.config.Num+1 == nextNum && len(kv.pendingPulls) == 0 {
		todo := Op{OperationName: "Reconfigure", Config: config, ID: nrand()}
		kv.doOp(todo)
	}

	//copy pending work
	pending := make(map[int]pendingPull, len(kv.pendingPulls))
	for shard, pull := range kv.pendingPulls {
		pending[shard] = pull
	}
	kv.mu.Unlock()

	//for all pending pulls, try to pull data from every server in group
	for shard, pull := range pending {
		args := PullShardArgs{Shard: shard, ConfigNum: pull.configNum}

		for _, srv := range pull.servers {
			var reply PullShardReply
			ok := call(srv, "ShardKV.PullShard", &args, &reply)
			if !ok || !reply.Ready {
				continue
			}

			// propose installshard with data you get
			todo := Op{OperationName: "InstallShard", ID: nrand(), Handoff: args, Info: reply}
			kv.mu.Lock()
			kv.doOp(todo)
			kv.mu.Unlock()

			break
		}
	}
}

// tell the server to shut itself down.
func (kv *ShardKV) kill() {
	kv.dead.Store(true)
	kv.l.Close()
	kv.px.Kill()
}

func StartServer(gid int64, shardmasters []string,
	servers []string, me int) *ShardKV {
	gob.Register(Op{})

	kv := new(ShardKV)
	kv.stopped = make(chan struct{})
	kv.me = me
	kv.gid = gid
	kv.sm = shardmaster.MakeClerk(shardmasters)

	kv.kvStore = make(map[string]string)
	kv.results = make(map[int64]string)
	kv.resultErrors = make(map[int64]Err)
	kv.latestRequest = make(map[int64]int64)
	kv.latestRequestNum = make(map[int64]int64)
	kv.pendingPulls = make(map[int]pendingPull)
	kv.handoffs = make(map[PullShardArgs]PullShardReply)

	rpcs := rpc.NewServer()
	rpcs.Register(kv)

	kv.px = paxos.Make(servers, me, rpcs)

	os.Remove(servers[me])
	l, e := net.Listen("unix", servers[me])
	if e != nil {
		log.Fatal("listen error: ", e)
	}
	kv.l = l

	go func() {
		for !kv.dead.Load() {
			conn, err := kv.l.Accept()
			if err == nil && !kv.dead.Load() {
				if kv.unreliable.Load() && (rand.Int63()%1000) < 100 {
					// discard the request.
					conn.Close()
				} else if kv.unreliable.Load() && (rand.Int63()%1000) < 200 {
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
			if err != nil && !kv.dead.Load() {
				fmt.Printf("ShardKV(%v) accept: %v\n", me, err.Error())
				kv.kill()
			}
		}
	}()

	go func() {
		defer close(kv.stopped)
		for !kv.dead.Load() {
			kv.tick()
			time.Sleep(250 * time.Millisecond)
		}
	}()

	return kv
}
