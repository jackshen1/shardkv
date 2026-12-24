package shardkv
import "hash/fnv"

const (
  OK = "OK"
  ErrNoKey = "ErrNoKey"
  ErrWrongGroup = "ErrWrongGroup"
)
type Err string

type PutArgs struct {
  Key string
  Value string
  DoHash bool  // For PutHash
  ID         int64
  ClientID   int64
  RequestNum int64

}

type PutReply struct {
  Err Err
  PreviousValue string   // For PutHash
}

type GetArgs struct {
  Key string
  ID         int64
  ClientID   int64
  RequestNum int64
}

type GetReply struct {
  Err Err
  Value string
}

type PullShardArgs struct {
	Shard     int
	ConfigNum int
}

type PullShardReply struct {
	Ready            bool
	KVStore          map[string]string
	Results          map[int64]string
	ResultErrors     map[int64]Err
	LatestRequest    map[int64]int64
	LatestRequestNum map[int64]int64
}

func hash(s string) uint32 {
  h := fnv.New32a()
  h.Write([]byte(s))
  return h.Sum32()
}

