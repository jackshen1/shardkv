# shardkv

a sharded key-value store in Go. each group of servers uses Paxos to agree on the order of reads, writes and shard transfers.

some of the code comes from assignments in my distributed systems class.

```sh
go build -o kv .
./kv demo   # move a shard and stop a server
./kv        # interactive cli
./kv trace  # step through a Paxos simulation
./kv bench  # run benchmarks
```
