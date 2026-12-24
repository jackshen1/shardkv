package shardkv

import "fmt"
import "os"
import "strings"
import "time"
import "shardkv/src/shardmaster"

const nreplicas = 3

type Cluster struct {
	dir string
	smh []string
	sma []*shardmaster.ShardMaster
	sm  *shardmaster.Clerk
	sa  []*ShardKV
}

func NewCluster() (*Cluster, error) {
	dir, err := os.MkdirTemp("/tmp", "shardkv-")
	if err != nil {
		return nil, err
	}

	c := &Cluster{dir: dir}
	c.smh = c.ports(0)
	for i := range c.smh {
		c.sma = append(c.sma, shardmaster.StartServer(c.smh, i))
	}
	c.sm = shardmaster.MakeClerk(c.smh)
	if err := c.AddGroup(); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

func (c *Cluster) ports(gid int64) []string {
	servers := make([]string, nreplicas)
	for i := range servers {
		servers[i] = fmt.Sprintf("%s/%d-%d", c.dir, gid, i)
	}
	return servers
}

func (c *Cluster) Clerk() *Clerk {
	ck := MakeClerk(c.smh)
	ck.config = c.sm.Query(-1)
	return ck
}

func (c *Cluster) AddGroup() error {
	gid := int64(len(c.sa)/nreplicas + 1)
	servers := c.ports(gid)
	for i := range servers {
		c.sa = append(c.sa, StartServer(gid, c.smh, servers, i))
	}
	c.sm.Join(gid, servers)
	config := c.sm.Query(-1)

	//wait until the data actually gets there
	end := time.Now().Add(15 * time.Second)
	for _, kv := range c.sa {
		for !kv.dead.Load() {
			kv.mu.Lock()
			ready := kv.config.Num == config.Num && len(kv.pendingPulls) == 0
			kv.mu.Unlock()
			if ready {
				break
			}
			if time.Now().After(end) {
				return fmt.Errorf("group %d is still waiting for config %d", kv.gid, config.Num)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	return nil
}

func (c *Cluster) Stop(id int) error {
	if id < 1 || id > len(c.sa) {
		return fmt.Errorf("no node %d", id)
	}
	kv := c.sa[id-1]
	if kv.dead.Load() {
		return fmt.Errorf("node %d is already down", id)
	}
	//need two left or the next get will just wait
	for _, other := range c.sa {
		if other.gid == kv.gid && other.dead.Load() {
			return fmt.Errorf("group %d needs two nodes to keep going", kv.gid)
		}
	}
	kv.kill()
	return nil
}

func (c *Cluster) Status() string {
	config := c.sm.Query(-1)
	var result strings.Builder
	for i := 0; i < len(c.sa); i += nreplicas {
		gid := c.sa[i].gid
		var online, shards []int
		for j, kv := range c.sa[i : i+nreplicas] {
			if !kv.dead.Load() {
				online = append(online, i+j+1)
			}
		}
		for shard, owner := range config.Shards {
			if owner == gid {
				shards = append(shards, shard)
			}
		}
		fmt.Fprintf(&result, "group %d   %d/%d online %v   shards %v\n", gid, len(online), nreplicas, online, shards)
	}
	return result.String()
}

func (c *Cluster) Close() {
	for _, kv := range c.sa {
		kv.kill()
	}
	for _, kv := range c.sa {
		<-kv.stopped
	}
	for _, sm := range c.sma {
		sm.Kill()
	}
	os.RemoveAll(c.dir)
}
