package main

import "testing"
import "strings"
import "shardkv/src/shardkv"
import "shardkv/model/paxos"

func TestCommands(t *testing.T) {
	c, err := shardkv.NewCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ck := c.Clerk()
	check := func(line, want string) {
		t.Helper()
		result, err := run(c, ck, line)
		if err != nil || !strings.Contains(result, want) {
			t.Fatalf("%s got %q, %v", line, result, err)
		}
	}
	check("get name", "(no key)")
	check("put name jack", "ok")
	check("node stop 1", "2/3 online [2 3]")
	check("cluster add-group", "shards [0 1 2 3 4]")
	check("node stop 4", "2/3 online [5 6]")
	check("get name", "jack")
	for _, line := range []string{"node stop 1", "node stop 2", "node stop 9", "put name"} {
		if _, err := run(c, ck, line); err == nil {
			t.Fatalf("%s should have failed", line)
		}
	}
	check("put name jack  shen", "ok")
	check("get name", "jack  shen")
}

func TestTraces(t *testing.T) {
	for _, partition := range []bool{false, true} {
		var result strings.Builder
		if err := paxos.Trace(&result, partition); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(result.String(), "reject") || !strings.HasSuffix(result.String(), "v3\n") {
			t.Fatal(result.String())
		}
	}
}
