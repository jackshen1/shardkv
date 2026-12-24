package shardkv

import "testing"

func TestRetryAfterMove(t *testing.T) {
	c, err := NewCluster()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	ck := c.Clerk()
	ck.Put("name", "jack")
	args := PutArgs{Key: "name", Value: "a", DoHash: true, ID: nrand(), ClientID: nrand(), RequestNum: 1}
	var reply PutReply
	if !call(c.ports(1)[0], "ShardKV.Put", &args, &reply) || reply.Err != OK {
		t.Fatal("first put failed")
	}

	//say we never got the reply and the key moved
	if err := c.AddGroup(); err != nil {
		t.Fatal(err)
	}
	if err := c.Stop(4); err != nil {
		t.Fatal(err)
	}
	var retry PutReply
	if !call(c.ports(2)[1], "ShardKV.Put", &args, &retry) || retry.Err != OK || retry.PreviousValue != "jack" {
		t.Fatalf("retry got %+v", retry)
	}
	if value := ck.Get("name"); value != NextValue("jack", "a") {
		t.Fatalf("expected one update, got %q", value)
	}
}
