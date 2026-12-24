package main

import "fmt"
import "sort"
import "time"
import "shardkv/src/shardkv"

func measure(c *shardkv.Cluster, groups, clients int, down bool) error {
	const n = 120
	cks := make([]*shardkv.Clerk, clients)
	for i := range cks {
		cks[i] = c.Clerk()
	}

	//use all 10 shards. the first byte decides where a key goes
	keys := make([]string, n)
	values := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%d-key-%d", i%10, i)
		values[i] = fmt.Sprintf("%d-%d-%t-%d", groups, clients, down, i)
	}

	var puts, gets [n]time.Duration
	done := make(chan bool, clients)
	start := time.Now()
	for j, ck := range cks {
		go func(j int, ck *shardkv.Clerk) {
			for i := j; i < n; i += clients {
				before := time.Now()
				ck.Put(keys[i], values[i])
				puts[i] = time.Since(before)

				before = time.Now()
				value := ck.Get(keys[i])
				gets[i] = time.Since(before)
				if value != values[i] {
					done <- false
					return
				}
			}
			done <- true
		}(j, ck)
	}
	ok := true
	for range cks {
		if !<-done {
			ok = false
		}
	}
	elapsed := time.Since(start)
	if !ok {
		return fmt.Errorf("read back the wrong value")
	}
	sort.Slice(puts[:], func(i, j int) bool { return puts[i] < puts[j] })
	sort.Slice(gets[:], func(i, j int) bool { return gets[i] < gets[j] })
	fmt.Printf("%6d %8d %6t %8.1f", groups, clients, down, 2*n/elapsed.Seconds())
	for _, times := range [][]time.Duration{puts[:], gets[:]} {
		fmt.Printf(" %9.2f %9.2f", times[n/2-1].Seconds()*1000, times[n*95/100-1].Seconds()*1000)
	}
	fmt.Println()
	return nil
}

func bench(c *shardkv.Cluster) error {
	fmt.Println("120 puts and 120 gets per row, latency in ms. down = node 1 stopped")
	fmt.Println("groups  clients   down    ops/s   put p50   put p95   get p50   get p95")
	for groups := 1; groups <= 3; groups++ {
		if groups > 1 {
			if err := c.AddGroup(); err != nil {
				return err
			}
		}
		for _, clients := range []int{1, 6} {
			if err := measure(c, groups, clients, false); err != nil {
				return err
			}
		}
	}
	if err := c.Stop(1); err != nil {
		return err
	}
	return measure(c, 3, 6, true)
}
