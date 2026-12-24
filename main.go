package main

import "bufio"
import "fmt"
import "os"
import "os/signal"
import "strconv"
import "strings"
import "shardkv/src/shardkv"
import "shardkv/model/paxos"

const help = "put <key> <value> | get <key> | cluster status | cluster add-group | node stop <id> | quit"

func run(c *shardkv.Cluster, ck *shardkv.Clerk, line string) (string, error) {
	args := strings.Fields(line)
	switch {
	case len(args) >= 3 && args[0] == "put":
		rest := strings.TrimSpace(line[len("put"):])
		value := strings.TrimSpace(rest[len(args[1]):])
		ck.Put(args[1], value)
		return "ok", nil
	case len(args) == 2 && args[0] == "get":
		value := ck.Get(args[1])
		if value == "" {
			return "(no key)", nil
		}
		return value, nil
	case line == "cluster status":
		return strings.TrimSuffix(c.Status(), "\n"), nil
	case line == "cluster add-group":
		if err := c.AddGroup(); err != nil {
			return "", err
		}
		return strings.TrimSuffix(c.Status(), "\n"), nil
	case len(args) == 3 && args[0] == "node" && args[1] == "stop":
		id, err := strconv.Atoi(args[2])
		if err != nil {
			return "", fmt.Errorf("use the node number from cluster status")
		}
		if err := c.Stop(id); err != nil {
			return "", err
		}
		return strings.TrimSuffix(c.Status(), "\n"), nil
	case line == "help":
		return help, nil
	}
	return "", fmt.Errorf("try: %s", help)
}

func demo(c *shardkv.Cluster) error {
	ck := c.Clerk()
	for _, line := range []string{
		"cluster status", "put name jack", "cluster add-group",
		"get name", "node stop 4", "get name", "put name jack shen", "get name",
	} {
		fmt.Println(">", line)
		result, err := run(c, ck, line)
		if err != nil {
			return err
		}
		fmt.Println(result)
	}
	return nil
}

func shell(c *shardkv.Cluster) error {
	ck := c.Clerk()
	fmt.Println(help)
	fmt.Print(c.Status())
	input := bufio.NewScanner(os.Stdin)
	lines := make(chan string)
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	defer signal.Stop(stop)
	go func() {
		defer close(lines)
		for input.Scan() {
			lines <- strings.TrimSpace(input.Text())
		}
	}()

	for {
		fmt.Print("> ")
		select {
		case <-stop:
			fmt.Println()
			return nil
		case line, ok := <-lines:
			if !ok || line == "quit" || line == "exit" {
				return input.Err()
			}
			if line == "" {
				continue
			}
			result, err := run(c, ck, line)
			if err != nil {
				fmt.Println(err)
			} else {
				fmt.Println(result)
			}
		}
	}
}

func start(args []string) error {
	cmd := strings.Join(args, " ")
	switch cmd {
	case "trace", "trace concurrent":
		return paxos.Trace(os.Stdout, false)
	case "trace partition":
		return paxos.Trace(os.Stdout, true)
	case "", "demo", "bench":
	default:
		return fmt.Errorf("usage: kv [demo | bench | trace [concurrent | partition]]")
	}
	c, err := shardkv.NewCluster()
	if err != nil {
		return err
	}
	defer c.Close()
	switch cmd {
	case "demo":
		return demo(c)
	case "bench":
		return bench(c)
	}
	return shell(c)
}

func main() {
	if err := start(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
