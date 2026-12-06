// Command quepaxactl is the command-line client and admin tool for the
// QuePaxa key-value store.
//
//	quepaxactl [--endpoints http://h1:8001,http://h2:8001] <command> [args]
//
// Commands:
//
//	put KEY VALUE
//	get [--serializable] KEY
//	del KEY
//	cas KEY EXPECTED NEW          (EXPECTED "-" means the key must be absent)
//	status                        (status of every endpoint)
//	members
//	member add-learner ID PEER-ADDR
//	member promote [--force] ID
//	member remove [--wait] ID     (--wait blocks until safe to decommission)
//	member safe ID
//	failpoint set ENDPOINT NAME SPEC
//	failpoint clear ENDPOINT NAME
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/zachaller/quepaxa-go/client"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "quepaxactl:", err)
		os.Exit(1)
	}
}

func printJSON(v any) {
	b, _ := json.MarshalIndent(v, "", "  ")
	fmt.Println(string(b))
}

func run(args []string) error {
	fs := flag.NewFlagSet("quepaxactl", flag.ContinueOnError)
	endpoints := fs.String("endpoints", "http://127.0.0.1:8001", "comma-separated client URLs")
	timeout := fs.Duration("timeout", 30*time.Second, "overall timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	args = fs.Args()
	if len(args) == 0 {
		fs.Usage()
		return errors.New("no command")
	}
	eps := strings.Split(*endpoints, ",")
	c, err := client.New(client.Config{Endpoints: eps})
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	need := func(n int) error {
		if len(args) != n {
			return fmt.Errorf("%s: want %d arguments", args[0], n-1)
		}
		return nil
	}
	parseID := func(s string) (uint64, error) {
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil || v == 0 {
			return 0, fmt.Errorf("bad replica id %q", s)
		}
		return v, nil
	}
	switch args[0] {
	case "put":
		if err := need(3); err != nil {
			return err
		}
		r, err := c.Put(ctx, args[1], []byte(args[2]))
		if err != nil {
			return err
		}
		fmt.Printf("OK revision=%d\n", r.Revision)
	case "get":
		gfs := flag.NewFlagSet("get", flag.ContinueOnError)
		ser := gfs.Bool("serializable", false, "read local state of one replica")
		if err := gfs.Parse(args[1:]); err != nil {
			return err
		}
		if gfs.NArg() != 1 {
			return errors.New("get: want KEY")
		}
		var r client.Response
		if *ser {
			r, err = c.GetSerializable(ctx, gfs.Arg(0))
		} else {
			r, err = c.Get(ctx, gfs.Arg(0))
		}
		if err != nil {
			return err
		}
		if !r.Found {
			return errors.New("not found")
		}
		fmt.Println(string(r.Value))
	case "del":
		if err := need(2); err != nil {
			return err
		}
		r, err := c.Delete(ctx, args[1])
		if err != nil {
			return err
		}
		fmt.Printf("OK found=%v revision=%d\n", r.Found, r.Revision)
	case "cas":
		if err := need(4); err != nil {
			return err
		}
		present := args[2] != "-"
		r, err := c.CompareAndSwap(ctx, args[1], []byte(args[2]), present, []byte(args[3]))
		if err != nil {
			return err
		}
		if !r.Succeeded {
			return errors.New("comparison failed")
		}
		fmt.Printf("OK revision=%d\n", r.Revision)
	case "status":
		var out []any
		for _, ep := range eps {
			st, err := c.StatusOf(ctx, ep)
			if err != nil {
				out = append(out, map[string]string{"endpoint": ep, "error": err.Error()})
				continue
			}
			out = append(out, map[string]any{"endpoint": ep, "status": st})
		}
		printJSON(out)
	case "members":
		m, err := c.Members(ctx)
		if err != nil {
			return err
		}
		printJSON(m)
	case "member":
		if len(args) < 2 {
			return errors.New("member: want a subcommand")
		}
		switch args[1] {
		case "add-learner":
			if len(args) != 4 {
				return errors.New("member add-learner ID PEER-ADDR")
			}
			id, err := parseID(args[2])
			if err != nil {
				return err
			}
			r, err := c.AddLearner(ctx, id, args[3])
			if err != nil {
				return err
			}
			printJSON(r)
		case "promote":
			pfs := flag.NewFlagSet("promote", flag.ContinueOnError)
			force := pfs.Bool("force", false, "skip the check that the learner is caught up")
			if err := pfs.Parse(args[2:]); err != nil {
				return err
			}
			if pfs.NArg() != 1 {
				return errors.New("member promote [--force] ID")
			}
			id, err := parseID(pfs.Arg(0))
			if err != nil {
				return err
			}
			promote := c.Promote
			if *force {
				promote = c.ForcePromote
			}
			r, err := promote(ctx, id)
			if err != nil {
				return err
			}
			printJSON(r)
		case "remove":
			rfs := flag.NewFlagSet("remove", flag.ContinueOnError)
			wait := rfs.Bool("wait", false, "wait until the member is safe to decommission")
			if err := rfs.Parse(args[2:]); err != nil {
				return err
			}
			if rfs.NArg() != 1 {
				return errors.New("member remove [--wait] ID")
			}
			id, err := parseID(rfs.Arg(0))
			if err != nil {
				return err
			}
			r, err := c.Remove(ctx, id)
			if err != nil {
				return err
			}
			printJSON(r)
			for *wait {
				ok, err := c.SafeToDecommission(ctx, id)
				if err != nil {
					return err
				}
				if ok {
					fmt.Printf("replica %d is safe to decommission\n", id)
					break
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(200 * time.Millisecond):
				}
			}
		case "safe":
			if len(args) != 3 {
				return errors.New("member safe ID")
			}
			id, err := parseID(args[2])
			if err != nil {
				return err
			}
			ok, err := c.SafeToDecommission(ctx, id)
			if err != nil {
				return err
			}
			fmt.Println(ok)
		default:
			return fmt.Errorf("unknown member subcommand %q", args[1])
		}
	case "failpoint":
		switch {
		case len(args) == 5 && args[1] == "set":
			return c.SetFailpoint(ctx, args[2], args[3], args[4])
		case len(args) == 4 && args[1] == "clear":
			return c.SetFailpoint(ctx, args[2], args[3], "")
		}
		return errors.New("failpoint set ENDPOINT NAME SPEC | failpoint clear ENDPOINT NAME")
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
	return nil
}
