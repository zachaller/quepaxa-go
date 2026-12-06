// Command quepaxa-bench drives load against a QuePaxa key-value cluster and
// reports throughput and latency percentiles.
//
//	quepaxa-bench --endpoints http://h1:8001,http://h2:8001 --clients 64 \
//	  --duration 30s --workload mixed --read-ratio 0.5 --value-size 128
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/zachaller/quepaxa-go/client"
)

type result struct {
	Workload  string  `json:"workload"`
	Clients   int     `json:"clients"`
	Duration  float64 `json:"duration_s"`
	Ops       int     `json:"ops"`
	Errors    int     `json:"errors"`
	OpsPerSec float64 `json:"ops_per_sec"`
	P50ms     float64 `json:"p50_ms"`
	P90ms     float64 `json:"p90_ms"`
	P99ms     float64 `json:"p99_ms"`
	P999ms    float64 `json:"p999_ms"`
	MaxMs     float64 `json:"max_ms"`
	ReadOps   int     `json:"read_ops"`
	WriteOps  int     `json:"write_ops"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "quepaxa-bench:", err)
		os.Exit(1)
	}
}

func run() error {
	endpoints := flag.String("endpoints", "http://127.0.0.1:8001", "comma-separated client URLs")
	clients := flag.Int("clients", 32, "concurrent workers")
	duration := flag.Duration("duration", 10*time.Second, "run time")
	workload := flag.String("workload", "write", "write, read, mixed")
	readRatio := flag.Float64("read-ratio", 0.5, "fraction of reads for --workload mixed")
	valueSize := flag.Int("value-size", 128, "value size in bytes")
	keys := flag.Int("keys", 10000, "key space size")
	jsonOut := flag.Bool("json", false, "print the result as JSON")
	flag.Parse()
	if *workload != "write" && *workload != "read" && *workload != "mixed" {
		return errors.New("--workload must be write, read or mixed")
	}
	c, err := client.New(client.Config{Endpoints: strings.Split(*endpoints, ","), Sessions: *clients})
	if err != nil {
		return err
	}
	defer c.Close()
	value := make([]byte, *valueSize)
	for i := range value {
		value[i] = byte('a' + i%26)
	}
	if *workload != "write" {
		// Preload keys so reads find data.
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		var wg sync.WaitGroup
		n := min(*keys, 1000)
		for w := range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := w; i < n; i += 16 {
					_, _ = c.Put(ctx, fmt.Sprintf("key-%d", i), value)
				}
			}()
		}
		wg.Wait()
		cancel()
		*keys = n
	}
	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()
	var mu sync.Mutex
	var lats []time.Duration
	res := result{Workload: *workload, Clients: *clients}
	var wg sync.WaitGroup
	start := time.Now()
	for w := range *clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w), uint64(time.Now().UnixNano())))
			var local []time.Duration
			var reads, writes, errs int
			for ctx.Err() == nil {
				key := fmt.Sprintf("key-%d", rng.IntN(*keys))
				read := *workload == "read" || (*workload == "mixed" && rng.Float64() < *readRatio)
				t0 := time.Now()
				var err error
				if read {
					_, err = c.Get(ctx, key)
					reads++
				} else {
					_, err = c.Put(ctx, key, value)
					writes++
				}
				if ctx.Err() != nil {
					break
				}
				if err != nil {
					errs++
					continue
				}
				local = append(local, time.Since(t0))
			}
			mu.Lock()
			lats = append(lats, local...)
			res.ReadOps += reads
			res.WriteOps += writes
			res.Errors += errs
			mu.Unlock()
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	slices.Sort(lats)
	pct := func(p float64) float64 {
		if len(lats) == 0 {
			return 0
		}
		i := int(p * float64(len(lats)-1))
		return float64(lats[i].Microseconds()) / 1000
	}
	res.Duration = elapsed.Seconds()
	res.Ops = len(lats)
	res.OpsPerSec = float64(len(lats)) / elapsed.Seconds()
	res.P50ms, res.P90ms, res.P99ms, res.P999ms = pct(0.5), pct(0.9), pct(0.99), pct(0.999)
	if len(lats) > 0 {
		res.MaxMs = float64(lats[len(lats)-1].Microseconds()) / 1000
	}
	if *jsonOut {
		b, _ := json.MarshalIndent(res, "", "  ")
		fmt.Println(string(b))
		return nil
	}
	fmt.Printf("%s: %d clients, %.1fs: %d ok (%d errors), %.0f ops/s\n", res.Workload, res.Clients, res.Duration, res.Ops, res.Errors, res.OpsPerSec)
	fmt.Printf("latency ms: p50=%.2f p90=%.2f p99=%.2f p99.9=%.2f max=%.2f\n", res.P50ms, res.P90ms, res.P99ms, res.P999ms, res.MaxMs)
	return nil
}
