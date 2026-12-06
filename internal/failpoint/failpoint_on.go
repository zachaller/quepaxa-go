//go:build failpoints

package failpoint

import (
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Enabled reports whether this binary was built with failpoints.
const Enabled = true

type point struct {
	spec   string
	pct    float64
	skip   int
	action string
	arg    int
	hits   int
}

var (
	mu     sync.Mutex
	points = map[string]*point{}
)

func init() {
	for _, kv := range strings.Split(os.Getenv("QUEPAXA_FAILPOINTS"), ";") {
		name, spec, ok := strings.Cut(strings.TrimSpace(kv), "=")
		if !ok {
			continue
		}
		if err := Enable(name, spec); err != nil {
			fmt.Fprintf(os.Stderr, "failpoint %s: %v\n", name, err)
		}
	}
}

func parse(spec string) (*point, error) {
	p := &point{spec: spec, pct: 100, skip: 0}
	s := spec
	if i := strings.Index(s, "%"); i >= 0 {
		v, err := strconv.ParseFloat(s[:i], 64)
		if err != nil {
			return nil, fmt.Errorf("bad probability in %q", spec)
		}
		p.pct, s = v, s[i+1:]
	}
	if i := strings.Index(s, "*"); i >= 0 {
		v, err := strconv.Atoi(s[:i])
		if err != nil || v < 1 {
			return nil, fmt.Errorf("bad count in %q", spec)
		}
		p.skip, s = v-1, s[i+1:]
	}
	switch {
	case s == "exit" || s == "panic" || s == "off":
		p.action = s
	case strings.HasPrefix(s, "sleep(") && strings.HasSuffix(s, ")"):
		v, err := strconv.Atoi(s[6 : len(s)-1])
		if err != nil {
			return nil, fmt.Errorf("bad sleep in %q", spec)
		}
		p.action, p.arg = "sleep", v
	default:
		return nil, fmt.Errorf("unknown action in %q", spec)
	}
	return p, nil
}

// Enable arms a failpoint.
func Enable(name, spec string) error {
	p, err := parse(spec)
	if err != nil {
		return err
	}
	mu.Lock()
	defer mu.Unlock()
	if p.action == "off" {
		delete(points, name)
		return nil
	}
	points[name] = p
	return nil
}

// Disable disarms a failpoint.
func Disable(name string) {
	mu.Lock()
	defer mu.Unlock()
	delete(points, name)
}

// List returns the armed failpoints and their specs.
func List() map[string]string {
	mu.Lock()
	defer mu.Unlock()
	out := map[string]string{}
	for k, p := range points {
		out[k] = p.spec
	}
	return out
}

// Inject evaluates the failpoint called name.
func Inject(name string) {
	mu.Lock()
	p := points[name]
	if p == nil {
		mu.Unlock()
		return
	}
	p.hits++
	fire := p.hits > p.skip && rand.Float64()*100 < p.pct
	action, arg := p.action, p.arg
	mu.Unlock()
	if !fire {
		return
	}
	switch action {
	case "exit":
		fmt.Fprintf(os.Stderr, "failpoint %s: exiting\n", name)
		os.Exit(86)
	case "panic":
		panic("failpoint " + name)
	case "sleep":
		time.Sleep(time.Duration(arg) * time.Millisecond)
	}
}
