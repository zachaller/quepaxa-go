package sim

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

var flagTLATrace = flag.String("sim.tlatrace", "", "write TLA+ trace modules for tla/TraceValidation.tla into this directory")

// TestExportTLATrace writes one trace module per (profile, seed) for TLC to
// check; see tla/trace.sh. It runs only with -sim.tlatrace.
func TestExportTLATrace(t *testing.T) {
	if *flagTLATrace == "" {
		t.Skip("set -sim.tlatrace=DIR to export traces")
	}
	if err := os.MkdirAll(*flagTLATrace, 0o755); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, p := range profiles() {
		switch p.Name {
		case "default", "crashy", "lossy", "five-replicas":
		default:
			continue
		}
		for i := range *flagSeeds {
			seed := *flagStart + uint64(i)
			var tr TLATrace
			p.OnTrace = tr.Observe
			p.Duration = min(p.Duration, 20_000)
			res := Run(p, seed, nil)
			if len(res.Violations) > 0 {
				t.Fatalf("profile %s seed %d: %v", p.Name, seed, res.Violations[0])
			}
			lo, hi := tr.Window(6)
			name := fmt.Sprintf("Trace_%s_%d", sanitize(p.Name), seed)
			f, err := os.Create(filepath.Join(*flagTLATrace, name+".tla"))
			if err != nil {
				t.Fatal(err)
			}
			cnt, err := tr.Write(f, name, lo, hi, 4000)
			if cerr := f.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%s: slots %d..%d, %d events", name, lo, hi, cnt)
			n++
		}
	}
	if n == 0 {
		t.Fatal("no traces written")
	}
}

func sanitize(s string) string {
	b := []byte(s)
	for i, c := range b {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9') {
			b[i] = '_'
		}
	}
	return string(b)
}
