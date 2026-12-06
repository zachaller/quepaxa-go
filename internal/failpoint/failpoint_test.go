//go:build failpoints

package failpoint

import (
	"testing"
	"time"
)

func TestParseAndFire(t *testing.T) {
	if err := Enable("x", "2*sleep(1)"); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	Inject("x") // skipped
	Inject("x") // fires
	if time.Since(start) < time.Millisecond {
		t.Fatal("sleep did not fire")
	}
	if err := Enable("y", "bogus"); err == nil {
		t.Fatal("bad spec accepted")
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("panic did not fire")
			}
		}()
		_ = Enable("z", "panic")
		Inject("z")
	}()
	Disable("z")
	Inject("z")
	if len(List()) != 1 {
		t.Fatalf("list: %v", List())
	}
}
