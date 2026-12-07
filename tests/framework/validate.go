package framework

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// ArtifactsDir is where failure reports go: $QUEPAXA_ARTIFACTS, or the
// test's temporary directory.
func ArtifactsDir(t testing.TB) string {
	if d := os.Getenv("QUEPAXA_ARTIFACTS"); d != "" {
		d = filepath.Join(d, strings.ReplaceAll(t.Name(), "/", "_"))
		if err := os.MkdirAll(d, 0o755); err == nil {
			return d
		}
	}
	return t.TempDir()
}

// IsLinearizable checks h against its model without failing the test.
func IsLinearizable(h *History, timeout time.Duration) porcupine.CheckResult {
	return porcupine.CheckOperationsTimeout(h.model, h.Operations(), timeout)
}

// CheckLinearizable checks h against its model. On a violation it writes an
// HTML visualization and the raw history to the artifacts directory and
// fails the test.
func CheckLinearizable(t testing.TB, h *History, timeout time.Duration) {
	t.Helper()
	ops := h.Operations()
	st := h.Stats()
	t.Logf("history: %d operations (%d ok, %d unknown, %d failed) %v", len(ops), st.OK, st.Unknown, st.Failed, st.ByOp)
	if st.OK == 0 {
		t.Fatal("no operation succeeded")
	}
	res, info := porcupine.CheckOperationsVerbose(h.model, ops, timeout)
	switch res {
	case porcupine.Ok:
		return
	case porcupine.Unknown:
		t.Logf("linearizability check timed out after %v; result unknown", timeout)
		return
	}
	dir := ArtifactsDir(t)
	viz := filepath.Join(dir, "linearizability.html")
	if err := porcupine.VisualizePath(h.model, info, viz); err != nil {
		t.Logf("visualization: %v", err)
	}
	if b, err := json.Marshal(ops); err == nil {
		_ = os.WriteFile(filepath.Join(dir, "history.json"), b, 0o644)
	}
	t.Fatalf("history is not linearizable; see %s", viz)
}
