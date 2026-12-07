// Command app is the end-to-end test workload: a controller-runtime
// manager whose pods embed the store through kube.Member, plus an HTTP API
// on :8080 that runs test operations against this pod's store.
//
//	POST /op      a framework.Input as JSON; returns {out, outcome, epoch}
//	GET  /status  {ready, generation, clusterID, pod}
//	POST /crash   exits at once, with no graceful leave (a crash or OOM kill)
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/zachaller/quepaxa-go/kube"
	"github.com/zachaller/quepaxa-go/store"
	"github.com/zachaller/quepaxa-go/tests/framework"
)

// OpResponse is the reply to POST /op.
type OpResponse struct {
	Out     framework.Output `json:"out"`
	Outcome string           `json:"outcome"`
	// Epoch is the cluster ID the operation ran in (0: none).
	Epoch uint64 `json:"epoch"`
}

// Status is the reply to GET /status.
type Status struct {
	Pod        string `json:"pod"`
	Ready      bool   `json:"ready"`
	Generation uint64 `json:"generation"`
	ClusterID  uint64 `json:"clusterID"`
}

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(log)
	cfg := ctrl.GetConfigOrDie()
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		HealthProbeBindAddress:  ":8081",
		Metrics:                 metricsserver.Options{BindAddress: "0"},
		GracefulShutdownTimeout: ptr(50 * time.Second),
	})
	if err != nil {
		log.Error("manager", "err", err)
		os.Exit(1)
	}
	m, err := kube.New(cfg, kube.Options{
		RecordName:   os.Getenv("RECORD_NAME"),
		LeaveTimeout: 40 * time.Second,
		Store:        store.Options{TickInterval: 100 * time.Millisecond},
		Logger:       log,
	})
	if err != nil {
		log.Error("member", "err", err)
		os.Exit(1)
	}
	if err := m.SetupWithManager(mgr); err != nil {
		log.Error("setup", "err", err)
		os.Exit(1)
	}
	if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
		log.Error("healthz", "err", err)
		os.Exit(1)
	}
	if err := mgr.Add(apiServer(m)); err != nil {
		log.Error("api", "err", err)
		os.Exit(1)
	}
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Error("manager stopped", "err", err)
		os.Exit(1)
	}
}

func ptr[T any](v T) *T { return &v }

// apiServer serves the test API until the manager stops. It is not a
// leader-election runnable, so it runs in every pod.
type apiRunnable struct{ srv *http.Server }

func (a apiRunnable) NeedLeaderElection() bool { return false }

func (a apiRunnable) Start(ctx context.Context) error {
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = a.srv.Shutdown(sctx)
	}()
	if err := a.srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func apiServer(m *kube.Member) apiRunnable {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /op", func(w http.ResponseWriter, r *http.Request) {
		var in framework.Input
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()
		before := m.Epoch().ClusterID
		var resp OpResponse
		if before == 0 {
			resp.Outcome = "failed"
		} else {
			resp.Out, resp.Outcome = framework.StoreOp(ctx, m.Store(), in, false)
			// An operation that straddles an epoch change cannot be
			// placed in either epoch's history.
			if after := m.Epoch().ClusterID; after != before && resp.Outcome != "failed" {
				if in.Op == "get" {
					resp.Out, resp.Outcome = framework.Output{}, "failed"
				} else {
					resp.Out, resp.Outcome = framework.Output{Unknown: true}, "unknown"
				}
			}
			resp.Epoch = before
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		e := m.Epoch()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(Status{Pod: os.Getenv("POD_NAME"), Ready: m.Ready(), Generation: e.Generation, ClusterID: e.ClusterID})
	})
	mux.HandleFunc("POST /crash", func(w http.ResponseWriter, r *http.Request) {
		slog.Warn("crashing on request")
		os.Exit(3)
	})
	return apiRunnable{srv: &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 5 * time.Second}}
}
