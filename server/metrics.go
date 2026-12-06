package server

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type metrics struct {
	reg            *prometheus.Registry
	proposals      prometheus.Counter
	proposalErrors prometheus.Counter
	reads          prometheus.Counter
	latency        *prometheus.HistogramVec

	mu     sync.Mutex
	last   StatusJSON
	stopc  chan struct{}
	stopWg sync.WaitGroup
}

func newMetrics(s *Server) *metrics {
	m := &metrics{
		reg:            prometheus.NewRegistry(),
		proposals:      prometheus.NewCounter(prometheus.CounterOpts{Name: "quepaxa_proposals_total", Help: "Client writes proposed on this replica."}),
		proposalErrors: prometheus.NewCounter(prometheus.CounterOpts{Name: "quepaxa_proposal_errors_total", Help: "Client writes that failed or timed out."}),
		reads:          prometheus.NewCounter(prometheus.CounterOpts{Name: "quepaxa_read_barriers_total", Help: "Linearizable reads (read barriers) requested."}),
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "quepaxa_http_request_duration_seconds", Help: "HTTP API latency.",
			Buckets: prometheus.ExponentialBuckets(0.0002, 2, 16),
		}, []string{"route", "code"}),
		stopc: make(chan struct{}),
	}
	m.reg.MustRegister(m.proposals, m.proposalErrors, m.reads, m.latency,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	gauge := func(name, help string, f func(StatusJSON) float64) {
		m.reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			return f(m.last)
		}))
	}
	gauge("quepaxa_commit_index", "Highest slot of the contiguous decided prefix.", func(s StatusJSON) float64 { return float64(s.Commit) })
	gauge("quepaxa_durable_commit_index", "Highest slot of the durable decided prefix.", func(s StatusJSON) float64 { return float64(s.DurableCommit) })
	gauge("quepaxa_applied_index", "Highest applied slot.", func(s StatusJSON) float64 { return float64(s.Applied) })
	gauge("quepaxa_floor", "Compaction floor.", func(s StatusJSON) float64 { return float64(s.Floor) })
	gauge("quepaxa_fence", "Durable fast-path fence.", func(s StatusJSON) float64 { return float64(s.Fence) })
	gauge("quepaxa_incarnation", "Current incarnation.", func(s StatusJSON) float64 { return float64(s.Incarnation) })
	gauge("quepaxa_pending_work", "Batches waiting to be decided.", func(s StatusJSON) float64 { return float64(s.PendingWork) })
	gauge("quepaxa_active_proposers", "Slots this replica is proposing in.", func(s StatusJSON) float64 { return float64(s.Proposers) })
	gauge("quepaxa_recorder_slots", "Slots with live recorder state.", func(s StatusJSON) float64 { return float64(s.RecorderSlots) })
	gauge("quepaxa_wal_bytes", "Size of the write-ahead log.", func(s StatusJSON) float64 { return float64(s.WALBytes) })
	gauge("quepaxa_members", "Members in the newest configuration.", func(s StatusJSON) float64 { return float64(len(s.Members)) })
	m.stopWg.Add(1)
	go func() {
		defer m.stopWg.Done()
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			st, err := s.status(ctx)
			cancel()
			if err == nil {
				m.mu.Lock()
				m.last = st
				m.mu.Unlock()
			}
			select {
			case <-m.stopc:
				return
			case <-s.node.Done():
				return
			case <-t.C:
			}
		}
	}()
	return m
}

func (m *metrics) stop() {
	select {
	case <-m.stopc:
	default:
		close(m.stopc)
	}
	m.stopWg.Wait()
}

func (m *metrics) handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(code int) {
	w.code = code
	w.ResponseWriter.WriteHeader(code)
}

func (m *metrics) instrument(h *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, code: 200}
		h.ServeHTTP(sw, r)
		_, pattern := h.Handler(r)
		m.latency.WithLabelValues(pattern, http.StatusText(sw.code)).Observe(time.Since(start).Seconds())
	})
}
