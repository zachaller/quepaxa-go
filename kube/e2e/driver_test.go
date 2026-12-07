//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"syscall"
	"time"

	"github.com/zachaller/quepaxa-go/tests/framework"
)

// opResponse mirrors app.OpResponse.
type opResponse struct {
	Out     framework.Output `json:"out"`
	Outcome string           `json:"outcome"`
	Epoch   uint64           `json:"epoch"`
}

// httpDriver runs traffic through the test API's Service. Keep-alives are
// off, so that successive operations spread over the ready pods.
type httpDriver struct {
	url string
	// prefix keeps each scenario's keys apart: the store outlives a
	// scenario, but each history starts from an empty model.
	prefix string
	c      *http.Client
	epoch  uint64
}

func newHTTPDriver(url, prefix string) *httpDriver {
	return &httpDriver{url: url, prefix: prefix, c: &http.Client{
		Timeout:   8 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}}
}

func (d *httpDriver) Ops() []string { return []string{"get", "put", "delete", "cas", "casv", "create"} }
func (d *httpDriver) Close()        { d.c.CloseIdleConnections() }

// LastEpoch implements the epoch hook of framework.RunDriverTraffic.
func (d *httpDriver) LastEpoch() uint64 { return d.epoch }

func (d *httpDriver) Do(ctx context.Context, in framework.Input) (framework.Output, string) {
	sent := in
	sent.Key = d.prefix + in.Key
	body, _ := json.Marshal(sent)
	for {
		out, outcome := d.once(ctx, in, body)
		if outcome != "failed" || ctx.Err() != nil {
			return out, outcome
		}
		select { // failed for certain: try again, likely at another pod
		case <-ctx.Done():
			return framework.Output{}, "failed"
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (d *httpDriver) once(ctx context.Context, in framework.Input, body []byte) (framework.Output, string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.url+"/op", bytes.NewReader(body))
	if err != nil {
		return framework.Output{}, "failed"
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := d.c.Do(req)
	if err != nil {
		// A request that never reached a pod did nothing. Any other
		// transport failure leaves a write's outcome unknown. It is
		// recorded in the last epoch seen; the pod it reached ran it in
		// that pod's epoch, which differs only if this worker's previous
		// operation went to a pod of another epoch and this one's pod died
		// mid-request.
		if in.Op == "get" || notSent(err) {
			return framework.Output{}, "failed"
		}
		return framework.Output{Unknown: true}, "unknown"
	}
	defer resp.Body.Close()
	var r opResponse
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&r) != nil {
		if in.Op == "get" || resp.StatusCode == http.StatusBadRequest {
			return framework.Output{}, "failed"
		}
		return framework.Output{Unknown: true}, "unknown"
	}
	if r.Outcome != "failed" && r.Epoch != 0 {
		d.epoch = r.Epoch
	}
	return r.Out, r.Outcome
}

func notSent(err error) bool {
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" {
		return true
	}
	return errors.Is(err, syscall.ECONNREFUSED)
}
