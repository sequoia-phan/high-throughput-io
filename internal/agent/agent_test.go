package agent

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/sequoia-phan/high-throughput-io/internal/metricspb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeClient answers each push with the next error, then stops the agent.
type fakeClient struct {
	metricspb.MetricsServiceClient
	errs []error
	stop context.CancelFunc
	sent []*metricspb.MetricRequest
}

func (c *fakeClient) UploadMetric(_ context.Context, r *metricspb.MetricRequest, _ ...grpc.CallOption) (*metricspb.MetricResponse, error) {
	c.sent = append(c.sent, r)
	err := c.errs[0]
	if c.errs = c.errs[1:]; len(c.errs) == 0 {
		c.stop()
	}
	return &metricspb.MetricResponse{Success: err == nil}, err
}

func TestRefusedRecordIsSentAgain(t *testing.T) {
	full := status.Error(codes.ResourceExhausted, "full")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := &fakeClient{errs: []error{full, full, nil, nil}, stop: cancel}

	pushed := New(Config{ClientID: "vm1"}, slog.New(slog.DiscardHandler)).pushLoop(ctx, c)

	if pushed != 2 || len(c.sent) != 4 {
		t.Fatalf("pushed %d in %d calls, want 2 in 4", pushed, len(c.sent))
	}
	if c.sent[0] != c.sent[1] || c.sent[1] != c.sent[2] {
		t.Error("a refused record must be sent again, not replaced")
	}
	if c.sent[3] == c.sent[2] {
		t.Error("an accepted record must not be sent again")
	}
}
