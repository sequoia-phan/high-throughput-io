package api

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/sequoia-phan/high-throughput-io/internal/metricspb"
	"github.com/sequoia-phan/high-throughput-io/internal/observability"
	"github.com/sequoia-phan/high-throughput-io/internal/observability/obstest"
	"github.com/sequoia-phan/high-throughput-io/internal/pipeline"
	"github.com/sequoia-phan/high-throughput-io/internal/presence"
	"github.com/sequoia-phan/high-throughput-io/internal/storage"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type countingEngine struct {
	mu sync.Mutex
	n  int
}

func (c *countingEngine) WriteBatch(_ context.Context, logs []storage.LogEntry) error {
	c.mu.Lock()
	c.n += len(logs)
	c.mu.Unlock()
	return nil
}
func (c *countingEngine) Close() error { return nil }
func (c *countingEngine) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

func startServer(t *testing.T) (metricspb.MetricsServiceClient, *observability.Metrics, *countingEngine) {
	t.Helper()
	m := observability.NewMetrics(prometheus.NewRegistry())
	eng := &countingEngine{}
	p := pipeline.NewBatchProcessor(eng, pipeline.Config{BatchSize: 100, QueueCapacity: 1000, FlushInterval: 10 * time.Millisecond}, m, nil)
	p.Start()
	s := NewMetricsServer(p, presence.NewTracker(time.Minute, nil), m, nil)

	lis := bufconn.Listen(1 << 20)
	go s.Serve(lis)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		s.Shutdown(ctx)
		p.Stop(ctx)
	})

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return metricspb.NewMetricsServiceClient(conn), m, eng
}

func TestUploadMetricRecordsMetrics(t *testing.T) {
	client, m, eng := startServer(t)

	for i := 0; i < 3; i++ {
		resp, err := client.UploadMetric(context.Background(), &metricspb.MetricRequest{ClientId: "vm1", Message: "x"})
		if err != nil || !resp.GetSuccess() {
			t.Fatalf("UploadMetric: %v %v", resp, err)
		}
	}
	if v := obstest.Value(m.GRPCRequests.WithLabelValues("UploadMetric", "OK")); v != 3 {
		t.Errorf("requests{UploadMetric,OK} = %v", v)
	}
	if v := obstest.Value(m.GRPCRequestDuration.WithLabelValues("UploadMetric").(prometheus.Histogram)); v != 3 {
		t.Errorf("latency observations = %v", v)
	}
	if v := obstest.Value(m.RecordsReceived); v != 3 {
		t.Errorf("received = %v", v)
	}
	deadline := time.Now().Add(2 * time.Second)
	for eng.count() != 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if eng.count() != 3 {
		t.Errorf("engine got %d records, want 3", eng.count())
	}
}

func TestStreamMetricsEndsWithOK(t *testing.T) {
	client, m, _ := startServer(t)

	stream, err := client.StreamMetrics(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := stream.Send(&metricspb.MetricRequest{ClientId: "vm1"}); err != nil {
			t.Fatal(err)
		}
	}
	resp, err := stream.CloseAndRecv()
	if err != nil || !resp.GetSuccess() {
		t.Fatalf("CloseAndRecv: %v %v", resp, err)
	}
	if v := obstest.Value(m.GRPCRequests.WithLabelValues("StreamMetrics", "OK")); v != 1 {
		t.Errorf("requests{StreamMetrics,OK} = %v", v)
	}
	if v := obstest.Value(m.RecordsReceived); v != 5 {
		t.Errorf("received = %v", v)
	}
}

func TestUploadMetricReportsFullQueue(t *testing.T) {
	m := observability.NewMetrics(prometheus.NewRegistry())
	p := pipeline.NewBatchProcessor(&countingEngine{}, pipeline.Config{BatchSize: 1, QueueCapacity: 1, FlushInterval: time.Hour}, m, nil) // not started
	s := NewMetricsServer(p, presence.NewTracker(time.Minute, nil), m, nil)

	if _, err := s.UploadMetric(context.Background(), &metricspb.MetricRequest{}); err != nil {
		t.Fatalf("first record: %v", err)
	}
	if _, err := s.UploadMetric(context.Background(), &metricspb.MetricRequest{}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("full queue: got %v, want ResourceExhausted", err)
	}
}

func TestUnaryInterceptorCountsErrors(t *testing.T) {
	m := observability.NewMetrics(prometheus.NewRegistry())
	ic := UnaryMetricsInterceptor(m)
	info := &grpc.UnaryServerInfo{FullMethod: "/metrics.MetricsService/UploadMetric"}

	_, _ = ic(context.Background(), nil, info, func(context.Context, any) (any, error) {
		return nil, status.Error(codes.Unavailable, "down")
	})
	_, _ = ic(context.Background(), nil, info, func(context.Context, any) (any, error) {
		return &metricspb.MetricResponse{Success: false, ErrorMessage: "empty request"}, nil
	})

	if v := obstest.Value(m.GRPCRequestErrors.WithLabelValues("UploadMetric", "Unavailable")); v != 1 {
		t.Errorf("errors{Unavailable} = %v", v)
	}
	if v := obstest.Value(m.GRPCRequestErrors.WithLabelValues("UploadMetric", "rejected")); v != 1 {
		t.Errorf("errors{rejected} = %v", v)
	}
	if v := obstest.Value(m.GRPCRequests.WithLabelValues("UploadMetric", "OK")); v != 1 {
		t.Errorf("requests{OK} = %v (application rejection still has gRPC code OK)", v)
	}
}
