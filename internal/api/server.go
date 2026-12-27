// Package api implements the gRPC ingestion service.
package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"

	"github.com/sequoia-phan/high-throughput-io/internal/metricspb"
	"github.com/sequoia-phan/high-throughput-io/internal/observability"
	"github.com/sequoia-phan/high-throughput-io/internal/pipeline"
	"github.com/sequoia-phan/high-throughput-io/internal/presence"
	"github.com/sequoia-phan/high-throughput-io/internal/storage"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MetricsServer implements MetricsService and owns the gRPC server.
type MetricsServer struct {
	metricspb.UnimplementedMetricsServiceServer

	pipeline *pipeline.BatchProcessor
	agents   *presence.Tracker
	metrics  *observability.Metrics
	log      *slog.Logger
	grpc     *grpc.Server
}

func NewMetricsServer(p *pipeline.BatchProcessor, agents *presence.Tracker, m *observability.Metrics, logger *slog.Logger) *MetricsServer {
	if logger == nil {
		logger = slog.Default()
	}
	s := &MetricsServer{
		pipeline: p,
		agents:   agents,
		metrics:  m,
		log:      logger.With("component", "grpc"),
	}
	s.grpc = grpc.NewServer(
		grpc.ChainUnaryInterceptor(UnaryMetricsInterceptor(m)),
		grpc.ChainStreamInterceptor(StreamMetricsInterceptor(m)),
	)
	metricspb.RegisterMetricsServiceServer(s.grpc, s)
	return s
}

func toEntry(req *metricspb.MetricRequest) storage.LogEntry {
	payload := make(map[string]any, len(req.Payload))
	for k, v := range req.Payload {
		payload[k] = v
	}
	return storage.LogEntry{
		ClientID:  req.ClientId,
		TimeStamp: req.Timestamp,
		Level:     req.Level,
		Message:   req.Message,
		Payload:   payload,
	}
}

// receive counts one record and marks its sender as seen.
func (s *MetricsServer) receive(req *metricspb.MetricRequest) {
	s.metrics.RecordsReceived.Inc()
	if req.ClientId != "" {
		s.agents.MarkSeen(req.ClientId)
	}
}

// UploadMetric enqueues one record. Success means the record is queued, not
// yet stored. A full queue returns ResourceExhausted: the record was not taken
// and the sender should retry it later.
func (s *MetricsServer) UploadMetric(ctx context.Context, req *metricspb.MetricRequest) (*metricspb.MetricResponse, error) {
	if req == nil {
		return &metricspb.MetricResponse{Success: false, ErrorMessage: "empty request"}, nil
	}
	s.receive(req)
	if !s.pipeline.Submit(toEntry(req)) {
		return nil, status.Error(codes.ResourceExhausted, "ingest queue is full, retry later")
	}
	return &metricspb.MetricResponse{Success: true}, nil
}

// StreamMetrics enqueues every record of a client stream and replies once the
// client closes its side. A full queue pauses reading, and gRPC flow control
// then slows the sender down.
func (s *MetricsServer) StreamMetrics(stream grpc.ClientStreamingServer[metricspb.MetricRequest, metricspb.MetricResponse]) error {
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&metricspb.MetricResponse{Success: true})
		}
		if err != nil {
			return err
		}
		s.receive(req)
		if err := s.pipeline.SubmitWait(stream.Context(), toEntry(req)); err != nil {
			return status.FromContextError(err).Err()
		}
	}
}

// Serve accepts connections on lis until GracefulStop or Stop is called.
func (s *MetricsServer) Serve(lis net.Listener) error {
	s.log.Info("grpc server listening", "addr", lis.Addr().String())
	err := s.grpc.Serve(lis)
	if errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return err
}

// Shutdown stops accepting new RPCs and waits for in-flight ones, forcing
// the remaining ones closed when ctx expires.
func (s *MetricsServer) Shutdown(ctx context.Context) {
	done := make(chan struct{})
	go func() { s.grpc.GracefulStop(); close(done) }()
	select {
	case <-done:
		s.log.Info("grpc server stopped gracefully")
	case <-ctx.Done():
		s.grpc.Stop()
		<-done
		s.log.Warn("grpc server force-stopped: in-flight RPCs did not finish in time")
	}
}
