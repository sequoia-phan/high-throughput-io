package api

import (
	"context"
	"errors"
	"io"
	"io/internal/observability"
	"io/internal/service"
	"io/internal/storage"
	"log/slog"
	"net"
	"path"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// MetricsServer implements MetricsService and owns the gRPC server.
type MetricsServer struct {
	UnimplementedMetricsServiceServer

	pipeline *service.BatchProcessor
	health   *service.HealthTracker
	metrics  *observability.Metrics
	log      *slog.Logger
	grpc     *grpc.Server
}

func NewMetricsServer(p *service.BatchProcessor, h *service.HealthTracker, m *observability.Metrics, logger *slog.Logger) *MetricsServer {
	if logger == nil {
		logger = slog.Default()
	}
	s := &MetricsServer{
		pipeline: p,
		health:   h,
		metrics:  m,
		log:      logger.With("component", "grpc"),
	}
	s.grpc = grpc.NewServer(
		grpc.ChainUnaryInterceptor(UnaryMetricsInterceptor(m)),
		grpc.ChainStreamInterceptor(StreamMetricsInterceptor(m)),
	)
	RegisterMetricsServiceServer(s.grpc, s)
	return s
}

func toEntry(req *MetricRequest) storage.LogEntry {
	payload := make(map[string]interface{}, len(req.Payload))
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

// UploadMetric enqueues one record. As before, it reports success once the
// record is handed to the pipeline, even if the queue was full and the record
// was dropped; drops are visible in ingest_records_dropped_total.
func (s *MetricsServer) UploadMetric(ctx context.Context, req *MetricRequest) (*MetricResponse, error) {
	if req == nil {
		return &MetricResponse{Success: false, ErrorMessage: "empty request"}, nil
	}
	s.metrics.RecordsReceived.Inc()
	if req.ClientId != "" {
		s.health.MarkSeen(req.ClientId)
	}
	s.pipeline.Submit(toEntry(req))
	return &MetricResponse{Success: true}, nil
}

// StreamMetrics enqueues every record of a client stream and replies once the
// client closes its side.
func (s *MetricsServer) StreamMetrics(stream grpc.ClientStreamingServer[MetricRequest, MetricResponse]) error {
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&MetricResponse{Success: true})
		}
		if err != nil {
			return err
		}
		s.metrics.RecordsReceived.Inc()
		if req.ClientId != "" {
			s.health.MarkSeen(req.ClientId)
		}
		s.pipeline.Submit(toEntry(req))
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

// UnaryMetricsInterceptor records request count, errors and latency. The
// method label is the RPC name from the registered service, so it is bounded.
func UnaryMetricsInterceptor(m *observability.Metrics) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		method := path.Base(info.FullMethod)
		code := status.Code(err).String()
		m.GRPCRequestDuration.WithLabelValues(method).Observe(time.Since(start).Seconds())
		m.GRPCRequests.WithLabelValues(method, code).Inc()
		switch {
		case err != nil:
			m.GRPCRequestErrors.WithLabelValues(method, code).Inc()
		case isRejected(resp):
			m.GRPCRequestErrors.WithLabelValues(method, "rejected").Inc()
		}
		return resp, err
	}
}

// StreamMetricsInterceptor records the same metrics per stream.
func StreamMetricsInterceptor(m *observability.Metrics) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		err := handler(srv, ss)
		method := path.Base(info.FullMethod)
		code := status.Code(err).String()
		m.GRPCRequestDuration.WithLabelValues(method).Observe(time.Since(start).Seconds())
		m.GRPCRequests.WithLabelValues(method, code).Inc()
		if err != nil {
			m.GRPCRequestErrors.WithLabelValues(method, code).Inc()
		}
		return err
	}
}

func isRejected(resp any) bool {
	r, ok := resp.(*MetricResponse)
	return ok && r != nil && !r.GetSuccess()
}
