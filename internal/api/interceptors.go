package api

import (
	"context"
	"path"
	"time"

	"github.com/sequoia-phan/high-throughput-io/internal/metricspb"
	"github.com/sequoia-phan/high-throughput-io/internal/observability"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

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
	r, ok := resp.(*metricspb.MetricResponse)
	return ok && r != nil && !r.GetSuccess()
}
