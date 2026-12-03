// Package obstest provides helpers for reading metric values in tests without
// pulling in extra dependencies.
package obstest

import (
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// Value returns the value of a single counter or gauge, or the sample count of
// a histogram. It panics if c does not yield exactly one metric.
func Value(c prometheus.Collector) float64 {
	ch := make(chan prometheus.Metric, 2)
	c.Collect(ch)
	close(ch)
	var out []float64
	for m := range ch {
		var pb dto.Metric
		if err := m.Write(&pb); err != nil {
			panic(err)
		}
		switch {
		case pb.Counter != nil:
			out = append(out, pb.Counter.GetValue())
		case pb.Gauge != nil:
			out = append(out, pb.Gauge.GetValue())
		case pb.Histogram != nil:
			out = append(out, float64(pb.Histogram.GetSampleCount()))
		}
	}
	if len(out) != 1 {
		panic("obstest.Value: collector must yield exactly one metric")
	}
	return out[0]
}

// Gathered returns the value of the named single-series metric from g, and
// whether it was found.
func Gathered(g prometheus.Gatherer, name string) (float64, bool) {
	mfs, err := g.Gather()
	if err != nil {
		panic(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name || len(mf.Metric) != 1 {
			continue
		}
		m := mf.Metric[0]
		switch {
		case m.Gauge != nil:
			return m.Gauge.GetValue(), true
		case m.Counter != nil:
			return m.Counter.GetValue(), true
		}
	}
	return 0, false
}
