package ingest

import (
	"testing"

	metriccolpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	metricpb "go.opentelemetry.io/proto/otlp/metrics/v1"
)

// TestNumberPointValueOneof 覆盖 number point 值 oneof 三态。
func TestNumberPointValueOneof(t *testing.T) {
	cases := []struct {
		name string
		dp   *metricpb.NumberDataPoint
		want float64
		has  bool
	}{
		{"asInt", &metricpb.NumberDataPoint{Value: &metricpb.NumberDataPoint_AsInt{AsInt: 42}}, 42, true},
		{"asDouble", &metricpb.NumberDataPoint{Value: &metricpb.NumberDataPoint_AsDouble{AsDouble: 9.9}}, 9.9, true},
		{"missing", &metricpb.NumberDataPoint{}, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := numberPoint("app", "m", "gauge", tc.dp)
			if p.Value != tc.want || p.HasValue != tc.has {
				t.Errorf("value/has = %v/%v, want %v/%v", p.Value, p.HasValue, tc.want, tc.has)
			}
		})
	}
}

// TestMetricsToPointsDropsMissingValue 无值 gauge point 不应落库。
func TestMetricsToPointsDropsMissingValue(t *testing.T) {
	req := &metriccolpb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricpb.ResourceMetrics{{
			ScopeMetrics: []*metricpb.ScopeMetrics{{
				Metrics: []*metricpb.Metric{{
					Name: "bad.metric",
					Data: &metricpb.Metric_Gauge{Gauge: &metricpb.Gauge{
						DataPoints: []*metricpb.NumberDataPoint{{}},
					}},
				}},
			}},
		}},
	}
	if got := metricsToPoints(req); len(got) != 0 {
		t.Errorf("points = %d, want 0 (malformed point dropped)", len(got))
	}
}
