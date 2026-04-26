package main

import (
	"fmt"
	"math"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

type metricSpec struct {
	key        string
	title      string
	name       string
	labelName  string
	labelValue string
}

func collectTUIMetrics() (map[string]float64, error) {
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		return nil, err
	}
	values := make(map[string]float64, len(tuiMetricSpecs))
	for _, spec := range tuiMetricSpecs {
		value, found := metricValueForSpec(families, spec)
		if !found {
			continue
		}
		values[spec.key] = value
	}
	return values, nil
}

func metricValueForSpec(families []*dto.MetricFamily, spec metricSpec) (float64, bool) {
	total := 0.0
	found := false
	for _, family := range families {
		if family == nil || family.GetName() != spec.name {
			continue
		}
		for _, sample := range family.Metric {
			if sample == nil || !matchesSpecLabel(sample, spec) {
				continue
			}
			value, ok := metricSampleValue(sample)
			if !ok {
				continue
			}
			total += value
			found = true
		}
	}
	return total, found
}

func matchesSpecLabel(sample *dto.Metric, spec metricSpec) bool {
	if spec.labelName == "" {
		return true
	}
	for _, label := range sample.GetLabel() {
		if label.GetName() == spec.labelName && label.GetValue() == spec.labelValue {
			return true
		}
	}
	return false
}

func metricSampleValue(sample *dto.Metric) (float64, bool) {
	switch {
	case sample.Gauge != nil:
		return sample.Gauge.GetValue(), true
	case sample.Counter != nil:
		return sample.Counter.GetValue(), true
	case sample.Untyped != nil:
		return sample.Untyped.GetValue(), true
	default:
		return 0, false
	}
}

func formatMetricValue(value float64) string {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return "n/a"
	}
	if math.Abs(value-math.Round(value)) < 0.000001 {
		return fmt.Sprintf("%.0f", value)
	}
	if math.Abs(value) >= 100 {
		return fmt.Sprintf("%.2f", value)
	}
	return fmt.Sprintf("%.4f", value)
}

func formatMetricName(spec metricSpec) string {
	if spec.labelName == "" {
		return spec.name
	}
	return fmt.Sprintf(`%s{%s="%s"}`, spec.name, spec.labelName, spec.labelValue)
}

func formatMetricLine(spec metricSpec, value float64, hasValue bool) string {
	if !hasValue {
		return fmt.Sprintf("%s (%s): n/a", spec.title, formatMetricName(spec))
	}
	return fmt.Sprintf("%s (%s): %s", spec.title, formatMetricName(spec), formatMetricValue(value))
}
