package biz

import "math"

// MetricsBucket is one aggregation bucket of call statistics.
type MetricsBucket struct {
	Calls                  int64
	Success                int64
	Failed                 int64
	InputTokens            int64
	OutputTokens           int64
	CachedTokens           int64
	ReasoningTokens        int64
	CacheCreationTokens    int64
	TotalTokens            int64
	UnknownUsageCalls      int64
	CostUSD                float64
	AvgLatencyMs           *float64
	AvgFirstTokenLatencyMs *float64
	Errors                 map[string]int64
}

// MetricsSummary is the response of GetMetrics: overall totals plus buckets by
// model, protocol and prompt template, and failed call counts by error code.
type MetricsSummary struct {
	Totals      MetricsBucket
	ByModel     map[string]MetricsBucket
	ByProtocol  map[string]MetricsBucket
	ByPrompt    map[string]MetricsBucket
	ByErrorCode map[string]int64
}

type bucketAccumulator struct {
	bucket      MetricsBucket
	latencySum  int64
	ttftSum     int64
	ttftSamples int64
}

func newBucketAccumulator() *bucketAccumulator {
	return &bucketAccumulator{bucket: MetricsBucket{Errors: map[string]int64{}}}
}

func (a *bucketAccumulator) add(trace CallTrace) {
	b := &a.bucket
	b.Calls++
	if trace.Status == TraceStatusSuccess {
		b.Success++
	} else {
		b.Failed++
		if trace.ErrorCode != "" {
			b.Errors[trace.ErrorCode]++
		}
	}
	b.InputTokens += trace.InputTokens
	b.OutputTokens += trace.OutputTokens
	b.CachedTokens += trace.CachedTokens
	b.ReasoningTokens += trace.ReasoningTokens
	b.CacheCreationTokens += trace.CacheCreationTokens
	b.TotalTokens += trace.InputTokens + trace.OutputTokens
	if !trace.UsageKnown {
		b.UnknownUsageCalls++
	}
	b.CostUSD += trace.CostUSD
	a.latencySum += trace.LatencyMs
	if trace.FirstTokenLatencyMs != nil {
		a.ttftSum += *trace.FirstTokenLatencyMs
		a.ttftSamples++
	}
}

func (a *bucketAccumulator) finalize() MetricsBucket {
	b := a.bucket
	b.CostUSD = roundTo(b.CostUSD, 6)
	if b.Calls > 0 {
		avg := roundTo(float64(a.latencySum)/float64(b.Calls), 1)
		b.AvgLatencyMs = &avg
	}
	if a.ttftSamples > 0 {
		avg := roundTo(float64(a.ttftSum)/float64(a.ttftSamples), 1)
		b.AvgFirstTokenLatencyMs = &avg
	}
	if b.Errors == nil {
		b.Errors = map[string]int64{}
	}
	return b
}

func roundTo(value float64, digits int) float64 {
	scale := math.Pow(10, float64(digits))
	return math.Round(value*scale) / scale
}

// ComputeMetrics aggregates traces exactly like the Python version: the model
// bucket uses the actual model (falling back to the requested model), protocol
// falls back to "unknown", and prompt falls back to "none" when the call did
// not reference a template.
func ComputeMetrics(traces []CallTrace) MetricsSummary {
	totals := newBucketAccumulator()
	byModel := map[string]*bucketAccumulator{}
	byProtocol := map[string]*bucketAccumulator{}
	byPrompt := map[string]*bucketAccumulator{}
	byErrorCode := map[string]int64{}

	accumulatorFor := func(m map[string]*bucketAccumulator, key string) *bucketAccumulator {
		acc, ok := m[key]
		if !ok {
			acc = newBucketAccumulator()
			m[key] = acc
		}
		return acc
	}

	for _, trace := range traces {
		modelKey := trace.ActualModel
		if modelKey == "" {
			modelKey = trace.RequestedModel
		}
		protocolKey := trace.Protocol
		if protocolKey == "" {
			protocolKey = "unknown"
		}
		promptKey := "none"
		if trace.PromptName != "" && trace.PromptVersion != "" {
			promptKey = trace.PromptName + ":" + trace.PromptVersion
		}

		totals.add(trace)
		accumulatorFor(byModel, modelKey).add(trace)
		accumulatorFor(byProtocol, protocolKey).add(trace)
		accumulatorFor(byPrompt, promptKey).add(trace)
		if trace.Status == TraceStatusFailed && trace.ErrorCode != "" {
			byErrorCode[trace.ErrorCode]++
		}
	}

	finalizeAll := func(m map[string]*bucketAccumulator) map[string]MetricsBucket {
		out := make(map[string]MetricsBucket, len(m))
		for key, acc := range m {
			out[key] = acc.finalize()
		}
		return out
	}

	return MetricsSummary{
		Totals:      totals.finalize(),
		ByModel:     finalizeAll(byModel),
		ByProtocol:  finalizeAll(byProtocol),
		ByPrompt:    finalizeAll(byPrompt),
		ByErrorCode: byErrorCode,
	}
}
