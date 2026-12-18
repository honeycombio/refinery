package sample

import (
	"testing"

	"github.com/honeycombio/refinery/config"
	"github.com/honeycombio/refinery/logger"
	"github.com/honeycombio/refinery/metrics"
	"github.com/honeycombio/refinery/types"

	"github.com/stretchr/testify/assert"
)

func TestTotalThroughputAddSampleRateKeyToTrace(t *testing.T) {
	const spanCount = 5

	metrics := metrics.MockMetrics{}
	metrics.Start()

	sampler := &TotalThroughputSampler{
		Config: &config.TotalThroughputSamplerConfig{
			FieldList: []string{"http.status_code"},
		},
		Logger:  &logger.NullLogger{},
		Metrics: &metrics,
	}

	config := &config.MockConfig{}
	trace := &types.Trace{}
	for i := 0; i < spanCount; i++ {
		trace.AddSpan(&types.Span{
			Event: &types.Event{
				Data: types.NewPayload(config, map[string]interface{}{
					"http.status_code": "200",
				}),
			},
		})
	}
	sampler.Start()
	rate, keep, reason, key := sampler.GetSampleRate(trace)

	spans := trace.GetSpans()
	assert.Len(t, spans, spanCount, "should have the same number of spans as input")
	assert.Equal(t, uint(1), rate, "sample rate should be 1")
	assert.True(t, keep)
	assert.Equal(t, "totalthroughput", reason)
	assert.Equal(t, "200•,", key)

	assert.Equal(t, int64(1), metrics.CounterIncrements["totalthroughput_num_kept"])
	assert.Equal(t, int64(0), metrics.CounterIncrements["totalthroughput_num_dropped"])
	assert.Equal(t, []float64{1}, metrics.Histograms["totalthroughput_sample_rate"])
	assert.Equal(t, []float64{1}, metrics.Histograms["totalthroughput_sampler_key_cardinality"])
}
