package sample

import (
	"crypto/sha1"
	"encoding/binary"
	"math"

	"github.com/honeycombio/refinery/config"
	"github.com/honeycombio/refinery/logger"
	"github.com/honeycombio/refinery/metrics"
	"github.com/honeycombio/refinery/types"
)

// shardingSalt is a random bit to make sure we don't shard the same as any
// other sharding that uses the trace ID (eg deterministic sharding)
const shardingSalt = "5VQ8l2jE5aJLPVqk"

type DeterministicSampler struct {
	Config  *config.DeterministicSamplerConfig
	Logger  logger.Logger
	Metrics metrics.Metrics

	sampleRate  int
	upperBound  uint32
	metricNames samplerMetricNames
}

func (d *DeterministicSampler) Start() error {
	d.Logger.Debug().Logf("Starting DeterministicSampler")
	defer func() { d.Logger.Debug().Logf("Finished starting DeterministicSampler") }()
	d.sampleRate = d.Config.SampleRate
	// A SampleRate of 1 or less keeps every trace. Clamp it here so a
	// SampleRate of 0 doesn't divide by zero below.
	if d.sampleRate < 1 {
		d.sampleRate = 1
	}
	if d.Metrics == nil {
		d.Metrics = &metrics.NullMetrics{}
	}
	d.metricNames = newSamplerMetricNames("deterministic", d.Metrics)
	// Get the actual upper bound - the largest possible value divided by
	// the sample rate. In the case where the sample rate is 1, this should
	// sample every value.
	d.upperBound = math.MaxUint32 / uint32(d.sampleRate)

	return nil
}

func (d *DeterministicSampler) GetSampleRate(trace *types.Trace) (rate uint, keep bool, reason string, key string) {
	if d.sampleRate <= 1 {
		return 1, true, "deterministic/always", ""
	}
	sum := sha1.Sum([]byte(trace.TraceID + shardingSalt))
	v := binary.BigEndian.Uint32(sum[:4])
	shouldKeep := v <= d.upperBound
	if shouldKeep {
		d.Metrics.Increment(d.metricNames.numKept)
	} else {
		d.Metrics.Increment(d.metricNames.numDropped)
	}

	return uint(d.sampleRate), shouldKeep, "deterministic/chance", ""
}

func (d *DeterministicSampler) GetKeyFields() ([]string, []string) {
	return d.Config.GetSamplingFields(), nil
}
