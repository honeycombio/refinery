package sample

import (
	"fmt"
	"time"

	"github.com/creasty/defaults"
	dynsampler "github.com/honeycombio/dynsampler-go"

	"github.com/honeycombio/refinery/config"
	"github.com/honeycombio/refinery/logger"
	"github.com/honeycombio/refinery/metrics"
	"github.com/honeycombio/refinery/types"
)

// effectiveWindowedThroughputSamplerConfig fills in the defaults that would
// otherwise be applied when the engine is built. See effectiveDynamicSamplerConfig.
func effectiveWindowedThroughputSamplerConfig(c *config.WindowedThroughputSamplerConfig) config.WindowedThroughputSamplerConfig {
	e := *c
	defaults.MustSet(&e)
	// The engine floors the lookback to a whole number of update windows, so a
	// 90s and a 91s lookback over a 2s window are the same engine. A lookback
	// shorter than one window floors to zero, which the engine then replaces
	// with its default, so the default has to be applied after flooring.
	e.LookbackFrequency = e.UpdateFrequency * (e.LookbackFrequency / e.UpdateFrequency)
	if e.LookbackFrequency == 0 {
		e.LookbackFrequency = 30 * e.UpdateFrequency
	}
	return e
}

// windowedThroughputSamplerConfigKey is the config half of the shared-dynsampler key.
func windowedThroughputSamplerConfigKey(c *config.WindowedThroughputSamplerConfig) string {
	e := effectiveWindowedThroughputSamplerConfig(c)
	return fmt.Sprintf("UpdateFrequency=%v,LookbackFrequency=%v,GoalThroughputPerSec=%d,UseClusterSize=%t,FieldList=%q,MaxKeys=%d,UseTraceLength=%t",
		time.Duration(e.UpdateFrequency), time.Duration(e.LookbackFrequency), e.GoalThroughputPerSec, e.UseClusterSize, sortedFieldList(e.FieldList), e.MaxKeys, e.UseTraceLength)
}

// createDynForWindowedThroughputSampler creates a dynsampler for WindowedThroughputSampler
func createDynForWindowedThroughputSampler(c *config.WindowedThroughputSamplerConfig) *dynsampler.WindowedThroughput {
	e := effectiveWindowedThroughputSamplerConfig(c)
	clusterSize := 1 // Will be updated by SetClusterSize if needed

	dynsamplerInstance := &dynsampler.WindowedThroughput{
		GoalThroughputPerSec:      float64(e.GoalThroughputPerSec) / float64(clusterSize),
		UpdateFrequencyDuration:   time.Duration(e.UpdateFrequency),
		LookbackFrequencyDuration: time.Duration(e.LookbackFrequency),
		MaxKeys:                   e.MaxKeys,
	}
	dynsamplerInstance.Start()
	return dynsamplerInstance
}

type WindowedThroughputSampler struct {
	Config  *config.WindowedThroughputSamplerConfig
	Logger  logger.Logger
	Metrics metrics.Metrics

	key                      *traceKey
	keyFields, nonRootFields []string

	dynsampler      *dynsampler.WindowedThroughput
	metricsRecorder *dynsamplerMetricsRecorder
}

func (d *WindowedThroughputSampler) Start() error {
	d.Logger.Debug().Logf("Starting WindowedThroughputSampler")
	defer func() { d.Logger.Debug().Logf("Finished starting WindowedThroughputSampler") }()

	// If dynsampler is not set (e.g., in tests), create it
	if d.dynsampler == nil {
		d.dynsampler = createDynForWindowedThroughputSampler(d.Config)
	}

	d.key = newTraceKey(d.Config.FieldList, d.Config.UseTraceLength)
	d.keyFields, d.nonRootFields = config.GetKeyFields(d.Config.GetSamplingFields())

	if d.metricsRecorder == nil {
		d.metricsRecorder = &dynsamplerMetricsRecorder{
			prefix: "windowedthroughput",
			met:    d.Metrics,
		}
		d.metricsRecorder.RegisterMetrics(d.dynsampler)
	}
	return nil
}

func (d *WindowedThroughputSampler) GetSampleRate(trace *types.Trace) (rate uint, keep bool, reason string, key string) {
	return dynsamplerSampleRate(trace, d.key, d.dynsampler, d.metricsRecorder, d.Logger, "windowedthroughput")
}

func (d *WindowedThroughputSampler) GetKeyFields() ([]string, []string) {
	return d.keyFields, d.nonRootFields
}
