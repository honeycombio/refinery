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

// effectiveEMAThroughputSamplerConfig fills in the defaults that would otherwise
// be applied when the engine is built. See effectiveDynamicSamplerConfig.
func effectiveEMAThroughputSamplerConfig(c *config.EMAThroughputSamplerConfig) config.EMAThroughputSamplerConfig {
	e := *c
	defaults.MustSet(&e)
	// AgeOutValue follows Weight, so it cannot be a static default.
	if e.AgeOutValue == 0 {
		e.AgeOutValue = e.Weight
	}
	return e
}

// emaThroughputSamplerConfigKey is the config half of the shared-dynsampler key.
func emaThroughputSamplerConfigKey(c *config.EMAThroughputSamplerConfig) string {
	e := effectiveEMAThroughputSamplerConfig(c)
	return fmt.Sprintf("GoalThroughputPerSec=%d,UseClusterSize=%t,InitialSampleRate=%d,AdjustmentInterval=%v,Weight=%s,AgeOutValue=%s,BurstMultiple=%s,BurstDetectionDelay=%d,FieldList=%q,MaxKeys=%d,UseTraceLength=%t",
		e.GoalThroughputPerSec, e.UseClusterSize, e.InitialSampleRate, time.Duration(e.AdjustmentInterval), formatFloat(e.Weight), formatFloat(e.AgeOutValue), formatFloat(e.BurstMultiple), e.BurstDetectionDelay, sortedFieldList(e.FieldList), e.MaxKeys, e.UseTraceLength)
}

// createDynForEMAThroughputSampler creates a dynsampler for EMAThroughputSampler
func createDynForEMAThroughputSampler(c *config.EMAThroughputSamplerConfig) *dynsampler.EMAThroughput {
	e := effectiveEMAThroughputSamplerConfig(c)
	clusterSize := 1 // Will be updated by SetClusterSize if needed

	dynsamplerInstance := &dynsampler.EMAThroughput{
		GoalThroughputPerSec: e.GoalThroughputPerSec / clusterSize,
		InitialSampleRate:    e.InitialSampleRate,
		AdjustmentInterval:   time.Duration(e.AdjustmentInterval),
		Weight:               e.Weight,
		AgeOutValue:          e.AgeOutValue,
		BurstDetectionDelay:  e.BurstDetectionDelay,
		BurstMultiple:        e.BurstMultiple,
		MaxKeys:              e.MaxKeys,
	}
	dynsamplerInstance.Start()
	return dynsamplerInstance
}

type EMAThroughputSampler struct {
	Config  *config.EMAThroughputSamplerConfig
	Logger  logger.Logger
	Metrics metrics.Metrics

	key                      *traceKey
	keyFields, nonRootFields []string

	dynsampler      *dynsampler.EMAThroughput
	metricsRecorder *dynsamplerMetricsRecorder
}

func (d *EMAThroughputSampler) Start() error {
	d.Logger.Debug().Logf("Starting EMAThroughputSampler")
	defer func() { d.Logger.Debug().Logf("Finished starting EMAThroughputSampler") }()

	// If dynsampler is not set (e.g., in tests), create it
	if d.dynsampler == nil {
		d.dynsampler = createDynForEMAThroughputSampler(d.Config)
	}

	d.key = newTraceKey(d.Config.FieldList, d.Config.UseTraceLength)
	d.keyFields, d.nonRootFields = config.GetKeyFields(d.Config.GetSamplingFields())

	if d.metricsRecorder == nil {
		d.metricsRecorder = &dynsamplerMetricsRecorder{
			prefix: "emathroughput",
			met:    d.Metrics,
		}
		d.metricsRecorder.RegisterMetrics(d.dynsampler)
	}

	return nil
}

func (d *EMAThroughputSampler) GetSampleRate(trace *types.Trace) (rate uint, keep bool, reason string, key string) {
	return dynsamplerSampleRate(trace, d.key, d.dynsampler, d.metricsRecorder, d.Logger, "emathroughput")
}

func (d *EMAThroughputSampler) GetKeyFields() ([]string, []string) {
	return d.keyFields, d.nonRootFields
}
