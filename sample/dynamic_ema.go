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

// effectiveEMADynamicSamplerConfig fills in the defaults that would otherwise be
// applied when the engine is built. See effectiveDynamicSamplerConfig.
func effectiveEMADynamicSamplerConfig(c *config.EMADynamicSamplerConfig) config.EMADynamicSamplerConfig {
	e := *c
	defaults.MustSet(&e)
	// AgeOutValue follows Weight, so it cannot be a static default.
	if e.AgeOutValue == 0 {
		e.AgeOutValue = e.Weight
	}
	return e
}

// emaDynamicSamplerConfigKey is the config half of the shared-dynsampler key.
func emaDynamicSamplerConfigKey(c *config.EMADynamicSamplerConfig) string {
	e := effectiveEMADynamicSamplerConfig(c)
	return fmt.Sprintf("GoalSampleRate=%d,AdjustmentInterval=%v,Weight=%s,AgeOutValue=%s,BurstMultiple=%s,BurstDetectionDelay=%d,FieldList=%q,MaxKeys=%d,UseTraceLength=%t",
		e.GoalSampleRate, time.Duration(e.AdjustmentInterval), formatFloat(e.Weight), formatFloat(e.AgeOutValue), formatFloat(e.BurstMultiple), e.BurstDetectionDelay, sortedFieldList(e.FieldList), e.MaxKeys, e.UseTraceLength)
}

// createDynForEMADynamicSampler creates a dynsampler for EMADynamicSampler
func createDynForEMADynamicSampler(c *config.EMADynamicSamplerConfig) *dynsampler.EMASampleRate {
	e := effectiveEMADynamicSamplerConfig(c)

	dynsampler := &dynsampler.EMASampleRate{
		GoalSampleRate:             e.GoalSampleRate,
		AdjustmentIntervalDuration: time.Duration(e.AdjustmentInterval),
		Weight:                     e.Weight,
		AgeOutValue:                e.AgeOutValue,
		BurstDetectionDelay:        e.BurstDetectionDelay,
		BurstMultiple:              e.BurstMultiple,
		MaxKeys:                    e.MaxKeys,
	}
	dynsampler.Start()
	return dynsampler
}

type EMADynamicSampler struct {
	Config  *config.EMADynamicSamplerConfig
	Logger  logger.Logger
	Metrics metrics.Metrics

	key                      *traceKey
	keyFields, nonRootFields []string

	dynsampler      *dynsampler.EMASampleRate
	metricsRecorder *dynsamplerMetricsRecorder
}

func (d *EMADynamicSampler) Start() error {
	d.Logger.Debug().Logf("Starting EMADynamicSampler")
	defer func() { d.Logger.Debug().Logf("Finished starting EMADynamicSampler") }()

	// If dynsampler is not set (e.g., in tests), create it
	if d.dynsampler == nil {
		d.dynsampler = createDynForEMADynamicSampler(d.Config)
	}

	d.keyFields, d.nonRootFields = config.GetKeyFields(d.Config.GetSamplingFields())
	d.key = newTraceKey(d.Config.FieldList, d.Config.UseTraceLength)

	if d.metricsRecorder == nil {
		d.metricsRecorder = &dynsamplerMetricsRecorder{
			prefix: "emadynamic",
			met:    d.Metrics,
		}
		d.metricsRecorder.RegisterMetrics(d.dynsampler)
	}
	return nil
}

func (d *EMADynamicSampler) GetSampleRate(trace *types.Trace) (rate uint, keep bool, reason string, key string) {
	return dynsamplerSampleRate(trace, d.key, d.dynsampler, d.metricsRecorder, d.Logger, "emadynamic")
}

func (d *EMADynamicSampler) GetKeyFields() ([]string, []string) {
	return d.keyFields, d.nonRootFields

}
