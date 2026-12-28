package sample

import (
	"fmt"
	"slices"
	"testing"

	"github.com/honeycombio/refinery/config"
	"github.com/honeycombio/refinery/logger"
	"github.com/honeycombio/refinery/metrics"
	"github.com/honeycombio/refinery/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type TestRulesData struct {
	Rules *config.RulesBasedSamplerConfig
	Spans []*types.Span
	// Set to the matching rule's sample rate if the rule matches.
	// Set to the default rate (1) if you expect no rule to match.
	ExpectedRate           uint
	ExpectedKeep           bool
	ExpectedName           string
	ExpectedKeyFields      []string
	ExpectedSamplingFields []string
}

func TestRules(t *testing.T) {
	mockCfg := &config.MockConfig{}
	data := []TestRulesData{
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "int64equals",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.EQ,
								Value:    int64(1),
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": int64(1),
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedRate:           10,
			ExpectedKeyFields:      []string{"test"},
			ExpectedSamplingFields: []string{"test"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "int64greaterthan",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.GT,
								Value:    int64(1),
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": int64(2),
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedRate:           10,
			ExpectedKeyFields:      []string{"test"},
			ExpectedSamplingFields: []string{"test"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "int64lessthan",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.LT,
								Value:    int64(2),
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": int64(1),
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedRate:           10,
			ExpectedKeyFields:      []string{"test"},
			ExpectedSamplingFields: []string{"test"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "int64float64lessthan",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.LT,
								Value:    2.2,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": int64(1),
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedRate:           10,
			ExpectedKeyFields:      []string{"test"},
			ExpectedSamplingFields: []string{"test"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "rule that wont be hit",
						SampleRate: 0,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.GT,
								Value:    2.2,
							},
						},
					},
					{
						Name:       "fallback",
						SampleRate: 10,
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": int64(1),
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedRate:           10,
			ExpectedName:           "fallback",
			ExpectedKeyFields:      []string{"test"},
			ExpectedSamplingFields: []string{"test"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "multiple matches",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.LTE,
								Value:    2.2,
							},
							{
								Field:    "test",
								Operator: config.GTE,
								Value:    2.2,
							},
							{
								Field:    "test_two",
								Operator: config.EQ,
								Value:    true,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test":     2.2,
							"test_two": false,
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test_two": true,
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedRate:           10,
			ExpectedKeyFields:      []string{"test", "test_two"},
			ExpectedSamplingFields: []string{"test", "test_two"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name: "drop",
						Drop: true,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.GT,
								Value:    int64(2),
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": float64(3),
						}),
					},
				},
			},
			ExpectedKeep:           false,
			ExpectedRate:           0,
			ExpectedKeyFields:      []string{"test"},
			ExpectedSamplingFields: []string{"test"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name: "drop everything",
						Drop: true,
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": int64(1),
						}),
					},
				},
			},
			ExpectedKeep:           false,
			ExpectedRate:           0,
			ExpectedKeyFields:      nil,
			ExpectedSamplingFields: nil,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "test multiple rules must all be matched",
						SampleRate: 4,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "first",
								Operator: config.EQ,
								Value:    int64(1),
							},
							{
								Field:    "second",
								Operator: config.EQ,
								Value:    int64(2),
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"first": int64(1),
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"first": int64(1),
						}),
					},
				},
			},
			ExpectedKeep: true,
			// the trace does not match all the rules so we expect the default sample rate
			ExpectedRate:           1,
			ExpectedName:           "no rule matched",
			ExpectedKeyFields:      []string{"first", "second"},
			ExpectedSamplingFields: []string{"first", "second"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "not equal test",
						SampleRate: 4,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "first",
								Operator: config.NEQ,
								Value:    int64(10),
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"first": int64(9),
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedRate:           4,
			ExpectedKeyFields:      []string{"first"},
			ExpectedSamplingFields: []string{"first"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "exists test",
						SampleRate: 4,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "first",
								Operator: config.Exists,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"first": int64(9),
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedRate:           4,
			ExpectedKeyFields:      []string{"first"},
			ExpectedSamplingFields: []string{"first"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "not exists test",
						SampleRate: 4,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "first",
								Operator: "not-exists",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"second": int64(9),
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedRate:           4,
			ExpectedKeyFields:      []string{"first"},
			ExpectedSamplingFields: []string{"first"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "starts with test",
						SampleRate: 4,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "first",
								Operator: config.StartsWith,
								Value:    "honey",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"first": "honeycomb",
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedRate:           4,
			ExpectedKeyFields:      []string{"first"},
			ExpectedSamplingFields: []string{"first"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "contains test",
						SampleRate: 4,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "first",
								Operator: config.Contains,
								Value:    "eyco",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"first": "honeycomb",
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedRate:           4,
			ExpectedKeyFields:      []string{"first"},
			ExpectedSamplingFields: []string{"first"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "does not contain test",
						SampleRate: 4,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "first",
								Operator: config.DoesNotContain,
								Value:    "noteyco",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"first": "honeycomb",
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedRate:           4,
			ExpectedKeyFields:      []string{"first"},
			ExpectedSamplingFields: []string{"first"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "YAMLintgeaterthan",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.GT,
								Value:    int(1),
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": int64(2),
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedRate:           10,
			ExpectedKeyFields:      []string{"test"},
			ExpectedSamplingFields: []string{"test"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "Check that root span is missing",
						Drop:       true,
						SampleRate: 0,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Operator: config.HasRootSpan,
								Value:    false,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"trace.trace_id":  "12345",
							"trace.span_id":   "654321",
							"trace.parent_id": "54321",
							"test":            int64(2),
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"trace.trace_id":  "12345",
							"trace.span_id":   "754321",
							"trace.parent_id": "54321",
							"test":            int64(3),
						}),
					},
				},
			},
			ExpectedName:           "Check that root span is missing",
			ExpectedKeep:           false,
			ExpectedRate:           0,
			ExpectedKeyFields:      nil,
			ExpectedSamplingFields: nil,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "Check that root span is present",
						SampleRate: 99,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Operator: config.HasRootSpan,
								Value:    true,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"trace.trace_id":  "12345",
							"trace.span_id":   "54321",
							"meta.span_count": int64(2),
							"test":            int64(2),
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"trace.trace_id":  "12345",
							"trace.span_id":   "654321",
							"trace.parent_id": "54321",
							"test":            int64(2),
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"trace.trace_id":  "12345",
							"trace.span_id":   "754321",
							"trace.parent_id": "54321",
							"test":            int64(3),
						}),
					},
				},
			},
			ExpectedName:           "Check that root span is present",
			ExpectedKeep:           true,
			ExpectedRate:           99,
			ExpectedKeyFields:      nil,
			ExpectedSamplingFields: nil,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "Search multiple fields (success)",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Fields:   []string{"test", "test2"},
								Operator: config.EQ,
								Value:    int(17),
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test2": int64(17),
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedRate:           10,
			ExpectedKeyFields:      []string{"test", "test2"},
			ExpectedSamplingFields: []string{"test", "test2"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "Search multiple fields (fails)",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Fields:   []string{"test", "test2"},
								Operator: config.EQ,
								Value:    int(17),
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test2": int64(16),
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedName:           "no rule matched",
			ExpectedRate:           1,
			ExpectedKeyFields:      []string{"test", "test2"},
			ExpectedSamplingFields: []string{"test", "test2"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "Multiple fields, multiple values (fails)",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Fields:   []string{"test", "test2"},
								Operator: config.EQ,
								Value:    int(17),
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test":  int64(2),
							"test2": int64(17),
						}),
					},
				},
			},
			ExpectedKeep:           true,
			ExpectedName:           "no rule matched",
			ExpectedRate:           1,
			ExpectedKeyFields:      []string{"test", "test2"},
			ExpectedSamplingFields: []string{"test", "test2"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "Check that the number of descendants is greater than 3",
						SampleRate: 1,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    string(config.NUM_DESCENDANTS),
								Operator: config.GT,
								Value:    int(3),
								Datatype: "int",
							},
						},
						Drop: true,
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"trace.trace_id":  "12345",
							"trace.span_id":   "54322",
							"trace.parent_id": "54321",
							"meta.span_count": int64(2),
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"trace.trace_id":  "12345",
							"trace.span_id":   "654321",
							"trace.parent_id": "54322",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"trace.trace_id":  "12345",
							"trace.span_id":   "754321",
							"trace.parent_id": "54322",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"trace.trace_id":  "12345",
							"trace.span_id":   "754321",
							"trace.parent_id": "54322",
						}),
					},
				},
			},
			ExpectedName:           "Check that the number of descendants is greater than 3",
			ExpectedKeep:           false,
			ExpectedRate:           1,
			ExpectedKeyFields:      nil,
			ExpectedSamplingFields: []string{"?.NUM_DESCENDANTS"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "Check that the number of descendants is less than 3",
						SampleRate: 1,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    string(config.NUM_DESCENDANTS),
								Operator: config.LT,
								Value:    int(3),
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"trace.trace_id":  "12345",
							"trace.span_id":   "54322",
							"trace.parent_id": "54321",
							"meta.span_count": int64(2),
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"trace.trace_id":  "12345",
							"trace.span_id":   "654321",
							"trace.parent_id": "54322",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"trace.trace_id":  "12345",
							"trace.span_id":   "754321",
							"trace.parent_id": "54322",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"trace.trace_id":  "12345",
							"trace.span_id":   "754321",
							"trace.parent_id": "54322",
						}),
					},
				},
			},
			ExpectedName:           "no rule matched",
			ExpectedKeep:           true,
			ExpectedRate:           1,
			ExpectedKeyFields:      nil,
			ExpectedSamplingFields: []string{"?.NUM_DESCENDANTS"},
		},
	}

	testMetrics := &metrics.MockMetrics{}
	testMetrics.Start()

	for _, d := range data {
		for _, rule := range d.Rules.Rules {
			for _, cond := range rule.Conditions {
				err := cond.Init()
				assert.NoError(t, err, "error in "+rule.Name)
			}
		}
		sampler := &RulesBasedSampler{
			Config:  d.Rules,
			Logger:  &logger.NullLogger{},
			Metrics: testMetrics,
		}

		trace := &types.Trace{}

		for _, span := range d.Spans {
			trace.AddSpan(span)
			if span.Data.Get("trace.parent_id") == nil {
				trace.RootSpan = span
			}
		}

		sampler.Start()
		rate, keep, reason, key := sampler.GetSampleRate(trace)

		assert.Equal(t, d.ExpectedRate, rate, d.Rules)
		name := d.ExpectedName
		if name == "" {
			name = d.Rules.Rules[0].Name
		}
		assert.Contains(t, reason, name)
		assert.Equal(t, "", key)

		samplingFields := sampler.Config.GetSamplingFields()
		slices.Sort(samplingFields)
		assert.Equal(t, d.ExpectedSamplingFields, samplingFields)
		allFields, nonRootFields := sampler.GetKeyFields()
		slices.Sort(allFields)
		assert.Equal(t, d.ExpectedKeyFields, allFields)
		assert.Equal(t, d.ExpectedKeyFields, nonRootFields)

		// we can only test when we don't expect to keep the trace
		if !d.ExpectedKeep {
			assert.Equal(t, d.ExpectedKeep, keep, d.Rules)
		}
	}
}

func TestRulesWithNestedFields(t *testing.T) {
	// TODO test this with serialized msgpack as well, we want to make sure the behavior is equivalent.
	mockCfg := &config.MockConfig{}
	data := []TestRulesData{
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "nested field",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test.test1",
								Operator: config.EQ,
								Value:    "a",
							},
						},
					},
				},
				CheckNestedFields: true,
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": map[string]interface{}{
								"test1": "a",
							},
						}),
					},
				},
			},
			ExpectedKeep:      true,
			ExpectedRate:      10,
			ExpectedKeyFields: []string{"test.test1"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "field not nested",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test.test1",
								Operator: config.EQ,
								Value:    "a",
							},
						},
					},
				},
				CheckNestedFields: true,
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test.test1": "a",
						}),
					},
				},
			},
			ExpectedKeep:      true,
			ExpectedRate:      10,
			ExpectedKeyFields: []string{"test.test1"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "not exists test",
						SampleRate: 4,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test.test1",
								Operator: "not-exists",
							},
						},
					},
				},
				CheckNestedFields: true,
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": map[string]interface{}{
								"test2": "b",
							},
						}),
					},
				},
			},
			ExpectedKeep:      true,
			ExpectedRate:      4,
			ExpectedKeyFields: []string{"test.test1"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "do not check nested",
						SampleRate: 4,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test.test1",
								Operator: config.Exists,
							},
						},
					},
				},
				CheckNestedFields: false,
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": map[string]interface{}{
								"test1": "a",
							},
						}),
					},
				},
			},
			ExpectedKeep:      true,
			ExpectedRate:      1,
			ExpectedName:      "no rule matched",
			ExpectedKeyFields: []string{"test.test1"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "nested fields",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Fields:   []string{"test.test1", "test.test2"},
								Operator: config.EQ,
								Value:    "a",
							},
						},
					},
				},
				CheckNestedFields: true,
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": map[string]interface{}{
								"test2": "a",
							},
						}),
					},
				},
			},
			ExpectedKeep:      true,
			ExpectedRate:      10,
			ExpectedKeyFields: []string{"test.test1", "test.test2"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "dotted nested field",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "http.request.headers.User-Agent",
								Operator: config.EQ,
								Value:    "curl",
							},
						},
					},
				},
				CheckNestedFields: true,
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.request.headers": map[string]interface{}{
								"User-Agent": "curl",
							},
						}),
					},
				},
			},
			ExpectedKeep:      true,
			ExpectedRate:      10,
			ExpectedKeyFields: []string{"http.request.headers.User-Agent"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "dotted nested field deeper path",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "x.y.a.b",
								Operator: config.EQ,
								Value:    "curl",
							},
						},
					},
				},
				CheckNestedFields: true,
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"x.y": map[string]interface{}{
								"a": map[string]interface{}{
									"b": "curl",
								},
							},
						}),
					},
				},
			},
			ExpectedKeep:      true,
			ExpectedRate:      10,
			ExpectedKeyFields: []string{"x.y.a.b"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "dotted nested field with sibling prefix",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "http.request.headers.User-Agent",
								Operator: config.EQ,
								Value:    "curl",
							},
						},
					},
				},
				CheckNestedFields: true,
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.request": map[string]interface{}{
								"id": "1",
							},
							"http.request.headers": map[string]interface{}{
								"User-Agent": "curl",
							},
						}),
					},
				},
			},
			ExpectedKeep:      true,
			ExpectedRate:      10,
			ExpectedKeyFields: []string{"http.request.headers.User-Agent"},
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "dotted nested field missing key",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "http.request.headers.Host",
								Operator: config.EQ,
								Value:    "example.com",
							},
						},
					},
				},
				CheckNestedFields: true,
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.request.headers": map[string]interface{}{
								"User-Agent": "curl",
							},
						}),
					},
				},
			},
			ExpectedKeep:      true,
			ExpectedRate:      1,
			ExpectedName:      "no rule matched",
			ExpectedKeyFields: []string{"http.request.headers.Host"},
		},
	}

	testMetrics := &metrics.MockMetrics{}
	testMetrics.Start()

	for _, d := range data {
		t.Run(d.Rules.Rules[0].Name, func(t *testing.T) {
			for _, rule := range d.Rules.Rules {
				for _, cond := range rule.Conditions {
					err := cond.Init()
					assert.NoError(t, err, "error in "+rule.Name)
				}
			}
			sampler := &RulesBasedSampler{
				Config:  d.Rules,
				Logger:  &logger.NullLogger{},
				Metrics: testMetrics,
			}

			trace := &types.Trace{}

			for _, span := range d.Spans {
				trace.AddSpan(span)
			}

			sampler.Start()
			rate, keep, reason, key := sampler.GetSampleRate(trace)

			assert.Equal(t, d.ExpectedRate, rate, d.Rules)
			name := d.ExpectedName
			if name == "" {
				name = d.Rules.Rules[0].Name
			}
			assert.Contains(t, reason, name)
			assert.Equal(t, "", key)

			keyFields, nonRootFields := sampler.GetKeyFields()
			slices.Sort(keyFields)
			assert.Equal(t, d.ExpectedKeyFields, keyFields)
			assert.Equal(t, d.ExpectedKeyFields, nonRootFields)
			// we can only test when we don't expect to keep the trace
			if !d.ExpectedKeep {
				assert.Equal(t, d.ExpectedKeep, keep, d.Rules)
			}
		})
	}
}

func TestRulesWithNestedRootFields(t *testing.T) {
	mockCfg := &config.MockConfig{}

	testCases := []struct {
		name      string
		scope     string
		fields    []string
		value     string
		noRoot    bool
		wantMatch bool
	}{
		{
			name:      "root prefixed nested field",
			fields:    []string{"root.http.method"},
			value:     "GET",
			wantMatch: true,
		},
		{
			name:      "root prefixed nested field, span scope",
			scope:     "span",
			fields:    []string{"root.http.method"},
			value:     "GET",
			wantMatch: true,
		},
		{
			name:      "root prefixed nested field does not match child spans",
			fields:    []string{"root.db.system"},
			value:     "postgres",
			wantMatch: false,
		},
		{
			name:      "nested field listed before a root prefixed field",
			scope:     "span",
			fields:    []string{"db.system", "root.http.method"},
			value:     "postgres",
			wantMatch: true,
		},
		{
			name:      "root prefixed nested field is skipped when the trace has no root span",
			scope:     "span",
			fields:    []string{"root.http.method"},
			value:     "GET",
			noRoot:    true,
			wantMatch: false,
		},
		{
			name:      "later nested field still matches when the trace has no root span",
			scope:     "span",
			fields:    []string{"root.http.method", "db.system"},
			value:     "postgres",
			noRoot:    true,
			wantMatch: true,
		},
		{
			name:      "root prefixed dotted nested field",
			fields:    []string{"root.http.request.headers.User-Agent"},
			value:     "curl",
			wantMatch: true,
		},
		{
			name:      "root prefixed dotted nested field missing key",
			fields:    []string{"root.http.request.headers.Host"},
			value:     "example.com",
			wantMatch: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			rules := &config.RulesBasedSamplerConfig{
				CheckNestedFields: true,
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "nested",
						SampleRate: 10,
						Scope:      tc.scope,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Fields:   tc.fields,
								Operator: config.EQ,
								Value:    tc.value,
							},
						},
					},
				},
			}
			for _, cond := range rules.Rules[0].Conditions {
				require.NoError(t, cond.Init())
			}

			root := &types.Span{
				Event: &types.Event{
					Data: types.NewPayload(mockCfg, map[string]interface{}{
						"http": map[string]interface{}{"method": "GET"},
						"http.request.headers": map[string]interface{}{
							"User-Agent": "curl",
						},
					}),
				},
			}
			child := &types.Span{
				Event: &types.Event{
					Data: types.NewPayload(mockCfg, map[string]interface{}{
						"db": map[string]interface{}{"system": "postgres"},
					}),
				},
			}
			trace := &types.Trace{}
			trace.AddSpan(root)
			trace.AddSpan(child)
			if !tc.noRoot {
				trace.RootSpan = root
			}

			sampler := &RulesBasedSampler{
				Config:  rules,
				Logger:  &logger.NullLogger{},
				Metrics: &metrics.NullMetrics{},
			}
			require.NoError(t, sampler.Start())

			rate, _, reason, _ := sampler.GetSampleRate(trace)
			if tc.wantMatch {
				assert.Equal(t, uint(10), rate)
				assert.Contains(t, reason, "nested")
			} else {
				assert.Equal(t, uint(1), rate)
				assert.Equal(t, "no rule matched", reason)
			}
		})
	}
}

func TestRulesWithDynamicSampler(t *testing.T) {
	mockCfg := &config.MockConfig{}
	data := []TestRulesData{
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name: "downstream-dynamic",
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "rule_test",
								Operator: config.EQ,
								Value:    int64(1),
							},
						},
						Sampler: &config.RulesBasedDownstreamSampler{
							DynamicSampler: &config.DynamicSamplerConfig{
								SampleRate: 10,
								FieldList:  []string{"http.status_code"},
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"rule_test":        int64(1),
							"http.status_code": "200",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"rule_test":        int64(1),
							"http.status_code": "200",
						}),
					},
				},
			},
			ExpectedKeep:      true,
			ExpectedRate:      10,
			ExpectedKeyFields: []string{"http.status_code", "rule_test"},
		},
	}

	for _, d := range data {
		for _, rule := range d.Rules.Rules {
			for _, cond := range rule.Conditions {
				err := cond.Init()
				assert.NoError(t, err, "error in "+rule.Name)
			}
		}

		// Create SamplerFactory for downstream samplers
		mockMetrics := &metrics.MockMetrics{}
		mockMetrics.Start()
		samplerFactory := &SamplerFactory{
			Logger:  &logger.NullLogger{},
			Metrics: mockMetrics,
		}
		err := samplerFactory.Start()
		require.NoError(t, err)
		defer samplerFactory.Stop()

		sampler := &RulesBasedSampler{
			Config:         d.Rules,
			Logger:         &logger.NullLogger{},
			Metrics:        mockMetrics,
			SamplerFactory: samplerFactory,
		}

		trace := &types.Trace{}

		for _, span := range d.Spans {
			trace.AddSpan(span)
		}

		sampler.Start()
		rate, keep, reason, key := sampler.GetSampleRate(trace)

		assert.Equal(t, d.ExpectedRate, rate, d.Rules)
		name := d.ExpectedName
		if name == "" {
			name = d.Rules.Rules[0].Name
		}
		assert.Contains(t, reason, name)
		assert.Equal(t, "200•,", key)

		keyFields, nonRootFields := sampler.GetKeyFields()
		slices.Sort(keyFields)
		assert.Equal(t, d.ExpectedKeyFields, keyFields)
		assert.Equal(t, d.ExpectedKeyFields, nonRootFields)

		// we can only test when we don't expect to keep the trace
		if !d.ExpectedKeep {
			assert.Equal(t, d.ExpectedKeep, keep, d.Rules)
		}

		spans := trace.GetSpans()
		assert.Len(t, spans, len(d.Spans), "should have the same number of spans as input")
	}
}

func TestRulesWithEMADynamicSampler(t *testing.T) {
	mockCfg := &config.MockConfig{}
	data := []TestRulesData{
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name: "downstream-dynamic",
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "rule_test",
								Operator: config.EQ,
								Value:    int64(1),
							},
						},
						Sampler: &config.RulesBasedDownstreamSampler{
							EMADynamicSampler: &config.EMADynamicSamplerConfig{
								GoalSampleRate: 10,
								FieldList:      []string{"http.status_code"},
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"rule_test":        int64(1),
							"http.status_code": "200",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"rule_test":        int64(1),
							"http.status_code": "200",
						}),
					},
				},
			},
			ExpectedKeep:      true,
			ExpectedRate:      10,
			ExpectedKeyFields: []string{"http.status_code", "rule_test"},
		},
	}

	for _, d := range data {
		for _, rule := range d.Rules.Rules {
			for _, cond := range rule.Conditions {
				err := cond.Init()
				assert.NoError(t, err, "error in "+rule.Name)
			}
		}

		// Create SamplerFactory for downstream samplers
		mockMetrics := &metrics.MockMetrics{}
		mockMetrics.Start()
		samplerFactory := &SamplerFactory{
			Logger:  &logger.NullLogger{},
			Metrics: mockMetrics,
		}
		err := samplerFactory.Start()
		require.NoError(t, err)
		defer samplerFactory.Stop()

		sampler := &RulesBasedSampler{
			Config:         d.Rules,
			Logger:         &logger.NullLogger{},
			Metrics:        mockMetrics,
			SamplerFactory: samplerFactory,
		}

		trace := &types.Trace{}

		for _, span := range d.Spans {
			trace.AddSpan(span)
		}

		sampler.Start()
		rate, keep, reason, key := sampler.GetSampleRate(trace)

		assert.Equal(t, d.ExpectedRate, rate, d.Rules)
		name := d.ExpectedName
		if name == "" {
			name = d.Rules.Rules[0].Name
		}
		assert.Contains(t, reason, name)
		assert.Equal(t, "200•,", key)

		keyFields, nonRootFields := sampler.GetKeyFields()
		slices.Sort(keyFields)
		assert.Equal(t, d.ExpectedKeyFields, keyFields)
		assert.Equal(t, d.ExpectedKeyFields, nonRootFields)
		// we can only test when we don't expect to keep the trace
		if !d.ExpectedKeep {
			assert.Equal(t, d.ExpectedKeep, keep, d.Rules)
		}

		spans := trace.GetSpans()
		assert.Len(t, spans, len(d.Spans), "should have the same number of spans as input")
	}
}

func TestRuleMatchesSpanMatchingSpan(t *testing.T) {
	mockCfg := &config.MockConfig{}
	testCases := []struct {
		name           string
		spans          []*types.Span
		keepSpanScope  bool
		keepTraceScope bool
	}{
		{
			name:           "all conditions match single span",
			keepSpanScope:  true,
			keepTraceScope: true,
			spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"rule_test":        int64(1),
							"http.status_code": "200",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"rule_test":        int64(5),
							"http.status_code": "500",
						}),
					},
				},
			},
		},
		{
			name:           "all conditions do not match single span",
			keepSpanScope:  false,
			keepTraceScope: true,
			spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"rule_test":        int64(1),
							"http.status_code": "500",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"rule_test":        int64(5),
							"http.status_code": "200",
						}),
					},
				},
			},
		},
	}

	testMetrics := &metrics.MockMetrics{}
	testMetrics.Start()

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			for _, scope := range []string{"span", "trace"} {
				sampler := &RulesBasedSampler{
					Config: &config.RulesBasedSamplerConfig{
						Rules: []*config.RulesBasedSamplerRule{
							{
								Name:       "Rule to match span",
								Scope:      scope,
								SampleRate: 1,
								Conditions: []*config.RulesBasedSamplerCondition{
									{
										Field:    "rule_test",
										Operator: config.EQ,
										Value:    int64(1),
									},
									{
										Field:    "http.status_code",
										Operator: config.EQ,
										Value:    "200",
									},
								},
							},
							{
								Name:       "Default rule",
								Drop:       true,
								SampleRate: 1,
							},
						},
					},
					Logger:  &logger.NullLogger{},
					Metrics: testMetrics,
				}
				for _, s := range sampler.samplers {
					for _, rule := range s.(*RulesBasedSampler).Config.Rules {
						for _, cond := range rule.Conditions {
							err := cond.Init()
							assert.NoError(t, err, "error in "+rule.Name)
						}
					}
				}

				trace := &types.Trace{}

				for _, span := range tc.spans {
					trace.AddSpan(span)
				}

				sampler.Start()
				rate, keep, _, _ := sampler.GetSampleRate(trace)

				assert.Equal(t, uint(1), rate, rate)
				if scope == "span" {
					assert.Equal(t, tc.keepSpanScope, keep, keep)
				} else {
					assert.Equal(t, tc.keepTraceScope, keep, keep)
				}
			}
		})
	}
}

func TestRulesDatatypes(t *testing.T) {
	mockCfg := &config.MockConfig{}
	data := []TestRulesData{
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "int64Unchanged",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.EQ,
								Value:    int64(1),
								Datatype: "int",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": int64(1),
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "floatUnchanged",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.EQ,
								Value:    float64(1.01),
								Datatype: "float",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": float64(1.01),
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "stringUnchanged",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.EQ,
								Value:    "foo",
								Datatype: "string",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": "foo",
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "boolUnchanged",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.EQ,
								Value:    "true",
								Datatype: "string",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": true,
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "bool",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.EQ,
								Value:    true,
								Datatype: "bool",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": true,
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "boolShouldChangeToFalse",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.Contains,
								Value:    "ru",
								Datatype: "string",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": true,
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "intToFloat",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.EQ,
								Value:    int64(10),
								Datatype: "int",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": 10.,
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "floatToInt",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.LT,
								Value:    float64(100.01),
								Datatype: "float",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": 100,
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "invalidConfigComparesStringWithInt",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.EQ,
								Value:    "500",
								Datatype: "string",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": "500",
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "stringToInt",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.EQ,
								Value:    500,
								Datatype: "int",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": "500",
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "intToString",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.GT,
								Value:    "1",
								Datatype: "string",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": 2,
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "floatToString",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.GT,
								Value:    "10.3",
								Datatype: "string",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": 9.3, // "9.3" is greater than "10.3" when compared as a string
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "stringToFloat",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.LTE,
								Value:    4.13,
								Datatype: "float",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": "4.13",
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "stringToFloatInvalid",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.GTE,
								Value:    4.13,
								Datatype: "float",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": "fourPointOneThree",
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 1,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "stringNotEqual",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.NEQ,
								Value:    "notRightValue",
								Datatype: "string",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": "rightValue",
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "toStringNotEqual",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.NEQ,
								Value:    "667",
								Datatype: "string",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": 777,
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "intsNotEqual",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.NEQ,
								Value:    int64(1),
								Datatype: "int",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": int64(11),
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "regexp1",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.MatchesRegexp,
								Value:    "^[0-9]+$",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": int64(123),
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "regexpWholeStringFail",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.MatchesRegexp,
								Value:    "^[0-9]+$",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": "abc",
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 1,
		},
	}

	testMetrics := &metrics.MockMetrics{}
	testMetrics.Start()

	for _, d := range data {
		t.Run(d.Rules.Rules[0].Name, func(t *testing.T) {
			sampler := &RulesBasedSampler{
				Config:  d.Rules,
				Logger:  &logger.NullLogger{},
				Metrics: testMetrics,
			}

			sampler.Start()

			trace := &types.Trace{}

			for _, span := range d.Spans {
				trace.AddSpan(span)
			}

			rate, keep, _, _ := sampler.GetSampleRate(trace)
			assert.Equal(t, d.ExpectedRate, rate, d.Rules)
			// because keep depends on sampling rate, we can only test expectedKeep when it should be false
			if !d.ExpectedKeep {
				assert.Equal(t, d.ExpectedKeep, keep, d.Rules)
			}
		})
	}
}

func TestRegexpRules(t *testing.T) {
	mockCfg := &config.MockConfig{}
	testdata := []struct {
		re      string
		value   any
		rate    uint
		wantErr bool
	}{
		{`\d+`, "abc", 1, false},
		{`\d+`, "123", 10, false},
		{`^\d+$`, "123abc", 1, false},
		{`^\d+`, "123abc", 10, false},
		{`\d+$`, "123abc", 1, false},
		{`\d+`, 123, 10, false},
		{`/foo/bar/[a-z]+`, "/foo/bar/abc", 10, false},
		{`/foo/bar/[a-z]+`, "/foo/bar/123", 1, false},
		{`[a-z+`, "/foo/bar/123", 1, true},
	}

	testMetrics := &metrics.MockMetrics{}
	testMetrics.Start()

	for i, d := range testdata {
		name := fmt.Sprintf("regexp-%d", i)
		t.Run(name, func(t *testing.T) {
			rules := &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       name,
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "test",
								Operator: config.MatchesRegexp,
								Value:    d.re,
							},
						},
					},
				},
			}
			for _, rule := range rules.Rules {
				err := rule.Conditions[0].Init()
				if d.wantErr != (err != nil) {
					t.Errorf("parse error = %v, wantErr %v", err, d.wantErr)
				}
			}

			sampler := &RulesBasedSampler{
				Config:  rules,
				Logger:  &logger.NullLogger{},
				Metrics: testMetrics,
			}

			sampler.Start()

			trace := &types.Trace{}

			spans := []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": d.value,
						}),
					},
				},
			}

			for _, span := range spans {
				trace.AddSpan(span)
			}

			rate, _, _, _ := sampler.GetSampleRate(trace)
			assert.Equal(t, d.rate, rate, d)
		})
	}
}

func TestRulesWithDeterministicSampler(t *testing.T) {
	mockCfg := &config.MockConfig{}
	data := []TestRulesData{
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name: "downstream-deterministic",
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "rule_test",
								Operator: "=",
								Value:    int64(1),
							},
						},
						Sampler: &config.RulesBasedDownstreamSampler{
							DeterministicSampler: &config.DeterministicSamplerConfig{
								SampleRate: 10,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"rule_test":        int64(1),
							"http.status_code": "200",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"rule_test":        int64(1),
							"http.status_code": "200",
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
		},
	}

	for _, d := range data {
		for _, rule := range d.Rules.Rules {
			for _, cond := range rule.Conditions {
				err := cond.Init()
				assert.NoError(t, err, "error in "+rule.Name)
			}
		}

		// Create SamplerFactory for downstream samplers
		mockMetrics := &metrics.MockMetrics{}
		mockMetrics.Start()
		samplerFactory := &SamplerFactory{
			Logger:  &logger.NullLogger{},
			Metrics: mockMetrics,
		}
		err := samplerFactory.Start()
		require.NoError(t, err)
		defer samplerFactory.Stop()

		sampler := &RulesBasedSampler{
			Config:         d.Rules,
			Logger:         &logger.NullLogger{},
			Metrics:        mockMetrics,
			SamplerFactory: samplerFactory,
		}

		trace := &types.Trace{}

		for _, span := range d.Spans {
			trace.AddSpan(span)
		}

		sampler.Start()
		rate, keep, reason, key := sampler.GetSampleRate(trace)
		assert.Equal(t, "", key)

		assert.Equal(t, d.ExpectedRate, rate, d.Rules)
		name := d.ExpectedName
		if name == "" {
			name = d.Rules.Rules[0].Name
		}
		assert.Contains(t, reason, name)

		// we can only test when we don't expect to keep the trace
		if !d.ExpectedKeep {
			assert.Equal(t, d.ExpectedKeep, keep, d.Rules)
		}

		spans := trace.GetSpans()
		assert.Len(t, spans, len(d.Spans), "should have the same number of spans as input")
	}
}

func TestRulesRootSpanContext(t *testing.T) {
	mockCfg := &config.MockConfig{}
	data := []TestRulesData{
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "root span matches",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "root.test",
								Operator: config.Exists,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					TraceID: "123testABC", // I am root.
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": "foo",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.status_code": "200",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test1": 1,
							"test2": 2.2,
							"test3": "foo",
						}),
					},
				},
			},
			ExpectedKeep: false,
			ExpectedRate: 10,
			ExpectedName: "root span matches",
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "root prefix condition matches, others don't",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "root.test",
								Operator: config.Exists,
							},
							{
								Field:    "anotherField",
								Operator: config.EQ,
								Value:    "bar",
								Datatype: "string",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					TraceID: "123testABC", // I am root.
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": "foo",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.status_code": "200",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test1": 1,
							"test2": 2.2,
							"test3": "foo",
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 1,
			ExpectedName: "no rule matched",
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "all conditions match",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "root.test",
								Operator: config.Exists,
							},
							{
								Field:    "anotherField",
								Operator: config.GT,
								Value:    1.0,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					TraceID: "123testABC", // I am root.
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test":         "foo",
							"anotherField": 3.5,
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.status_code": "200",
							"anotherField":     1.1,
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test1": 1,
							"test2": 2.2,
							"test3": "foo",
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 10,
			ExpectedName: "all conditions match",
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "two root conditions, only one matches",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "root.test",
								Operator: config.Exists,
							},
							{
								Field:    "root.nope",
								Operator: config.Exists,
							},
							{
								Field:    "anotherField",
								Operator: config.LT,
								Value:    100,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					TraceID: "123testABC", // I am root.
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test":         "foo",
							"anotherField": 50,
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.status_code": "200",
							"anotherField":     10,
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test1": 1,
							"test2": 2.2,
							"test3": "foo",
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 1,
			ExpectedName: "no rule matched",
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "two root conditions, only one matches, reversed",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "anotherField",
								Operator: config.LT,
								Value:    100,
							},
							{
								Field:    "root.test",
								Operator: config.Exists,
							},
							{
								Field:    "root.nope",
								Operator: config.Exists,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					TraceID: "123testABC", // I am root.
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test":         "foo",
							"anotherField": 50,
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.status_code": "200",
							"anotherField":     10,
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test1": 1,
							"test2": 2.2,
							"test3": "foo",
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 1,
			ExpectedName: "no rule matched",
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "span matches, root does not match",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "root.test",
								Operator: config.Contains,
								Value:    "foo",
								Datatype: "string",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					TraceID: "123testABC", // I am root.
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": "nope", // I am the root span that does not match.
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.status_code": "200",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test":  "foo", // I am the span that almost matches, but I'm not root.
							"test1": 1,
							"test2": 2.2,
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 1,
			ExpectedName: "no rule matched",
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "root does not match, spans do not match",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Field:    "root.test",
								Operator: config.Contains,
								Value:    "foo",
								Datatype: "string",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					TraceID: "123testABC", // I am root.
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": "nope",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.status_code": "200",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test":  "nope",
							"test1": 1,
							"test2": 2.2,
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 1,
			ExpectedName: "no rule matched",
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "root doesn't match, next span doesn't match, third span matches",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Fields:   []string{"http.status_code", "root.http.status_code"},
								Operator: config.EQ,
								Value:    "500",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					TraceID: "123testABC", // I am root.
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": "nope",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.status_code": "200",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.status_code": "500",
						}),
					},
				},
			},
			ExpectedKeep: false,
			ExpectedRate: 10,
			ExpectedName: "root doesn't match, next span doesn't match, third span matches",
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "root doesn't match, next span doesn't match, third span matches, reversed",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Fields:   []string{"root.http.status_code", "http.status_code"},
								Operator: config.EQ,
								Value:    "500",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					TraceID: "123testABC", // I am root.
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"test": "nope",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.status_code": "200",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.status_code": "500",
						}),
					},
				},
			},
			ExpectedKeep: false,
			ExpectedRate: 10,
			ExpectedName: "root doesn't match, next span doesn't match, third span matches, reversed",
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "no root span",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Fields:   []string{"root.http.status_code"},
								Operator: config.EQ,
								Value:    "500",
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.status_code": "200",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"http.status_code": "500",
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 1,
			ExpectedName: "no rule matched",
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "no root span with multiple fields",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Fields:   []string{"root.foo", "foo"},
								Operator: config.EQ,
								Value:    100.01,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"foo": 100.01,
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"foo": 99.1,
							"bar": 100.10,
						}),
					},
				},
			},
			ExpectedKeep: false,
			ExpectedRate: 10,
			ExpectedName: "no root span with multiple fields",
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "no root span, checking other spans in trace",
						SampleRate: 10,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Fields:   []string{"root.foo", "foo"},
								Operator: config.EQ,
								Value:    true,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"foo": true,
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"foo": true,
						}),
					},
				},
			},
			ExpectedKeep: false,
			ExpectedRate: 10,
			ExpectedName: "no root span, checking other spans in trace",
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "NotExists🦶🔫/root span exists, rule uses has-root-span guard, field is missing",
						SampleRate: 2,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Operator: config.HasRootSpan,
								Value:    true,
							},
							{
								Field:    "root.service.name",
								Operator: config.NotExists,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					TraceID: "abc123",
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"name.of.service": "is not service.name!",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"foo": true,
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 2,
			ExpectedName: "NotExists🦶🔫/root span exists, rule uses has-root-span guard, field is missing",
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "NotExists🦶🔫/root span exists, rule uses has-root-span guard, field is present",
						SampleRate: 2,
						Conditions: []*config.RulesBasedSamplerCondition{
							{
								Operator: config.HasRootSpan,
								Value:    true,
							},
							{
								Field:    "root.service.name",
								Operator: config.NotExists,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					TraceID: "abc123",
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"service.name": "totally present",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"foo": true,
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 1,
			ExpectedName: "no rule matched",
		},
		{
			Rules: &config.RulesBasedSamplerConfig{
				Rules: []*config.RulesBasedSamplerRule{
					{
						Name:       "NotExists🦶🔫/no root span, no has-root-span guard (not recommended!)",
						SampleRate: 2,
						Conditions: []*config.RulesBasedSamplerCondition{
							// note: no HasRootSpan guard condition to confirm presence of a root span!
							{
								Field:    "root.service.name",
								Operator: config.NotExists,
							},
						},
					},
				},
			},
			Spans: []*types.Span{
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"service.name": "no trace id on this test span, so it's not root",
						}),
					},
				},
				{
					Event: &types.Event{
						Data: types.NewPayload(mockCfg, map[string]interface{}{
							"foo": true,
						}),
					},
				},
			},
			ExpectedKeep: true,
			ExpectedRate: 2,
			ExpectedName: "NotExists🦶🔫/no root span, no has-root-span guard (not recommended!)",
		},
	}

	testMetrics := &metrics.MockMetrics{}
	testMetrics.Start()

	for _, d := range data {
		t.Run(d.Rules.Rules[0].Name, func(t *testing.T) {
			sampler := &RulesBasedSampler{
				Config:  d.Rules,
				Logger:  &logger.NullLogger{},
				Metrics: testMetrics,
			}

			sampler.Start()

			trace := &types.Trace{}
			for _, span := range d.Spans {
				trace.AddSpan(span)
				// We declare which span is the root span in the test cases by setting the traceID.
				if span.TraceID != "" {
					require.Nil(t, trace.RootSpan, "Only set the trace ID on one span in a test case to designate which is the root. This test case appears to have multiple spans with trace IDs set.")
					trace.RootSpan = span
				}
			}

			spans := trace.GetSpans()
			assert.Len(t, spans, len(d.Spans), "should have the same number of spans as input")

			rate, _, reason, key := sampler.GetSampleRate(trace)
			assert.Equal(t, "", key)

			assert.Equal(t, d.ExpectedRate, rate, d.Rules)
			name := d.ExpectedName
			if name == "" {
				name = d.Rules.Rules[0].Name
			}
			assert.Contains(t, reason, name)
		})
	}
}

// TestRulesBasedSamplerGivesEachRuleItsOwnDynsampler tests that two rules with
// identical downstream sampler configs get their own engine, so that each rule
// gets the throughput goal it asked for instead of sharing one budget.
func TestRulesBasedSamplerGivesEachRuleItsOwnDynsampler(t *testing.T) {
	mockCfg := &config.MockConfig{}

	// Create a SamplerFactory for shared dynsampler management
	mockMetrics := &metrics.MockMetrics{}
	mockMetrics.Start()
	samplerFactory := &SamplerFactory{
		Logger:  &logger.NullLogger{},
		Metrics: mockMetrics,
	}
	err := samplerFactory.Start()
	require.NoError(t, err)
	defer samplerFactory.Stop()

	sampleRate := int64(10)
	// Create two identical downstream sampler configs
	downstreamConfig := &config.RulesBasedDownstreamSampler{
		DynamicSampler: &config.DynamicSamplerConfig{
			SampleRate: sampleRate,
			FieldList:  []string{"service.name"},
		},
	}

	// Test that RulesBasedSampler uses shared dynsamplers
	rulesConfig := &config.RulesBasedSamplerConfig{
		Rules: []*config.RulesBasedSamplerRule{
			{
				Name: "test-rule-1",
				Conditions: []*config.RulesBasedSamplerCondition{
					{
						Field:    "rule_test",
						Operator: config.EQ,
						Value:    int64(1),
					},
				},
				Sampler: downstreamConfig,
			},
			{
				Name: "test-rule-2",
				Conditions: []*config.RulesBasedSamplerCondition{
					{
						Field:    "rule_test",
						Operator: config.EQ,
						Value:    int64(2),
					},
				},
				Sampler: downstreamConfig, // Same config as rule-1
			},
		},
	}

	// Create RulesBasedSampler with SamplerFactory
	rulesSampler := &RulesBasedSampler{
		Config:         rulesConfig,
		Logger:         &logger.NullLogger{},
		Metrics:        mockMetrics,
		SamplerFactory: samplerFactory,
	}

	// Initialize conditions
	for _, rule := range rulesConfig.Rules {
		for _, cond := range rule.Conditions {
			err := cond.Init()
			require.NoError(t, err)
		}
	}

	err = rulesSampler.Start()
	require.NoError(t, err)

	// Create test trace that will match rule-1
	trace1 := &types.Trace{}
	span1 := &types.Span{
		Event: &types.Event{
			Data: types.NewPayload(mockCfg, map[string]interface{}{
				"rule_test":    int64(1),
				"service.name": "test-service",
			}),
		},
	}
	trace1.AddSpan(span1)

	// Create test trace that will match rule-2
	trace2 := &types.Trace{}
	span2 := &types.Span{
		Event: &types.Event{
			Data: types.NewPayload(mockCfg, map[string]interface{}{
				"rule_test":    int64(2),
				"service.name": "test-service",
			}),
		},
	}
	trace2.AddSpan(span2)

	// Both rules should work and return sample rates
	rate1, _, reason1, key1 := rulesSampler.GetSampleRate(trace1)
	assert.Equal(t, rate1, uint(sampleRate))
	assert.Contains(t, reason1, "test-rule-1")
	assert.Equal(t, "test-service•,", key1)

	rate2, _, reason2, key2 := rulesSampler.GetSampleRate(trace2)
	assert.Equal(t, rate2, uint(sampleRate))
	assert.Contains(t, reason2, "test-rule-2")
	assert.Equal(t, "test-service•,", key2)

	rule1Key := rulesConfig.Rules[0].String()
	rule2Key := rulesConfig.Rules[1].String()

	rule1Sampler, ok := rulesSampler.samplers[rule1Key].(*DynamicSampler)
	require.True(t, ok, "rule 1 sampler should be a DynamicSampler")

	rule2Sampler, ok := rulesSampler.samplers[rule2Key].(*DynamicSampler)
	require.True(t, ok, "rule 2 sampler should be a DynamicSampler")

	assert.NotSame(t, rule1Sampler.dynsampler, rule2Sampler.dynsampler,
		"each rule should get its own dynsampler instance")
	assert.Len(t, samplerFactory.sharedDynsamplers, 2)

	// Rebuilding the same rules against the same factory, which is what each
	// collector worker does, must reuse the engines rather than add more.
	second := &RulesBasedSampler{
		Config:         rulesConfig,
		Logger:         &logger.NullLogger{},
		Metrics:        mockMetrics,
		SamplerFactory: samplerFactory,
	}
	require.NoError(t, second.Start())
	assert.Len(t, samplerFactory.sharedDynsamplers, 2)
	assert.Same(t, rule1Sampler.dynsampler, second.samplers[rule1Key].(*DynamicSampler).dynsampler)
	assert.Same(t, rule2Sampler.dynsampler, second.samplers[rule2Key].(*DynamicSampler).dynsampler)
}
