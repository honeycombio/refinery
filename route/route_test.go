package route

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/facebookgo/inject"
	huskyotlp "github.com/honeycombio/husky/otlp"
	"github.com/honeycombio/refinery/collect"
	"github.com/honeycombio/refinery/config"
	"github.com/honeycombio/refinery/internal/health"
	"github.com/honeycombio/refinery/internal/peer"
	"github.com/honeycombio/refinery/logger"
	"github.com/honeycombio/refinery/metrics"
	"github.com/honeycombio/refinery/pubsub"
	"github.com/honeycombio/refinery/sharder"
	"github.com/honeycombio/refinery/transmit"
	"github.com/honeycombio/refinery/types"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/gorilla/mux"
	"github.com/klauspost/compress/zstd"
	"github.com/vmihailenco/msgpack/v5"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protojson"
)

func TestDecompression(t *testing.T) {
	payload := "payload"
	pReader := strings.NewReader(payload)

	zstdDecoder, err := makeDecoders(1)
	if err != nil {
		t.Errorf("unexpected err: %s", err.Error())
	}

	router := &Router{zstdDecoder: zstdDecoder}
	req := &http.Request{
		Body:   io.NopCloser(pReader),
		Header: http.Header{},
	}
	reader, err := router.readAndCloseMaybeCompressedBody(req)
	if err != nil {
		t.Errorf("unexpected err: %s", err.Error())
	}

	b, err := io.ReadAll(reader)
	if err != nil {
		t.Errorf("unexpected err: %s", err.Error())
	}
	if string(b) != payload {
		t.Errorf("%s != %s", string(b), payload)
	}

	buf := &bytes.Buffer{}
	w := gzip.NewWriter(buf)
	_, err = w.Write([]byte(payload))
	if err != nil {
		t.Errorf("unexpected err: %s", err.Error())
	}
	w.Close()

	req.Body = io.NopCloser(buf)
	req.Header.Set("Content-Encoding", "gzip")
	reader, err = router.readAndCloseMaybeCompressedBody(req)
	if err != nil {
		t.Errorf("unexpected err: %s", err.Error())
	}

	b, err = io.ReadAll(reader)
	if err != nil {
		t.Errorf("unexpected err: %s", err.Error())
	}
	if string(b) != payload {
		t.Errorf("%s != %s", string(b), payload)
	}

	buf = &bytes.Buffer{}
	zstdW, err := zstd.NewWriter(buf)
	if err != nil {
		t.Errorf("unexpected err: %s", err.Error())
	}
	_, err = zstdW.Write([]byte(payload))
	if err != nil {
		t.Errorf("unexpected err: %s", err.Error())
	}
	zstdW.Close()

	req.Body = io.NopCloser(buf)
	req.Header.Set("Content-Encoding", "zstd")
	reader, err = router.readAndCloseMaybeCompressedBody(req)
	if err != nil {
		t.Errorf("unexpected err: %s", err.Error())
	}

	b, err = io.ReadAll(reader)
	if err != nil {
		t.Errorf("unexpected err: %s", err.Error())
	}
	if string(b) != payload {
		t.Errorf("%s != %s", string(b), payload)
	}
}

func TestUnmarshal(t *testing.T) {
	now := time.Now().UTC()
	mockCfg := &config.MockConfig{
		TraceIdFieldNames:  []string{"trace.trace_id"},
		ParentIdFieldNames: []string{"trace.span_id"},
		GetSamplerTypeVal: &config.DynamicSamplerConfig{
			FieldList: []string{"service.name", "status_code"},
		},
	}

	// Common test data - using only floats to avoid JSON type conversion issues
	testData := map[string]interface{}{
		"trace.trace_id": "test-trace-id",
		"trace.span_id":  "test-span-id",
		"service.name":   "test-service",
		"operation.name": "test-operation",
		"duration_ms":    150.5,
		"status_code":    200.0,
		"user_id":        12345.0,
		"is_error":       false,
	}

	t.Run("invalid content type defaults to JSON", func(t *testing.T) {
		req := httptest.NewRequest("POST", "/test", bytes.NewBufferString("{}"))
		req.Header.Set("Content-Type", "nope")

		var data map[string]interface{}
		err := unmarshal(req, readAll(t, req.Body), &data)
		// Should succeed because invalid content type defaults to JSON
		assert.NoError(t, err)
	})

	// Test map[string]interface{} unmarshaling (used in requestToEvent)
	t.Run("map[string]interface{}", func(t *testing.T) {
		t.Run("json", func(t *testing.T) {
			jsonData, err := json.Marshal(testData)
			require.NoError(t, err)

			for _, contentType := range []string{"application/json", "application/json; charset=utf-8"} {
				t.Run(contentType, func(t *testing.T) {
					req := httptest.NewRequest("POST", "/test", bytes.NewReader(jsonData))
					req.Header.Set("Content-Type", contentType)

					var result map[string]interface{}
					err = unmarshal(req, readAll(t, req.Body), &result)
					require.NoError(t, err)

					// Compare directly to test data
					assert.Equal(t, testData, result)
				})
			}
		})

		t.Run("msgpack", func(t *testing.T) {
			for _, contentType := range []string{"application/msgpack", "application/x-msgpack"} {
				t.Run(contentType, func(t *testing.T) {
					buf := &bytes.Buffer{}
					encoder := msgpack.NewEncoder(buf)
					err := encoder.Encode(testData)
					require.NoError(t, err)

					req := httptest.NewRequest("POST", "/test", buf)
					req.Header.Set("Content-Type", contentType)

					var result map[string]interface{}
					err = unmarshal(req, readAll(t, req.Body), &result)
					require.NoError(t, err)

					// Compare directly to test data
					assert.Equal(t, testData, result)
				})
			}
		})
	})

	// Test batchedEvents unmarshaling (used in batch)
	t.Run("batchedEvents", func(t *testing.T) {
		t.Run("json", func(t *testing.T) {
			batch := newBatchedEvents(types.CoreFieldsUnmarshalerOptions{
				Config:  mockCfg,
				APIKey:  "api-key",
				Env:     "",
				Dataset: "",
			})
			batch.events = []batchedEvent{
				{
					Timestamp:  now.Format(time.RFC3339Nano),
					SampleRate: 2,
					Data:       types.NewPayload(mockCfg, testData),
					cfg:        mockCfg,
				},
				{
					Timestamp:  now.Add(time.Second).Format(time.RFC3339Nano),
					SampleRate: 4,
					Data:       types.NewPayload(mockCfg, testData),
					cfg:        mockCfg,
				},
			}
			jsonData, err := json.Marshal(batch)
			require.NoError(t, err)

			for _, contentType := range []string{"application/json", "application/json; charset=utf-8"} {
				t.Run(contentType, func(t *testing.T) {
					req := httptest.NewRequest("POST", "/test", bytes.NewReader(jsonData))
					req.Header.Set("Content-Type", contentType)

					result := newBatchedEvents(types.CoreFieldsUnmarshalerOptions{
						Config:  mockCfg,
						APIKey:  "api-key",
						Env:     "env",
						Dataset: "dataset",
					})
					err = unmarshal(req, readAll(t, req.Body), result)
					require.NoError(t, err)
					require.Len(t, result.events, 2)

					assert.Equal(t, now.UTC(), result.events[0].getEventTime())
					assert.Equal(t, uint(2), result.events[0].getSampleRate())
					assert.Equal(t, testData, maps.Collect(result.events[0].Data.All()))

					assert.Equal(t, now.Add(time.Second).UTC(), result.events[1].getEventTime())
					assert.Equal(t, uint(4), result.events[1].getSampleRate())
					assert.Equal(t, testData, maps.Collect(result.events[1].Data.All()))
				})
			}
		})

		t.Run("msgpack", func(t *testing.T) {
			// Create test data as a simple struct that can be marshaled/unmarshaled
			type testBatchEvent struct {
				MsgPackTimestamp *time.Time             `msgpack:"time,omitempty"`
				SampleRate       int64                  `msgpack:"samplerate"`
				Data             map[string]interface{} `msgpack:"data"`
			}

			later := now.Add(time.Second)
			testEvents := []testBatchEvent{
				{
					MsgPackTimestamp: &now,
					SampleRate:       3,
					Data:             testData,
				},
				{
					MsgPackTimestamp: &later,
					SampleRate:       6,
					Data:             testData,
				},
			}

			for _, contentType := range []string{"application/msgpack", "application/x-msgpack"} {
				t.Run(contentType, func(t *testing.T) {
					buf := &bytes.Buffer{}
					encoder := msgpack.NewEncoder(buf)
					err := encoder.Encode(testEvents)
					require.NoError(t, err)

					req := httptest.NewRequest("POST", "/test", buf)
					req.Header.Set("Content-Type", contentType)

					result := newBatchedEvents(types.CoreFieldsUnmarshalerOptions{
						Config:  mockCfg,
						APIKey:  "api-key",
						Env:     "env",
						Dataset: "dataset",
					})
					err = unmarshal(req, readAll(t, req.Body), result)
					require.NoError(t, err)
					require.Len(t, result.events, 2)

					assert.Equal(t, now.UTC(), result.events[0].getEventTime())
					assert.Equal(t, uint(3), result.events[0].getSampleRate())
					assert.Equal(t, testData, maps.Collect(result.events[0].Data.All()))

					assert.Equal(t, now.Add(time.Second).UTC(), result.events[1].getEventTime())
					assert.Equal(t, uint(6), result.events[1].getSampleRate())
					assert.Equal(t, testData, maps.Collect(result.events[1].Data.All()))

				})
			}
		})
	})
}

func TestUnmarshalRawJSON(t *testing.T) {
	mockCfg := &config.MockConfig{
		TraceIdFieldNames:  []string{"trace.trace_id"},
		ParentIdFieldNames: []string{"trace.span_id"},
		GetSamplerTypeVal: &config.DynamicSamplerConfig{
			FieldList: []string{"service.name", "status_code"},
		},
	}

	tests := []struct {
		name         string
		rawJSON      string
		expectedData map[string]interface{}
		expectError  bool
	}{
		{
			name: "duplicate keys - first value wins",
			rawJSON: `{
				"trace.trace_id": "first-trace",
				"service.name": "first",
				"service.name": "second"
			}`,
			expectedData: map[string]interface{}{
				"trace.trace_id": "first-trace",
				"service.name":   "first",
			},
		},
		{
			name: "numbers without decimals become float64",
			rawJSON: `{
				"int_field": 42,
				"float_field": 42.5,
				"large_int": 9007199254740991
			}`,
			expectedData: map[string]interface{}{
				"int_field":   float64(42),
				"float_field": float64(42.5),
				"large_int":   float64(9007199254740991),
			},
		},
		{
			name: "nested objects",
			rawJSON: `{
				"trace.trace_id": "trace-123",
				"nested": {
					"level1": {
						"level2": {
							"value": "deep"
						}
					}
				},
				"array": [1, 2, 3],
				"mixed_array": ["string", 42, true, null]
			}`,
			expectedData: map[string]interface{}{
				"trace.trace_id": "trace-123",
				"nested": map[string]interface{}{
					"level1": map[string]interface{}{
						"level2": map[string]interface{}{
							"value": "deep",
						},
					},
				},
				"array":       []interface{}{float64(1), float64(2), float64(3)},
				"mixed_array": []interface{}{"string", float64(42), true, nil},
			},
		},
		{
			name: "null values",
			rawJSON: `{
				"trace.trace_id": "trace-123",
				"null_field": null,
				"present_field": "value"
			}`,
			expectedData: map[string]interface{}{
				"trace.trace_id": "trace-123",
				"null_field":     nil,
				"present_field":  "value",
			},
		},
		{
			name: "empty values",
			rawJSON: `{
				"empty_string": "",
				"empty_object": {},
				"empty_array": []
			}`,
			expectedData: map[string]interface{}{
				"empty_string": "",
				"empty_object": map[string]interface{}{},
				"empty_array":  []interface{}{},
			},
		},
		{
			name:        "invalid JSON - missing closing brace",
			rawJSON:     `{"trace.trace_id": "trace-123"`,
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Run("single event", func(t *testing.T) {
				t.Skip("skip event endpoint for now until we have a cohesive plan for duplicated fields")
				// single event JSON payloads are unmarshalled as map[string]interface{}
				var result map[string]interface{}

				req := httptest.NewRequest("POST", "/test", bytes.NewBufferString(tt.rawJSON))
				req.Header.Set("Content-Type", "application/json")

				err := unmarshal(req, readAll(t, req.Body), &result)

				if tt.expectError {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
					assert.Equal(t, tt.expectedData, result)
				}
			})

			t.Run("event in batch", func(t *testing.T) {
				// batched event JSON payloads are unmarshalled as batchedEvents
				var result *batchedEvents

				now := time.Now().UTC()

				batchJSON := fmt.Sprintf(`[
						{
							"time": "%s",
							"samplerate": 2,
							"data": %s
						}
					]`, now.Format(time.RFC3339Nano), tt.rawJSON)

				req := httptest.NewRequest("POST", "/test", bytes.NewBufferString(batchJSON))
				req.Header.Set("Content-Type", "application/json")

				result = newBatchedEvents(types.CoreFieldsUnmarshalerOptions{
					Config:  mockCfg,
					APIKey:  "api-key",
					Env:     "env",
					Dataset: "dataset",
				})
				err := unmarshal(req, readAll(t, req.Body), result)
				if tt.expectError {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				require.Len(t, result.events, 1)

				assert.Equal(t, now.UTC(), result.events[0].getEventTime())
				assert.Equal(t, uint(2), result.events[0].getSampleRate())

				actualData := maps.Collect(result.events[0].Data.All())

				for key, expectedVal := range tt.expectedData {
					actualVal, exists := actualData[key]
					require.True(t, exists, "key %s should exist in actual data", key)
					assert.Equal(t, expectedVal, actualVal, "values should match for key %s", key)
				}

				// Remove meta fields added by Refinery before comparison
				delete(actualData, "meta.refinery.root")
				assert.Equal(t, len(tt.expectedData), len(actualData), "should have same number of keys")
			})
		})
	}
}

func TestGetAPIKeyAndDatasetFromMetadataCaseInsensitive(t *testing.T) {
	const (
		apiKeyValue  = "test-apikey"
		datasetValue = "test-dataset"
	)

	tests := []struct {
		name          string
		apikeyHeader  string
		datasetHeader string
	}{
		{
			name:          "lowercase",
			apikeyHeader:  "x-honeycomb-team",
			datasetHeader: "x-honeycomb-dataset",
		},
		{
			name:          "uppercase",
			apikeyHeader:  "X-HONEYCOMB-TEAM",
			datasetHeader: "X-HONEYCOMB-DATASET",
		},
		{
			name:          "mixed-case",
			apikeyHeader:  "x-HoNeYcOmB-tEaM",
			datasetHeader: "X-hOnEyCoMb-DaTaSeT",
		},
		{
			name:          "lowercase-short",
			apikeyHeader:  "x-hny-team",
			datasetHeader: "x-honeycomb-dataset",
		},
		{
			name:          "uppercase-short",
			apikeyHeader:  "X-HNY-TEAM",
			datasetHeader: "X-HONEYCOMB-DATASET",
		},
		{
			name:          "mixed-case-short",
			apikeyHeader:  "X-hNy-TeAm",
			datasetHeader: "X-hOnEyCoMb-DaTaSeT",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			md := metadata.MD{}
			md.Set(tt.apikeyHeader, apiKeyValue)
			md.Set(tt.datasetHeader, datasetValue)

			apikey, dataset := getAPIKeyAndDatasetFromMetadata(md)
			if apikey != apiKeyValue {
				t.Errorf("got: %s\n\twant: %v", apikey, apiKeyValue)
			}
			if dataset != datasetValue {
				t.Errorf("got: %s\n\twant: %v", dataset, datasetValue)
			}
		})
	}
}

func TestDebugTrace(t *testing.T) {
	req, _ := http.NewRequest("GET", "/debug/trace/123abcdef", nil)
	req = mux.SetURLVars(req, map[string]string{"traceID": "123abcdef"})

	rr := httptest.NewRecorder()
	router := &Router{
		Sharder: &sharder.MockSharder{
			Self:  &sharder.TestShard{Addr: "http://localhost:12345"},
			Other: &sharder.TestShard{Addr: "http://localhost:12345", TraceIDs: []string{"123abcdef"}},
		},
	}

	router.debugTrace(rr, req)
	if body := rr.Body.String(); body != `{"traceID":"123abcdef","node":"http://localhost:12345"}` {
		t.Error(body)
	}
}

func TestOTLPRequest(t *testing.T) {
	mockMetrics := metrics.MockMetrics{}
	mockMetrics.Start()
	mockTransmission := &transmit.MockTransmission{}
	mockTransmission.Start()
	router := &Router{
		Config: &config.MockConfig{
			TraceIdFieldNames:  []string{"trace.trace_id"},
			ParentIdFieldNames: []string{"trace.parent_id"},
		},
		Metrics:              &mockMetrics,
		UpstreamTransmission: mockTransmission,
		routerType:           types.RouterTypeIncoming,
		iopLogger: iopLogger{
			Logger:         &logger.MockLogger{},
			incomingOrPeer: "incoming",
		},
		Logger: &logger.MockLogger{},
		environmentCache: newEnvironmentCache(fixedTTL(time.Second), func(key string) (authData, error) {
			return authData{}, nil
		}),
		Tracer:    noop.Tracer{},
		Collector: collect.NewMockCollector(),
		Sharder: &sharder.MockSharder{
			Self: &sharder.TestShard{Addr: "http://test"},
		},
	}

	router.registerMetricNames()

	muxxer := mux.NewRouter()
	muxxer.Use(router.apiKeyProcessor)
	router.AddOTLPMuxxer(muxxer)
	server := httptest.NewServer(muxxer)
	defer server.Close()

	request := &collectortrace.ExportTraceServiceRequest{
		ResourceSpans: []*trace.ResourceSpans{{
			ScopeSpans: []*trace.ScopeSpans{{
				Spans: helperOTLPRequestSpansWithStatus(),
			}},
		}},
	}
	body, err := protojson.Marshal(request)
	if err != nil {
		t.Error(err)
	}

	for i, tracePath := range []string{"/v1/traces", "/v1/traces/"} {
		t.Run(tracePath, func(t *testing.T) {
			req, _ := http.NewRequest("POST", server.URL+tracePath, bytes.NewReader(body))
			req.Header = http.Header{}
			req.Header.Set("content-type", "application/json")
			req.Header.Set("x-honeycomb-team", legacyAPIKey)
			req.Header.Set("x-honeycomb-dataset", "dataset")

			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode)

			v, ok := mockMetrics.Get("incoming_router_span")
			require.True(t, ok)
			require.Equal(t, float64(i+1)*2, v, "each request should contain 2 spans")
		})
	}
}

func TestDebugAllRules(t *testing.T) {
	tests := []struct {
		format string
		expect string
	}{
		{
			format: "json",
			expect: `{"rulesversion":0,"samplers":{"dataset1":{"deterministicsampler":{"samplerate":0},"rulesbasedsampler":null,"dynamicsampler":null,"emadynamicsampler":null,"emathroughputsampler":null,"windowedthroughputsampler":null,"totalthroughputsampler":null}}}`,
		},
		{
			format: "toml",
			expect: "RulesVersion = 0\n\n[Samplers]\n[Samplers.dataset1]\n[Samplers.dataset1.DeterministicSampler]\nSampleRate = 0\n",
		},
		{
			format: "yaml",
			expect: "RulesVersion: 0\nSamplers:\n    dataset1:\n        DeterministicSampler: {}\n",
		},
		{
			format: "bogus",
			expect: "invalid format 'bogus' when marshaling\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.format, func(t *testing.T) {

			req, _ := http.NewRequest("GET", "/debug/allrules/"+tt.format, nil)
			req = mux.SetURLVars(req, map[string]string{"format": tt.format})

			rr := httptest.NewRecorder()
			router := &Router{
				Config: &config.MockConfig{
					GetSamplerTypeVal: &config.DeterministicSamplerConfig{},
				},
			}

			router.getAllSamplerRules(rr, req)
			assert.Equal(t, tt.expect, rr.Body.String())
		})
	}
}

func TestDebugRules(t *testing.T) {
	tests := []struct {
		format  string
		dataset string
		expect  string
	}{
		{
			format:  "json",
			dataset: "dataset1",
			expect:  `{"FakeSamplerName":"FakeSamplerType"}`,
		},
		{
			format:  "toml",
			dataset: "dataset1",
			expect:  "FakeSamplerName = 'FakeSamplerType'\n",
		},
		{
			format:  "yaml",
			dataset: "dataset1",
			expect:  "FakeSamplerName: FakeSamplerType\n",
		},
		{
			format:  "bogus",
			dataset: "dataset1",
			expect:  "invalid format 'bogus' when marshaling\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.format, func(t *testing.T) {

			req, _ := http.NewRequest("GET", "/debug/rules/"+tt.format+"/"+tt.format, nil)
			req = mux.SetURLVars(req, map[string]string{
				"format":  tt.format,
				"dataset": tt.dataset,
			})

			rr := httptest.NewRecorder()
			router := &Router{
				Config: &config.MockConfig{
					GetSamplerTypeVal:  "FakeSamplerType",
					GetSamplerTypeName: "FakeSamplerName",
				},
			}

			router.getSamplerRules(rr, req)
			assert.Equal(t, tt.expect, rr.Body.String())
		})
	}
}

func TestDependencyInjection(t *testing.T) {
	var g inject.Graph
	err := g.Provide(
		&inject.Object{Value: &Router{}},

		&inject.Object{Value: &config.MockConfig{}},
		&inject.Object{Value: &logger.NullLogger{}},
		&inject.Object{Value: noop.NewTracerProvider().Tracer("test"), Name: "tracer"},
		&inject.Object{Value: http.DefaultTransport, Name: "upstreamTransport"},
		&inject.Object{Value: &transmit.MockTransmission{}, Name: "upstreamTransmission"},
		&inject.Object{Value: &transmit.MockTransmission{}, Name: "peerTransmission"},
		&inject.Object{Value: &pubsub.LocalPubSub{}},
		&inject.Object{Value: &sharder.MockSharder{}},
		&inject.Object{Value: &collect.InMemCollector{}},
		&inject.Object{Value: &metrics.NullMetrics{}, Name: "metrics"},
		&inject.Object{Value: &collect.MockStressReliever{}, Name: "stressRelief"},
		&inject.Object{Value: &peer.MockPeers{}},
		&inject.Object{Value: &health.Health{}},
		&inject.Object{Value: clockwork.NewFakeClock()},
	)
	if err != nil {
		t.Error(err)
	}
	if err := g.Populate(); err != nil {
		t.Error(err)
	}
}

func TestEnvironmentCache(t *testing.T) {
	t.Run("calls getFn on cache miss", func(t *testing.T) {
		cache := newEnvironmentCache(fixedTTL(time.Second), func(key string) (authData, error) {
			if key != "key" {
				t.Errorf("expected %s - got %s", "key", key)
			}
			return authData{environment: "test"}, nil
		})

		val, err := cache.get("key")
		if err != nil {
			t.Errorf("got error calling getOrSet - %e", err)
		}
		if val.environment != "test" {
			t.Errorf("expected %s - got %s", "test", val.environment)
		}
	})

	t.Run("does not call getFn on cache hit", func(t *testing.T) {
		cache := newEnvironmentCache(fixedTTL(time.Second), func(key string) (authData, error) {
			t.Errorf("should not have called getFn")
			return authData{}, nil
		})
		cache.addItem("key", authData{environment: "value"}, time.Second)

		val, err := cache.get("key")
		if err != nil {
			t.Errorf("got error calling getOrSet - %e", err)
		}
		if val.environment != "value" {
			t.Errorf("expected %s - got %s", "value", val.environment)
		}
	})

	t.Run("does not call getFn on cache hit with blank environment", func(t *testing.T) {
		test_key := "a-key"
		// Unmigrated Classic environments will return a blank environment name.
		aStillVeryClassicEnvironment := authData{environment: ""}

		cache := newEnvironmentCache(fixedTTL(time.Second), func(key string) (authData, error) {
			t.Errorf("should not have called getFn")
			return authData{}, nil
		})
		cache.addItem(test_key, aStillVeryClassicEnvironment, time.Second)

		val, err := cache.get(test_key)
		assert.NoError(t, err)
		assert.Equal(t, aStillVeryClassicEnvironment.environment, val.environment)
	})

	t.Run("serves an expired item while one lookup replaces it", func(t *testing.T) {
		release := make(chan struct{})
		var calls atomic.Int32
		cache := newEnvironmentCache(fixedTTL(time.Hour), func(key string) (authData, error) {
			calls.Add(1)
			<-release
			return authData{environment: "new"}, nil
		})
		cache.addItem("key", authData{environment: "old"}, -time.Second)

		// Every caller gets the old value without waiting for the lookup.
		for range 5 {
			val, err := cache.get("key")
			require.NoError(t, err)
			assert.Equal(t, "old", val.environment)
		}

		close(release)
		assert.Eventually(t, func() bool {
			val, err := cache.get("key")
			return err == nil && val.environment == "new"
		}, time.Second, time.Millisecond)
		assert.Equal(t, int32(1), calls.Load())
	})

	t.Run("waits for a lookup when the expired item is too old", func(t *testing.T) {
		cache := newEnvironmentCache(fixedTTL(time.Hour), func(key string) (authData, error) {
			return authData{environment: "new"}, nil
		})
		cache.addItem("key", authData{environment: "old"}, -2*maxStaleAge)

		val, err := cache.get("key")
		require.NoError(t, err)
		assert.Equal(t, "new", val.environment)
	})

	t.Run("a failed refresh stops serving the expired item", func(t *testing.T) {
		cache := newEnvironmentCache(fixedTTL(time.Hour), func(key string) (authData, error) {
			return authData{}, errors.New("401")
		})
		cache.addItem("key", authData{environment: "old"}, -time.Second)

		val, err := cache.get("key")
		require.NoError(t, err)
		assert.Equal(t, "old", val.environment)

		assert.Eventually(t, func() bool {
			_, err := cache.get("key")
			return err != nil
		}, time.Second, time.Millisecond)
	})

	t.Run("a slow lookup does not delay other keys", func(t *testing.T) {
		release := make(chan struct{})
		started := make(chan struct{})
		cache := newEnvironmentCache(fixedTTL(time.Hour), func(key string) (authData, error) {
			close(started)
			<-release
			return authData{environment: "slow"}, nil
		})
		cache.addItem("cached", authData{environment: "hit"}, time.Hour)

		go cache.get("slow")
		<-started

		done := make(chan authData)
		go func() {
			val, _ := cache.get("cached")
			done <- val
		}()
		select {
		case val := <-done:
			assert.Equal(t, "hit", val.environment)
		case <-time.After(time.Second):
			t.Fatal("a cache hit waited for a lookup of another key")
		}
		close(release)
	})

	t.Run("concurrent misses for one key share a lookup", func(t *testing.T) {
		release := make(chan struct{})
		var calls atomic.Int32
		cache := newEnvironmentCache(fixedTTL(time.Hour), func(key string) (authData, error) {
			calls.Add(1)
			<-release
			return authData{environment: "shared"}, nil
		})

		var wg sync.WaitGroup
		for range 20 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				val, err := cache.get("key")
				assert.NoError(t, err)
				assert.Equal(t, "shared", val.environment)
			}()
		}
		assert.Eventually(t, func() bool { return calls.Load() == 1 }, time.Second, time.Millisecond)
		close(release)
		wg.Wait()
		assert.Equal(t, int32(1), calls.Load())
	})

	t.Run("caps concurrent lookups", func(t *testing.T) {
		var running, peak atomic.Int32
		cache := newEnvironmentCache(fixedTTL(time.Hour), func(key string) (authData, error) {
			n := running.Add(1)
			defer running.Add(-1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			time.Sleep(10 * time.Millisecond)
			return authData{}, nil
		})

		var wg sync.WaitGroup
		for i := range 4 * maxConcurrentLookups {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := cache.get(fmt.Sprintf("key-%d", i))
				assert.NoError(t, err)
			}()
		}
		wg.Wait()
		assert.Equal(t, int32(maxConcurrentLookups), peak.Load())
	})

	t.Run("keeps serving an expired item while /1/auth is unavailable", func(t *testing.T) {
		var calls atomic.Int32
		cache := newEnvironmentCache(fixedTTL(time.Hour), func(key string) (authData, error) {
			if calls.Add(1) == 1 {
				return authData{}, retryableLookupError{errors.New("503")}
			}
			return authData{environment: "new"}, nil
		})
		cache.addItem("key", authData{environment: "old"}, -time.Second)

		// The first get starts a refresh, which fails. Until its retry delay
		// passes, nothing asks /1/auth again and every caller still gets the
		// old value.
		_, err := cache.get("key")
		require.NoError(t, err)
		assert.Eventually(t, func() bool {
			cache.mutex.RLock()
			defer cache.mutex.RUnlock()
			return !cache.items["key"].retryAt.IsZero()
		}, time.Second, time.Millisecond)
		for range 20 {
			val, err := cache.get("key")
			require.NoError(t, err)
			assert.Equal(t, "old", val.environment)
		}
		assert.Equal(t, int32(1), calls.Load())
	})

	t.Run("retries a failed refresh once its delay has passed", func(t *testing.T) {
		var calls atomic.Int32
		cache := newEnvironmentCache(fixedTTL(time.Hour), func(key string) (authData, error) {
			if calls.Add(1) == 1 {
				return authData{}, retryableLookupError{rateLimitedError{errors.New("429"), 50 * time.Millisecond}}
			}
			return authData{environment: "new"}, nil
		})
		cache.addItem("key", authData{environment: "old"}, -time.Second)

		assert.Eventually(t, func() bool {
			val, err := cache.get("key")
			return err == nil && val.environment == "new"
		}, time.Second, 10*time.Millisecond)
	})

	t.Run("serves an item too old for a refresh when /1/auth is unavailable", func(t *testing.T) {
		cache := newEnvironmentCache(fixedTTL(time.Hour), func(key string) (authData, error) {
			return authData{}, retryableLookupError{errors.New("503")}
		})
		cache.addItem("key", authData{environment: "old"}, -(maxStaleAge + time.Minute))

		val, err := cache.get("key")
		require.NoError(t, err)
		assert.Equal(t, "old", val.environment)
	})

	t.Run("stops serving an expired item after maxStaleOnError", func(t *testing.T) {
		cache := newEnvironmentCache(fixedTTL(time.Hour), func(key string) (authData, error) {
			return authData{}, retryableLookupError{errors.New("503")}
		})
		cache.addItem("key", authData{environment: "old"}, -(maxStaleOnError + time.Second))

		_, err := cache.get("key")
		require.Error(t, err)
		assert.NotContains(t, cache.items, "key")
	})

	t.Run("spreads the lifetimes of entries stored together", func(t *testing.T) {
		cache := newEnvironmentCache(fixedTTL(time.Hour), func(key string) (authData, error) {
			return authData{}, nil
		})
		start := time.Now()
		for i := range 200 {
			_, err := cache.get(fmt.Sprintf("key-%d", i))
			require.NoError(t, err)
		}

		lifetimes := map[time.Duration]bool{}
		var shorter, longer int
		for _, item := range cache.items {
			lifetime := item.expiresAt.Sub(start)
			lifetimes[lifetime.Round(time.Second)] = true
			assert.InDelta(t, float64(time.Hour), float64(lifetime), ttlJitter*float64(time.Hour)+float64(time.Second))
			if lifetime < time.Hour {
				shorter++
			} else {
				longer++
			}
		}
		assert.Greater(t, len(lifetimes), 20, "entries should not share an expiry")
		assert.Greater(t, shorter, 40)
		assert.Greater(t, longer, 40)
	})

	t.Run("applies a reloaded TTL to entries stored afterwards", func(t *testing.T) {
		ttl := time.Hour
		cache := newEnvironmentCache(func() time.Duration { return ttl }, func(key string) (authData, error) {
			return authData{}, nil
		})
		_, err := cache.get("before")
		require.NoError(t, err)
		ttl = time.Minute * 20
		_, err = cache.get("after")
		require.NoError(t, err)

		assert.Greater(t, time.Until(cache.items["before"].expiresAt), 50*time.Minute)
		assert.Less(t, time.Until(cache.items["after"].expiresAt), 23*time.Minute)
	})

	t.Run("leaves a rate limited key alone until its Retry-After passes", func(t *testing.T) {
		var calls atomic.Int32
		cache := newEnvironmentCache(fixedTTL(time.Hour), func(key string) (authData, error) {
			if calls.Add(1) == 1 {
				return authData{}, retryableLookupError{rateLimitedError{errors.New("429"), 80 * time.Millisecond}}
			}
			return authData{environment: "ok"}, nil
		})

		for range 3 {
			_, err := cache.get("key")
			var retryable retryableLookupError
			var limited rateLimitedError
			require.ErrorAs(t, err, &retryable)
			require.ErrorAs(t, err, &limited)
			assert.LessOrEqual(t, limited.retryAfter, 80*time.Millisecond)
		}
		assert.Equal(t, int32(1), calls.Load(), "only the first request reached /1/auth")

		assert.Eventually(t, func() bool {
			val, err := cache.get("key")
			return err == nil && val.environment == "ok"
		}, time.Second, 10*time.Millisecond)
		assert.Empty(t, cache.failures)
	})

	t.Run("does not remember other failures", func(t *testing.T) {
		var calls atomic.Int32
		cache := newEnvironmentCache(fixedTTL(time.Hour), func(key string) (authData, error) {
			calls.Add(1)
			return authData{}, retryableLookupError{errors.New("503")}
		})
		for range 3 {
			_, err := cache.get("key")
			require.Error(t, err)
		}
		assert.Equal(t, int32(3), calls.Load())
	})

	t.Run("bounds the rate limited keys it remembers", func(t *testing.T) {
		cache := newEnvironmentCache(fixedTTL(time.Hour), func(key string) (authData, error) {
			return authData{}, retryableLookupError{rateLimitedError{errors.New("429"), time.Minute}}
		})
		for i := range maxRememberedFailures + 50 {
			_, err := cache.get(fmt.Sprintf("key-%d", i))
			require.Error(t, err)
		}
		_, err := cache.get(strings.Repeat("k", maxFailureKeyLength+1))
		require.Error(t, err)

		assert.Len(t, cache.failures, maxRememberedFailures)
	})

	t.Run("errors returned from getFn are propagated", func(t *testing.T) {
		expectedErr := errors.New("error")
		cache := newEnvironmentCache(fixedTTL(time.Second), func(key string) (authData, error) {
			return authData{}, expectedErr
		})

		_, err := cache.get("key")
		if err != expectedErr {
			t.Errorf("expected %e - got %e", expectedErr, err)
		}
	})
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	tests := map[string]time.Duration{
		"":     0,
		"7":    7 * time.Second,
		" 7 ":  7 * time.Second,
		"-3":   0,
		"soon": 0,
		now.Add(90 * time.Second).Format(http.TimeFormat): 90 * time.Second,
		now.Add(-time.Hour).Format(http.TimeFormat):       0,
	}
	for header, want := range tests {
		assert.Equal(t, want, parseRetryAfter(header, now), "header %q", header)
	}
}

// A 429 from /1/auth is the one failure Refinery waits out, so check that the
// upstream's Retry-After reaches the error the cache acts on.
func TestLookupEnvironmentRateLimited(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	router := &Router{
		Config:      &config.MockConfig{GetHoneycombAPIVal: server.URL},
		Logger:      &logger.MockLogger{},
		proxyClient: server.Client(),
	}
	cache := newEnvironmentCache(fixedTTL(time.Hour), router.lookupEnvironment)

	for range 3 {
		_, err := cache.get("key")
		var retryable retryableLookupError
		var limited rateLimitedError
		require.ErrorAs(t, err, &retryable)
		require.ErrorAs(t, err, &limited)
		assert.InDelta(t, float64(30*time.Second), float64(limited.retryAfter), float64(time.Second))
	}
	assert.Equal(t, int32(1), calls.Load())
}

func TestGetEnvironmentName(t *testing.T) {
	t.Run("option off: with a classic key", func(t *testing.T) {
		router := &Router{
			Config: &config.MockConfig{EnableMigratedClassicAsEnvironment: false},
			environmentCache: newEnvironmentCache(fixedTTL(time.Second), func(key string) (authData, error) {
				t.Errorf("should not have called getFn")
				return authData{}, nil
			}),
		}

		env, err := router.getEnvironmentName(legacyAPIKey)
		assert.NoError(t, err)
		assert.Equal(t, "", env, "returns a blank environment without a cache lookup")
	})

	t.Run("option on: with a classic key for an unmigrated environment", func(t *testing.T) {
		router := &Router{
			Config: &config.MockConfig{EnableMigratedClassicAsEnvironment: true},
			environmentCache: newEnvironmentCache(fixedTTL(time.Second), func(key string) (authData, error) {
				return authData{environment: ""}, nil
			}),
		}

		env, err := router.getEnvironmentName(legacyAPIKey)
		assert.NoError(t, err)
		assert.Equal(t, "", env, "returns a blank environment from the cache")
	})

	t.Run("option on: with a classic key for a migrated environment", func(t *testing.T) {
		router := &Router{
			Config: &config.MockConfig{EnableMigratedClassicAsEnvironment: true},
			environmentCache: newEnvironmentCache(fixedTTL(time.Second), func(key string) (authData, error) {
				return authData{environment: "migrated-env"}, nil
			}),
		}

		env, err := router.getEnvironmentName(legacyAPIKey)
		assert.NoError(t, err)
		assert.Equal(t, "migrated-env", env, "returns the migrated environment name from the cache")
	})

	t.Run("option off: with an E&S key", func(t *testing.T) {
		router := &Router{
			Config: &config.MockConfig{EnableMigratedClassicAsEnvironment: false},
			environmentCache: newEnvironmentCache(fixedTTL(time.Second), func(key string) (authData, error) {
				return authData{environment: "es-env"}, nil
			}),
		}

		env, err := router.getEnvironmentName(esAPIKey)
		assert.NoError(t, err)
		assert.Equal(t, "es-env", env, "returns the E&S key's environment name from the cache")
	})

	t.Run("option on: with an E&S key", func(t *testing.T) {
		router := &Router{
			Config: &config.MockConfig{EnableMigratedClassicAsEnvironment: true},
			environmentCache: newEnvironmentCache(fixedTTL(time.Second), func(key string) (authData, error) {
				return authData{environment: "es-env"}, nil
			}),
		}

		env, err := router.getEnvironmentName(esAPIKey)
		assert.NoError(t, err)
		assert.Equal(t, "es-env", env, "returns the E&S key's environment name from the cache")
	})
}

// Whether a failed environment lookup may succeed on a retry decides whether the
// sender is told to retry, so check how each outcome is classified.
func TestLookupEnvironmentFailureIsRetryable(t *testing.T) {
	tests := []struct {
		name      string
		status    int
		closeConn bool
		retryable bool
	}{
		{name: "key rejected", status: http.StatusUnauthorized},
		{name: "forbidden", status: http.StatusForbidden},
		{name: "rate limited", status: http.StatusTooManyRequests, retryable: true},
		{name: "server error", status: http.StatusInternalServerError, retryable: true},
		{name: "bad gateway", status: http.StatusBadGateway, retryable: true},
		{name: "no response", closeConn: true, retryable: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tt.closeConn {
					conn, _, _ := w.(http.Hijacker).Hijack()
					conn.Close()
					return
				}
				w.WriteHeader(tt.status)
			}))
			defer server.Close()

			router := &Router{
				Config:      &config.MockConfig{GetHoneycombAPIVal: server.URL},
				Logger:      &logger.MockLogger{},
				proxyClient: server.Client(),
			}
			_, err := router.lookupEnvironment(esAPIKey)
			require.Error(t, err)

			if tt.retryable {
				assert.Equal(t, ErrEnvironmentUnavailable, environmentLookupFailure(err))
			} else {
				assert.Equal(t, ErrEnvironmentLookup, environmentLookupFailure(err))
			}
		})
	}
}

// Operators watch these to tell a slow or failing /1/auth from a busy one, so
// each lookup must land in exactly one outcome counter.
func TestTimedLookupEnvironmentRecordsOutcome(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		counter string
	}{
		{name: "identified", status: http.StatusOK, counter: environmentLookupOK},
		{name: "rejected", status: http.StatusUnauthorized, counter: environmentLookupRejected},
		{name: "rate limited", status: http.StatusTooManyRequests, counter: environmentLookupUnavailable},
		{name: "server error", status: http.StatusServiceUnavailable, counter: environmentLookupUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tt.status)
				if tt.status == http.StatusOK {
					w.Write([]byte(`{"id":"kid","environment":{"name":"env"}}`))
				}
			}))
			defer server.Close()

			m := &metrics.MockMetrics{}
			m.Start()
			router := &Router{
				Config:      &config.MockConfig{GetHoneycombAPIVal: server.URL},
				Logger:      &logger.MockLogger{},
				Metrics:     m,
				proxyClient: server.Client(),
			}
			_, _ = router.timedLookupEnvironment("some-key")

			assert.Equal(t, 1, m.GetHistogramCount(environmentLookupDuration))
			for _, counter := range []string{environmentLookupOK, environmentLookupRejected, environmentLookupUnavailable} {
				want := float64(0)
				if counter == tt.counter {
					want = 1
				}
				got, _ := m.Get(counter)
				assert.Equal(t, want, got, counter)
			}
		})
	}
}

func TestSetOTLPEnvironmentNameLogsLookupFailure(t *testing.T) {
	l := &logger.MockLogger{}
	router := &Router{
		Config: &config.MockConfig{},
		Logger: l,
		environmentCache: newEnvironmentCache(fixedTTL(time.Second), func(key string) (authData, error) {
			return authData{}, errors.New("auth is down")
		}),
	}

	ri := huskyotlp.RequestInfo{Dataset: "ds"}
	router.setOTLPEnvironmentName(&ri, esAPIKey, otlpSignalTrace)

	require.Len(t, l.Events, 1)
	assert.Equal(t, "auth is down", l.Events[0].Fields["cause"], "the log carries the reason")
	assert.Equal(t, "", ri.EnvironmentName)
}

func TestGRPCHealthProbeCheck(t *testing.T) {
	router := &Router{
		Config: &config.MockConfig{},
		iopLogger: iopLogger{
			Logger:         &logger.MockLogger{},
			incomingOrPeer: "incoming",
		},
	}

	req := &grpc_health_v1.HealthCheckRequest{}
	resp, err := router.Check(context.Background(), req)
	if err != nil {
		t.Errorf(`Unexpected error: %s`, err)
	}
	assert.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.Status)
}

func TestGRPCHealthProbeWatch(t *testing.T) {
	router := &Router{
		Config: &config.MockConfig{},
		iopLogger: iopLogger{
			Logger:         &logger.MockLogger{},
			incomingOrPeer: "incoming",
		},
	}

	mockServer := &MockGRPCHealthWatchServer{}
	err := router.Watch(&grpc_health_v1.HealthCheckRequest{}, mockServer)
	if err != nil {
		t.Errorf(`Unexpected error: %s`, err)
	}
	assert.Equal(t, 1, len(mockServer.GetSentMessages()))

	sentMessage := mockServer.GetSentMessages()[0]
	assert.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, sentMessage.Status)
}

func TestGetDatasetFromRequest(t *testing.T) {
	testCases := []struct {
		name                string
		datasetName         string
		expectedDatasetName string
		expectedError       error
	}{
		{
			name:          "empty dataset name",
			datasetName:   "",
			expectedError: fmt.Errorf("missing dataset name"),
		},
		{
			name:          "dataset name with invalid URL encoding",
			datasetName:   "foo%2",
			expectedError: url.EscapeError("%2"),
		},
		{
			name:                "normal dataset name",
			datasetName:         "foo",
			expectedDatasetName: "foo",
		},
		{
			name:                "dataset name with numbers",
			datasetName:         "foo123",
			expectedDatasetName: "foo123",
		},
		{
			name:                "dataset name with hyphen",
			datasetName:         "foo-bar",
			expectedDatasetName: "foo-bar",
		},
		{
			name:                "dataset name with underscore",
			datasetName:         "foo_bar",
			expectedDatasetName: "foo_bar",
		},
		{
			name:                "dataset name with tilde",
			datasetName:         "foo~bar",
			expectedDatasetName: "foo~bar",
		},
		{
			name:                "dataset name with period",
			datasetName:         "foo.bar",
			expectedDatasetName: "foo.bar",
		},
		{
			name:                "dataset name with URL encoded hyphen",
			datasetName:         "foo%2Dbar",
			expectedDatasetName: "foo-bar",
		},
		{
			name:                "dataset name with URL encoded underscore",
			datasetName:         "foo%5Fbar",
			expectedDatasetName: "foo_bar",
		},
		{
			name:                "dataset name with URL encoded tilde",
			datasetName:         "foo%7Ebar",
			expectedDatasetName: "foo~bar",
		},
		{
			name:                "dataset name with URL encoded period",
			datasetName:         "foo%2Ebar",
			expectedDatasetName: "foo.bar",
		},
		{
			name:                "dataset name with URL encoded forward slash",
			datasetName:         "foo%2Fbar",
			expectedDatasetName: "foo/bar",
		},
		{
			name:                "dataset name with URL encoded colon",
			datasetName:         "foo%3Abar",
			expectedDatasetName: "foo:bar",
		},
		{
			name:                "dataset name with URL encoded square brackets",
			datasetName:         "foo%5Bbar%5D",
			expectedDatasetName: "foo[bar]",
		},
		{
			name:                "dataset name with URL encoded parentheses",
			datasetName:         "foo%28bar%29",
			expectedDatasetName: "foo(bar)",
		},
		{
			name:                "dataset name with URL encoded curly braces",
			datasetName:         "foo%7Bbar%7D",
			expectedDatasetName: "foo{bar}",
		},
		{
			name:                "dataset name with URL encoded percent",
			datasetName:         "foo%25bar",
			expectedDatasetName: "foo%bar",
		},
		{
			name:                "dataset name with URL encoded ampersand",
			datasetName:         "foo%26bar",
			expectedDatasetName: "foo&bar",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest("GET", "/1/events/dataset", nil)
			req = mux.SetURLVars(req, map[string]string{"datasetName": tc.datasetName})

			dataset, err := getDatasetFromRequest(req)
			assert.Equal(t, tc.expectedError, err)
			assert.Equal(t, tc.expectedDatasetName, dataset)
		})
	}
}
func TestExtractMetadataTraceID(t *testing.T) {
	mockCfg := &config.MockConfig{
		TraceIdFieldNames: []string{"trace.trace_id", "traceId"},
	}
	testCases := []struct {
		name     string
		event    types.Event
		expected string
	}{
		{
			name: "trace id from meta.trace_id",
			event: types.Event{
				Data: types.NewPayload(mockCfg, map[string]interface{}{
					"meta.trace_id": "trace123",
				}),
			},
			expected: "trace123",
		},
		{
			name: "trace id from trace.trace_id field",
			event: types.Event{
				Data: types.NewPayload(mockCfg, map[string]interface{}{
					"trace.trace_id": "trace456",
				}),
			},
			expected: "trace456",
		},
		{
			name: "trace id from traceId field",
			event: types.Event{
				Data: types.NewPayload(mockCfg, map[string]interface{}{
					"traceId": "trace789",
				}),
			},
			expected: "trace789",
		},
		{
			name: "no trace id",
			event: types.Event{
				Data: types.NewPayload(mockCfg, nil),
			},
			expected: "",
		},
		{
			name: "prefer meta.trace_id over other fields",
			event: types.Event{
				Data: types.NewPayload(mockCfg, map[string]interface{}{
					"meta.trace_id":  "meta-trace",
					"trace.trace_id": "field-trace",
				}),
			},
			expected: "meta-trace",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tc.event.Data.ExtractMetadata()
			assert.Equal(t, tc.expected, tc.event.Data.MetaTraceID)
		})
	}
}

func TestAddIncomingUserAgent(t *testing.T) {
	t.Run("no incoming user agent", func(t *testing.T) {
		payload := types.NewPayload(&config.MockConfig{}, nil)
		event := &types.Event{
			Data: payload,
		}

		addIncomingUserAgent(event, "test-agent")
		require.Equal(t, "test-agent", event.Data.MetaRefineryIncomingUserAgent)
	})

	t.Run("existing incoming user agent", func(t *testing.T) {
		payload := types.NewPayload(&config.MockConfig{}, map[string]interface{}{
			"meta.refinery.incoming_user_agent": "test-agent",
		})
		payload.ExtractMetadata()
		event := &types.Event{
			Data: payload,
		}

		addIncomingUserAgent(event, "another-test-agent")
		require.Equal(t, "test-agent", event.Data.MetaRefineryIncomingUserAgent)
	})
}

func TestProcessEventMetrics(t *testing.T) {
	tests := []struct {
		name          string
		routerType    types.RouterType
		opampEnabled  bool
		recordUsage   config.DefaultTrue
		signalType    string
		expectedCount int64
		metricName    string
	}{
		{
			name:          "log event with opamp enabled and record usage",
			routerType:    types.RouterTypeIncoming,
			opampEnabled:  true,
			recordUsage:   config.DefaultTrue(true),
			signalType:    "log",
			expectedCount: 91,
			metricName:    "bytes_received_logs",
		},
		{
			name:          "trace event with opamp enabled and record usage",
			routerType:    types.RouterTypeIncoming,
			opampEnabled:  true,
			recordUsage:   config.DefaultTrue(true),
			signalType:    "trace",
			expectedCount: 93,
			metricName:    "bytes_received_traces",
		},
		{
			name:          "log event with opamp disabled",
			routerType:    types.RouterTypeIncoming,
			opampEnabled:  false,
			recordUsage:   config.DefaultTrue(true),
			signalType:    "log",
			expectedCount: 0,
		},
		{
			name:          "log event with record usage disabled",
			routerType:    types.RouterTypeIncoming,
			opampEnabled:  true,
			recordUsage:   config.DefaultTrue(false),
			signalType:    "log",
			expectedCount: 0,
		},
		{
			name:          "log event from peer",
			routerType:    types.RouterTypePeer,
			opampEnabled:  true,
			recordUsage:   config.DefaultTrue(true),
			signalType:    "log",
			expectedCount: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name+"/"+tt.signalType, func(t *testing.T) {
			mockMetrics := &metrics.MockMetrics{}
			mockMetrics.Start()

			mockConfig := &config.MockConfig{
				GetOpAmpConfigVal: config.OpAMPConfig{
					Enabled:     tt.opampEnabled,
					RecordUsage: &tt.recordUsage,
				},
				TraceIdFieldNames: []string{"trace.trace_id"},
			}

			// Setup mock transmissions
			mockUpstream := &transmit.MockTransmission{}
			mockUpstream.Start()
			mockPeer := &transmit.MockTransmission{}
			mockPeer.Start()

			mockSharder := &sharder.MockSharder{
				Self: &sharder.TestShard{
					Addr: "http://localhost:12345",
				},
			}

			router := &Router{
				Config:               mockConfig,
				Logger:               &logger.NullLogger{},
				Metrics:              mockMetrics,
				UpstreamTransmission: mockUpstream,
				PeerTransmission:     mockPeer,
				Collector:            collect.NewMockCollector(),
				Sharder:              mockSharder,
				routerType:           tt.routerType,
				iopLogger:            iopLogger{Logger: &logger.NullLogger{}, incomingOrPeer: tt.routerType.String()},
			}
			router.registerMetricNames()

			// Create test event with traceID and signal type
			event := &types.Event{
				Context:   context.Background(),
				APIHost:   "test.honeycomb.io",
				Dataset:   "test-dataset",
				Timestamp: time.Now(),
				Data: types.NewPayload(mockConfig, map[string]interface{}{
					"trace.trace_id":    "trace-123",
					"meta.signal_type":  tt.signalType,
					"test_attribute":    "test_value",
					"another_attribute": 123,
				}),
			}
			event.Data.ExtractMetadata()
			span := &types.Span{
				Event:   event,
				TraceID: "trace-123",
				IsRoot:  true,
			}
			size := span.GetDataSize()
			if tt.expectedCount > 0 {
				assert.Equal(t, tt.expectedCount, int64(size))
			}

			// Call processEvent
			err := router.processEvent(event, "request-123")
			assert.NoError(t, err)
			assert.Equal(t, tt.expectedCount, mockMetrics.CounterIncrements[tt.metricName])
		})
	}
}

func TestEventMetricsFlushedOncePerRequest(t *testing.T) {
	t.Parallel()

	mockMetrics := &metrics.MockMetrics{}
	mockMetrics.Start()
	router := &Router{
		Config:               &config.MockConfig{TraceIdFieldNames: []string{"trace.trace_id"}},
		Logger:               &logger.NullLogger{},
		Metrics:              mockMetrics,
		UpstreamTransmission: &transmit.MockTransmission{},
		PeerTransmission:     &transmit.MockTransmission{},
		Collector:            collect.NewMockCollector(),
		Sharder:              &sharder.MockSharder{Self: &sharder.TestShard{Addr: "http://localhost:12345"}},
		routerType:           types.RouterTypeIncoming,
		iopLogger:            iopLogger{Logger: &logger.NullLogger{}, incomingOrPeer: types.RouterTypeIncoming.String()},
	}
	router.registerMetricNames()
	router.UpstreamTransmission.(*transmit.MockTransmission).Start()

	newEvent := func(data map[string]interface{}) *types.Event {
		return &types.Event{
			Context:   context.Background(),
			APIHost:   "test.honeycomb.io",
			Dataset:   "test-dataset",
			Timestamp: time.Now(),
			Data:      types.NewPayload(router.Config, data),
		}
	}

	em := &eventMetrics{}
	require.NoError(t, router.processEventInto(newEvent(map[string]interface{}{"trace.trace_id": "t1"}), "req", em))
	require.NoError(t, router.processEventInto(newEvent(map[string]interface{}{"trace.trace_id": "t2"}), "req", em))
	require.NoError(t, router.processEventInto(newEvent(map[string]interface{}{"no_trace": "x"}), "req", em))

	assert.Empty(t, mockMetrics.CounterIncrements, "nothing is recorded before the flush")
	assert.Empty(t, mockMetrics.Histograms)

	router.flushEventMetrics(em)

	assert.Len(t, mockMetrics.Histograms[router.metricsNames.routerEventBytes], 3, "one size observation per event")
	assert.EqualValues(t, 2, mockMetrics.CounterIncrements[router.metricsNames.routerSpan])
	assert.EqualValues(t, 1, mockMetrics.CounterIncrements[router.metricsNames.routerNonspan])
	assert.NotContains(t, mockMetrics.CounterIncrements, router.metricsNames.routerDropped, "zero counters are not recorded")
}

// TestBatchStopsOnDatasetError covers the missing return after
// handlerReturnWithError. Without it the handler kept running past the error and
// wrote a second response body on top of the first.
func TestBatchStopsOnDatasetError(t *testing.T) {
	t.Parallel()

	router := newBatchRouter(t)
	batch := createBatchEvents(router.Config)
	batchMsgpack, err := msgpack.Marshal(batch.events)
	require.NoError(t, err)

	// No datasetName mux var, so getDatasetFromRequest fails.
	req, err := http.NewRequest("POST", "/1/batch/", bytes.NewReader(batchMsgpack))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-msgpack")
	req.Header.Set("X-Honeycomb-Team", "test-api-key")

	w := httptest.NewRecorder()
	router.batch(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	// One response, not the error followed by a batch result.
	var body map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body),
		"body should be a single JSON object, got %q", w.Body.String())
	assert.NotContains(t, w.Body.String(), "\"status\"",
		"handler continued past the error and wrote a batch response too")
}

// A failed environment lookup says nothing about the request, so the event and
// batch endpoints should not answer with a 400 parse error. They answer the way
// the OTLP endpoints do: 503 when a retry may succeed, 500 otherwise.
func TestEventAndBatchEnvironmentLookupFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		lookupErr error
		status    int
		msg       string
	}{
		{
			name:      "key rejected",
			lookupErr: errors.New("key rejected"),
			status:    http.StatusInternalServerError,
			msg:       ErrEnvironmentLookup.Error(),
		},
		{
			name:      "auth unavailable",
			lookupErr: retryableLookupError{errors.New("auth is down")},
			status:    http.StatusServiceUnavailable,
			msg:       ErrEnvironmentUnavailable.Message,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			router := newBatchRouter(t)
			router.environmentCache = newEnvironmentCache(fixedTTL(time.Second), func(key string) (authData, error) {
				return authData{}, tt.lookupErr
			})

			t.Run("event", func(t *testing.T) {
				req, err := http.NewRequest("POST", "/1/events/test-dataset", strings.NewReader(`{"trace.trace_id":"trace-1"}`))
				require.NoError(t, err)
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-Honeycomb-Team", "test-api-key")
				req = mux.SetURLVars(req, map[string]string{"datasetName": "test-dataset"})

				w := httptest.NewRecorder()
				router.event(w, req)

				assert.Equal(t, tt.status, w.Code)
				assert.Contains(t, w.Body.String(), tt.msg)
				assert.NotContains(t, w.Body.String(), tt.lookupErr.Error(), "the lookup's own error stays in the log")
			})

			t.Run("batch", func(t *testing.T) {
				batch := createBatchEvents(router.Config)
				batchMsgpack, err := msgpack.Marshal(batch.events)
				require.NoError(t, err)

				req, err := http.NewRequest("POST", "/1/batch/test-dataset", bytes.NewReader(batchMsgpack))
				require.NoError(t, err)
				req.Header.Set("Content-Type", "application/x-msgpack")
				req.Header.Set("X-Honeycomb-Team", "test-api-key")
				req = mux.SetURLVars(req, map[string]string{"datasetName": "test-dataset"})

				w := httptest.NewRecorder()
				router.batch(w, req)

				assert.Equal(t, tt.status, w.Code)
				assert.Contains(t, w.Body.String(), tt.msg)
				assert.NotContains(t, w.Body.String(), tt.lookupErr.Error(), "the lookup's own error stays in the log")
			})

			select {
			case <-router.Collector.(*collect.MockCollector).Spans:
				t.Error("a span was accepted even though its environment lookup failed")
			default:
			}
		})
	}
}

func newBatchRouter(t testing.TB) *Router {
	// Set up mock collector and transmission
	mockCollector := collect.NewMockCollector()
	mockTransmission := &transmit.MockTransmission{}
	mockTransmission.Start()

	mockMetrics := metrics.MockMetrics{}
	mockMetrics.Start()

	t.Cleanup(func() {
		err := mockTransmission.Stop()
		assert.NoError(t, err)

		mockMetrics.Stop()
	})

	// Set up config with required field names
	mockConfig := &config.MockConfig{
		TraceIdFieldNames:  []string{"trace.trace_id"},
		ParentIdFieldNames: []string{"trace.parent_id"},
	}

	// Set up a mock sharder
	mockSharder := &sharder.MockSharder{
		Self: &sharder.TestShard{Addr: "http://localhost:8080"},
	}

	r := &Router{
		Config:  mockConfig,
		Metrics: &mockMetrics,
		// handlerReturnWithError logs through Logger, so error paths panic
		// without it.
		Logger:               &logger.NullLogger{},
		UpstreamTransmission: mockTransmission,
		Collector:            mockCollector,
		Sharder:              mockSharder,
		routerType:           types.RouterTypeIncoming,
		iopLogger:            iopLogger{Logger: &logger.NullLogger{}, incomingOrPeer: types.RouterTypeIncoming.String()},
		environmentCache:     newEnvironmentCache(fixedTTL(time.Second), func(key string) (authData, error) { return authData{environment: "test"}, nil }),
		Tracer:               noop.Tracer{},
	}
	var err error
	r.zstdDecoder, err = makeDecoders(1)
	if err != nil {
		t.Fatal(err)
	}
	r.registerMetricNames()
	return r
}

func createBatchEvents(mockCfg config.Config) *batchedEvents {
	now := time.Now().UTC()
	batch := newBatchedEvents(types.CoreFieldsUnmarshalerOptions{
		Config:  mockCfg,
		APIKey:  "api-key",
		Env:     "env",
		Dataset: "dataset",
	})
	batch.events = []batchedEvent{
		{
			Timestamp:  now.Format(time.RFC3339Nano),
			SampleRate: 2,
			Data: types.NewPayload(mockCfg, map[string]interface{}{
				"trace.trace_id":  "trace-1",
				"trace.span_id":   "span-1",
				"trace.parent_id": "",
				"service.name":    "test-service",
				"operation.name":  "test-operation-1",
				"duration_ms":     100.0,
				"int.field":       int64(1),
				"bool.field":      true,
			}),
		},
		{
			Timestamp:  now.Format(time.RFC3339Nano),
			SampleRate: 2,
			Data: types.NewPayload(mockCfg, map[string]interface{}{
				"trace.trace_id":  "trace-1",
				"trace.span_id":   "span-2",
				"trace.parent_id": "span-1",
				"service.name":    "test-service",
				"operation.name":  "test-operation-2",
				"duration_ms":     50.0,
				"int.field":       int64(2),
				"bool.field":      false,
			}),
		},
		{
			Timestamp:  now.Format(time.RFC3339Nano),
			SampleRate: 4,
			Data: types.NewPayload(mockCfg, map[string]interface{}{
				"trace.trace_id":  "trace-2",
				"trace.span_id":   "span-3",
				"trace.parent_id": "",
				"service.name":    "another-service",
				"operation.name":  "another-operation",
				"duration_ms":     200.0,
				"int.field":       int64(3),
			}),
		},
	}
	return batch
}

func TestRouterBatch(t *testing.T) {
	t.Parallel()

	router := newBatchRouter(t)
	batch := createBatchEvents(router.Config)
	batchMsgpack, err := msgpack.Marshal(batch.events)
	require.NoError(t, err)

	// Create HTTP request directly without server
	req, err := http.NewRequest("POST", "/1/batch/test-dataset", bytes.NewReader(batchMsgpack))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-msgpack")
	req.Header.Set("X-Honeycomb-Team", "test-api-key")

	// Set up mux variables for dataset extraction
	req = mux.SetURLVars(req, map[string]string{"datasetName": "test-dataset"})

	// Call router.batch directly
	w := httptest.NewRecorder()
	router.batch(w, req)
	assert.Equal(t, http.StatusOK, w.Code)

	var responses []*BatchResponse
	err = json.Unmarshal(w.Body.Bytes(), &responses)
	require.NoError(t, err)
	assert.Len(t, responses, len(batch.events))

	// Verify all responses are successful
	for i, resp := range responses {
		assert.Equal(t, http.StatusAccepted, resp.Status, "Response %d should be accepted", i)
		assert.Empty(t, resp.Error, "Response %d should have no error", i)
	}

	mockMetrics := router.Metrics.(*metrics.MockMetrics)
	assert.Equal(t, int64(1), mockMetrics.CounterIncrements["incoming_router_batch"])
	assert.Equal(t, int64(3), mockMetrics.CounterIncrements["incoming_router_batch_events"])
	assert.Equal(t, int64(3), mockMetrics.CounterIncrements["incoming_router_span"])

	var spans []*types.Span
	for len(spans) < len(batch.events) {
		select {
		case span := <-router.Collector.(*collect.MockCollector).Spans:
			spans = append(spans, span)
		default:
			// All the spans should be in the channel before batch() returns.
			t.Fatal("didn't get enough spans")
		}
	}

	assert.Len(t, spans, len(batch.events))
	for i, span := range spans {
		assert.Equal(t, batch.events[i].Data.Get("trace.trace_id"), span.TraceID)
		assert.Equal(t, uint(batch.events[i].SampleRate), span.SampleRate)
		// Compare data values
		for k, v := range batch.events[i].Data.All() {
			assert.Equal(t, v, span.Data.Get(k), "Data field %s should match", k)
		}
	}
}

// discardResponseWriter implements http.ResponseWriter that discards all writes
type discardResponseWriter struct {
	header http.Header
}

func (d *discardResponseWriter) Header() http.Header {
	if d.header == nil {
		d.header = make(http.Header)
	}
	return d.header
}

func (d *discardResponseWriter) Write(p []byte) (int, error) {
	return len(p), nil // Discard all writes
}

func (d *discardResponseWriter) WriteHeader(statusCode int) {
	// Discard status code
}

func createBatchEventsWithLargeAttributes(numEvents int, cfg config.Config) *batchedEvents {
	now := time.Now().UTC()

	// Large text values for testing
	largeText := strings.Repeat("x", 1000)
	mediumText := strings.Repeat("y", 500)
	smallText := strings.Repeat("z", 100)

	batchEvents := newBatchedEvents(types.CoreFieldsUnmarshalerOptions{
		Config:  cfg,
		APIKey:  "api-key",
		Env:     "env",
		Dataset: "dataset",
	})
	batchEvents.events = make([]batchedEvent, numEvents)

	for i := 0; i < numEvents; i++ {
		data := make(map[string]interface{})

		// Core tracing fields (always present)
		traceID := fmt.Sprintf("trace-%040d", i)
		spanID := fmt.Sprintf("span-%018d", i)
		parentID := ""
		if i%3 != 0 { // 2/3 of spans have parents
			parentID = fmt.Sprintf("span-%018d", i-1)
		}

		data["trace.trace_id"] = traceID
		data["trace.span_id"] = spanID
		data["trace.parent_id"] = parentID
		data["service.name"] = fmt.Sprintf("service-%d", i%3)
		data["duration_ms"] = 100.0

		data["meta.signal_type"] = "trace"
		data["meta.annotation_type"] = "span"
		data["meta.refinery.incoming_user_agent"] = "refinery/v2.4.1"

		// Large text fields (3 large fields)
		data["large_field_1"] = largeText
		data["large_field_2"] = mediumText
		data["large_field_3"] = smallText

		// many string, float, int, and bool fields
		for j := 0; j < 25; j++ {
			data[fmt.Sprintf("string.field_%d", j)] = fmt.Sprintf("string_value_%d", j)
			data[fmt.Sprintf("int.field_%d", j)] = int64(j)
			data[fmt.Sprintf("float.field_%d", j)] = float64(j)
			data[fmt.Sprintf("bool.field_%d", j)] = (i+j)%2 == 0
		}

		// Array field
		data["tags"] = []string{
			fmt.Sprintf("tag_%d", i),
			fmt.Sprintf("tag_%d", i+1),
			fmt.Sprintf("tag_%d", i+2),
		}

		// Nested map field
		data["custom.metadata"] = map[string]interface{}{
			"nested_field_1": map[string]interface{}{
				"key1": fmt.Sprintf("value_%d", i),
				"key2": i * 10,
				"key3": i%2 == 0,
			},
			"nested_field_2": map[string]interface{}{
				"key1": true,
				"key2": false,
				"key3": i + 100,
			},
		}

		ts := now.Add(time.Duration(i*100) * time.Millisecond)
		batchEvents.events[i] = batchedEvent{
			MsgPackTimestamp: &ts,
			SampleRate:       2,
			Data:             types.NewPayload(cfg, data),
			cfg:              cfg,
		}
	}

	return batchEvents
}

// convertBatchedEventsToOTLP converts batchedEvents to OTLP ExportTraceServiceRequest
func convertBatchedEventsToOTLP(events *batchedEvents) (*collectortrace.ExportTraceServiceRequest, error) {
	spans := make([]*trace.Span, len(events.events))

	for i, event := range events.events {
		// Convert the event data to OTLP span
		span := &trace.Span{
			Name:              "benchmark_span",
			StartTimeUnixNano: uint64(event.getEventTime().UnixNano()),
			EndTimeUnixNano:   uint64(event.getEventTime().Add(100 * time.Millisecond).UnixNano()),
			Kind:              trace.Span_SPAN_KIND_INTERNAL,
		}

		// Extract trace and span IDs from the payload
		if traceIDStr := event.Data.Get("trace.trace_id"); traceIDStr != nil {
			if traceID, ok := traceIDStr.(string); ok && traceID != "" {
				// Convert trace ID string to bytes (simplified for benchmark)
				span.TraceId = []byte(fmt.Sprintf("%-16s", traceID)[:16])
			}
		}

		if spanIDStr := event.Data.Get("trace.span_id"); spanIDStr != nil {
			if spanID, ok := spanIDStr.(string); ok && spanID != "" {
				// Convert span ID string to bytes (simplified for benchmark)
				span.SpanId = []byte(fmt.Sprintf("%-8s", spanID)[:8])
			}
		}

		if parentIDStr := event.Data.Get("trace.parent_id"); parentIDStr != nil {
			if parentID, ok := parentIDStr.(string); ok && parentID != "" {
				// Convert parent ID string to bytes (simplified for benchmark)
				span.ParentSpanId = []byte(fmt.Sprintf("%-8s", parentID)[:8])
			}
		}

		// Convert all data fields to OTLP attributes
		var attributes []*common.KeyValue
		for key, value := range event.Data.All() {
			// Skip trace fields as they're handled separately
			if strings.HasPrefix(key, "trace.") {
				continue
			}

			attr := &common.KeyValue{Key: key}

			// Convert value to appropriate OTLP type
			switch v := value.(type) {
			case string:
				attr.Value = &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: v}}
			case int64:
				attr.Value = &common.AnyValue{Value: &common.AnyValue_IntValue{IntValue: v}}
			case float64:
				attr.Value = &common.AnyValue{Value: &common.AnyValue_DoubleValue{DoubleValue: v}}
			case bool:
				attr.Value = &common.AnyValue{Value: &common.AnyValue_BoolValue{BoolValue: v}}
			case []string:
				arrayValues := make([]*common.AnyValue, len(v))
				for j, str := range v {
					arrayValues[j] = &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: str}}
				}
				attr.Value = &common.AnyValue{
					Value: &common.AnyValue_ArrayValue{
						ArrayValue: &common.ArrayValue{Values: arrayValues},
					},
				}
			default:
				// Convert anything else to string
				attr.Value = &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: fmt.Sprintf("%v", v)}}
			}

			attributes = append(attributes, attr)
		}

		span.Attributes = attributes
		spans[i] = span
	}

	// Create the OTLP request structure
	req := &collectortrace.ExportTraceServiceRequest{
		ResourceSpans: []*trace.ResourceSpans{{
			Resource: &resource.Resource{
				Attributes: []*common.KeyValue{
					{
						Key:   "service.name",
						Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: "benchmark-service"}},
					},
				},
			},
			ScopeSpans: []*trace.ScopeSpans{{
				Spans: spans,
			}},
		}},
	}

	return req, nil
}

func BenchmarkRouterBatch(b *testing.B) {
	router := newBatchRouter(b)
	batchEvents := createBatchEventsWithLargeAttributes(3, router.Config)
	mockCollector := router.Collector.(*collect.MockCollector)

	b.Run("batch_msgpack", func(b *testing.B) {
		batchMsgpack, err := msgpack.Marshal(batchEvents.events)
		require.NoError(b, err)

		// Create HTTP request directly without server
		req, err := http.NewRequest("POST", "/1/batch/test-dataset", nil)
		if err != nil {
			b.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/x-msgpack")
		req.Header.Set("X-Honeycomb-Team", "test-api-key")

		// Set up mux variables for dataset extraction
		req = mux.SetURLVars(req, map[string]string{"datasetName": "test-dataset"})

		// Create reusable discard response writer
		w := &discardResponseWriter{}

		b.ResetTimer()
		for b.Loop() {
			req.Body = io.NopCloser(bytes.NewReader(batchMsgpack))

			router.batch(w, req)

			// Drain spans to prevent channel from filling up
			for len(mockCollector.Spans) > 0 {
				<-mockCollector.Spans
			}
		}
	})

	b.Run("batch_json", func(b *testing.B) {
		batchMsgpack, err := json.Marshal(batchEvents.events)
		require.NoError(b, err)

		// Create HTTP request directly without server
		req, err := http.NewRequest("POST", "/1/batch/test-dataset", nil)
		if err != nil {
			b.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Honeycomb-Team", "test-api-key")

		// Set up mux variables for dataset extraction
		req = mux.SetURLVars(req, map[string]string{"datasetName": "test-dataset"})

		// Create reusable discard response writer
		w := &discardResponseWriter{}

		b.ResetTimer()
		for b.Loop() {
			req.Body = io.NopCloser(bytes.NewReader(batchMsgpack))

			router.batch(w, req)

			// Drain spans to prevent channel from filling up
			for len(mockCollector.Spans) > 0 {
				<-mockCollector.Spans
			}
		}
	})

	b.Run("otlp/proto", func(b *testing.B) {
		// Convert batchedEvents to OTLP format
		otlpReq, err := convertBatchedEventsToOTLP(batchEvents)
		require.NoError(b, err)

		// Serialize to protobuf
		otlpData, err := proto.Marshal(otlpReq)
		require.NoError(b, err)

		// Create HTTP request for OTLP endpoint
		req, err := http.NewRequest("POST", "/v1/traces", nil)
		if err != nil {
			b.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/x-protobuf")
		req.Header.Set("X-Honeycomb-Team", "test-api-key")
		req.Header.Set("X-Honeycomb-Dataset", "test-dataset")

		// Create reusable discard response writer
		w := &discardResponseWriter{}

		b.ResetTimer()
		for b.Loop() {
			req.Body = io.NopCloser(bytes.NewReader(otlpData))

			router.postOTLPTrace(w, req)

			// Drain spans to prevent channel from filling up
			for len(mockCollector.Spans) > 0 {
				<-mockCollector.Spans
			}
		}
	})

	b.Run("otlp_json", func(b *testing.B) {
		// Convert batchedEvents to OTLP format
		otlpReq, err := convertBatchedEventsToOTLP(batchEvents)
		require.NoError(b, err)

		// Serialize to JSON using protojson
		otlpData, err := protojson.Marshal(otlpReq)
		require.NoError(b, err)

		// Create HTTP request for OTLP endpoint
		req, err := http.NewRequest("POST", "/v1/traces", nil)
		if err != nil {
			b.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Honeycomb-Team", "test-api-key")
		req.Header.Set("X-Honeycomb-Dataset", "test-dataset")

		// Create reusable discard response writer
		w := &discardResponseWriter{}

		b.ResetTimer()
		for b.Loop() {
			req.Body = io.NopCloser(bytes.NewReader(otlpData))

			router.postOTLPTrace(w, req)

			// Drain spans to prevent channel from filling up
			for len(mockCollector.Spans) > 0 {
				<-mockCollector.Spans
			}
		}
	})
}

func readAll(t testing.TB, r io.Reader) []byte {
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	return got
}

// stressReliefCollector stands in for InMemCollector while stress relief is
// active: like InMemCollector.ProcessSpanImmediately, it keeps every span and
// enqueues it for upstream transmission.
type stressReliefCollector struct {
	collect.MockCollector
	upstream transmit.Transmission
}

func (c *stressReliefCollector) Stressed() bool { return true }

func (c *stressReliefCollector) ProcessSpanImmediately(sp *types.Span) (bool, bool) {
	c.upstream.EnqueueSpan(sp)
	return true, true
}

// batchRecorder is an HTTP server that records the events posted to /1/batch.
type batchRecorder struct {
	server *httptest.Server
	mu     sync.Mutex
	events []map[string]any
}

func newBatchRecorder(t *testing.T) *batchRecorder {
	r := &batchRecorder{}
	r.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var batch []struct {
			Data map[string]any `msgpack:"data"`
		}
		dec := msgpack.NewDecoder(req.Body)
		dec.UseLooseInterfaceDecoding(true)
		if err := dec.Decode(&batch); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		resp := make([]map[string]any, len(batch))
		r.mu.Lock()
		for i, ev := range batch {
			r.events = append(r.events, ev.Data)
			resp[i] = map[string]any{"status": http.StatusAccepted}
		}
		r.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	t.Cleanup(r.server.Close)
	return r
}

func (r *batchRecorder) received() []map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

// TestStressReliefKeptSpansAreNotMutatedIntoProbes checks that when stress
// relief keeps a span whose trace is owned by another node, the span that goes
// upstream is delivered intact (and exactly once), and only a probe goes to the
// owning peer. Both are built from the same *types.Event, so the probe must not
// change the event that is already queued for upstream.
func TestStressReliefKeptSpansAreNotMutatedIntoProbes(t *testing.T) {
	upstreamServer := newBatchRecorder(t)
	peerServer := newBatchRecorder(t)

	mockConfig := &config.MockConfig{TraceIdFieldNames: []string{"trace.trace_id"}}

	newTransmission := func(tt types.TransmitType) *transmit.DirectTransmission {
		dt := transmit.NewDirectTransmission(tt, http.DefaultTransport.(*http.Transport), 100, time.Minute, 10*time.Second, false, nil)
		dt.Logger = &logger.NullLogger{}
		dt.Metrics = &metrics.NullMetrics{}
		require.NoError(t, dt.Start())
		// Stop is called explicitly below to flush; this covers early test failures.
		t.Cleanup(func() { _ = dt.Stop() })
		return dt
	}
	upstream := newTransmission(types.TransmitTypeUpstream)
	peer := newTransmission(types.TransmitTypePeer)

	// Traces whose owner is the peer must be probed; the one we own is not.
	remoteTraces := []string{"remote-1", "remote-2", "remote-3"}
	const localTrace = "local-1"
	const spansPerTrace = 4

	router := &Router{
		Config:               mockConfig,
		Logger:               &logger.NullLogger{},
		Metrics:              &metrics.NullMetrics{},
		UpstreamTransmission: upstream,
		PeerTransmission:     peer,
		Collector:            &stressReliefCollector{upstream: upstream},
		Sharder: &sharder.MockSharder{
			Self:  &sharder.TestShard{Addr: "http://self.invalid"},
			Other: &sharder.TestShard{Addr: peerServer.server.URL, TraceIDs: remoteTraces},
		},
		routerType: types.RouterTypeIncoming,
		iopLogger:  iopLogger{Logger: &logger.NullLogger{}, incomingOrPeer: types.RouterTypeIncoming.String()},
	}
	router.registerMetricNames()

	for _, traceID := range append(slices.Clone(remoteTraces), localTrace) {
		for i := range spansPerTrace {
			ev := &types.Event{
				Context:   context.Background(),
				APIHost:   upstreamServer.server.URL,
				APIKey:    "key",
				Dataset:   "dataset",
				Timestamp: time.Now(),
				Data: types.NewPayload(mockConfig, map[string]any{
					"trace.trace_id": traceID,
					"span_num":       i,
				}),
			}
			require.NoError(t, router.processEvent(ev, "req"))
		}
	}

	// Stop flushes whatever is still batched.
	require.NoError(t, upstream.Stop())
	require.NoError(t, peer.Stop())

	// Every kept span must reach upstream exactly once, without probe marking.
	seen := map[string]int{}
	for _, ev := range upstreamServer.received() {
		assert.NotContains(t, ev, types.MetaRefineryProbe, "upstream span carries the probe marker: %v", ev)
		seen[fmt.Sprintf("%v/%v", ev["trace.trace_id"], ev["span_num"])]++
	}
	for _, traceID := range append(slices.Clone(remoteTraces), localTrace) {
		for i := range spansPerTrace {
			assert.Equal(t, 1, seen[fmt.Sprintf("%s/%d", traceID, i)], "span %d of trace %s should reach upstream once", i, traceID)
		}
	}

	// The peer gets one probe per kept span of the traces it owns, and nothing else.
	peerEvents := peerServer.received()
	assert.Len(t, peerEvents, len(remoteTraces)*spansPerTrace)
	for _, ev := range peerEvents {
		assert.Equal(t, true, ev[types.MetaRefineryProbe], "peer should only receive probes: %v", ev)
		assert.Contains(t, remoteTraces, ev["trace.trace_id"])
	}
}
