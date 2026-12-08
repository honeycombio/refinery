package route

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	huskyotlp "github.com/honeycombio/husky/otlp"
	"github.com/honeycombio/refinery/config"
	"github.com/honeycombio/refinery/logger"
	"github.com/honeycombio/refinery/metrics"
	"github.com/honeycombio/refinery/transmit"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// Keys and names shared by the OTLP trace and logs tests.
const (
	// A classic key. Old Faithful. A key so legacy it's not named "classicAPIKey".
	legacyAPIKey = "c9945edf5d245834089a1bd6cc9ad01e"

	// unmigratedClassicAPIKey exists to "belong" to a Classic environment that
	// has not been migrated in place. Unmigrated means its environment name is
	// blank. It is a different key value from legacyAPIKey so that they are
	// distinct environments in the environment cache when separate test cases
	// are sharing a cache.
	unmigratedClassicAPIKey = "ffffeeeeddddccccbbbbaaaa99998888"

	// migratedClassicAPIKey is a classic key whose environment has been migrated
	// in place, so it resolves migratedEnvName.
	migratedClassicAPIKey = "aaaabbbbccccddddeeeeffff00001111"
	migratedEnvName       = "migrated-env"

	esAPIKey = "abc123DEF456ghi789jklm"

	// lookupFailsAPIKey is a key whose environment lookup returns an error.
	lookupFailsAPIKey = "key-whose-lookup-fails"

	// lookupUnavailableAPIKey is a key whose environment lookup fails in a way
	// that may succeed if tried again.
	lookupUnavailableAPIKey = "key-whose-lookup-is-unavailable"
	esEnvName               = "es-env"

	testServiceName   = "my-service"
	testDatasetHeader = "my-dataset"
)

// setupGRPCTestEnvironment creates a GRPC test server with our custom trace service
// registration. It returns a client connected to the server and automatically
// cleans up resources when the test completes.
func setupGRPCTestEnvironment(t testing.TB, router *Router) collectortrace.TraceServiceClient {
	// Create a listener on a random port
	lis, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)

	// Create GRPC server and register our custom trace service
	grpcServer := grpc.NewServer()

	// Register the custom trace service directly
	traceServer := NewTraceServer(router)
	registerCustomTraceService(grpcServer, traceServer)

	// Start the server in a goroutine
	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			t.Logf("GRPC server error: %v", err)
		}
	}()

	// Create a client connection
	conn, err := grpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	client := collectortrace.NewTraceServiceClient(conn)

	// Register cleanup using t.Cleanup()
	t.Cleanup(func() {
		conn.Close()
		grpcServer.Stop()
		lis.Close()
	})

	return client
}

// createGRPCContext creates a context with GRPC metadata from the provided headers.
func createGRPCContext(headers map[string]string) context.Context {
	md := metadata.New(headers)
	return metadata.NewOutgoingContext(context.Background(), md)
}

func TestOTLPHandler(t *testing.T) {
	mockMetrics := metrics.MockMetrics{}
	mockMetrics.Start()
	mockTransmission := &transmit.MockTransmission{}
	mockTransmission.Start()
	defer mockTransmission.Stop()
	zstdDecoder, err := makeDecoders(1)
	if err != nil {
		t.Error(err)
	}

	conf := &config.MockConfig{
		GetTracesConfigVal: config.TracesConfig{
			SendTicker:   config.Duration(2 * time.Millisecond),
			SendDelay:    config.Duration(1 * time.Millisecond),
			TraceTimeout: config.Duration(60 * time.Second),
			MaxBatchSize: 500,
		},
		GetSamplerTypeVal: &config.DeterministicSamplerConfig{SampleRate: 1},
		GetCollectionConfigVal: config.CollectionConfig{
			PeerQueueSize:     100,
			IncomingQueueSize: 100,
			MaxAlloc:          100,
		},
	}

	router := &Router{
		Config:               conf,
		Metrics:              &mockMetrics,
		UpstreamTransmission: mockTransmission,
		iopLogger: iopLogger{
			Logger:         &logger.MockLogger{},
			incomingOrPeer: "incoming",
		},
		Logger:      &logger.MockLogger{},
		zstdDecoder: zstdDecoder,
		// Some test cases trigger cache lookups, so provide a cache with a lookup function
		// that will stand in for /1/auth.
		environmentCache: newEnvironmentCache(fixedTTL(time.Second), func(key string) (authData, error) {
			switch key {
			case migratedClassicAPIKey:
				return authData{environment: migratedEnvName}, nil
			case esAPIKey:
				return authData{environment: esEnvName}, nil
			case lookupFailsAPIKey:
				return authData{}, errors.New("key rejected")
			case lookupUnavailableAPIKey:
				return authData{}, retryableLookupError{errors.New("auth is down")}
			default:
				return authData{}, nil
			}
		}),
		Tracer: noop.Tracer{},
	}
	router.registerMetricNames()

	// Set up single GRPC test environment for all test cases
	grpcClient := setupGRPCTestEnvironment(t, router)

	t.Run("span with status", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}

		ctx := createGRPCContext(map[string]string{
			"x-honeycomb-team":    legacyAPIKey,
			"x-honeycomb-dataset": "ds",
		})
		_, err := grpcClient.Export(ctx, req)
		if err != nil {
			t.Errorf(`Unexpected error: %s`, err)
		}

		events := mockTransmission.GetBlock(2)
		assert.Equal(t, 2, len(events))
	})

	t.Run("span without status", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithoutStatus(),
				}},
			}},
		}
		ctx := createGRPCContext(map[string]string{
			"x-honeycomb-team":    legacyAPIKey,
			"x-honeycomb-dataset": "ds",
		})
		_, err := grpcClient.Export(ctx, req)
		if err != nil {
			t.Errorf(`Unexpected error: %s`, err)
		}
		events := mockTransmission.GetBlock(2)
		assert.Equal(t, 2, len(events))
	})

	t.Run("can receive OTLP over GRPC with zstd compression", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		ctx := createGRPCContext(map[string]string{
			"x-honeycomb-team":    legacyAPIKey,
			"x-honeycomb-dataset": "ds",
		})
		_, err := grpcClient.Export(ctx, req, grpc.UseCompressor("zstd"))
		if err != nil {
			t.Errorf(`Unexpected error: %s`, err)
		}
		events := mockTransmission.GetBlock(2)
		assert.Equal(t, 2, len(events))
	})

	// TODO: (MG) figure out how we can test JSON created from OTLP requests
	// Below is example, but requires significant usage of collector, sampler, conf, etc
	t.Run("creates events for span events", func(t *testing.T) {
		t.Skip("need additional work to support inspecting outbound JSON")

		traceID := []byte{0, 0, 0, 0, 1}
		spanID := []byte{1, 0, 0, 0, 0}
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: []*trace.Span{{
						TraceId: traceID,
						SpanId:  spanID,
						Name:    "span_with_event",
						Events: []*trace.Span_Event{{
							TimeUnixNano: 12345,
							Name:         "span_link",
							Attributes: []*common.KeyValue{{
								Key: "event_attr_key", Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: "event_attr_val"}},
							}},
						}},
					}},
				}},
			}},
		}
		ctx := createGRPCContext(map[string]string{
			"x-honeycomb-team":    legacyAPIKey,
			"x-honeycomb-dataset": "ds",
		})
		_, err := grpcClient.Export(ctx, req)
		if err != nil {
			t.Errorf(`Unexpected error: %s`, err)
		}

		events := mockTransmission.GetBlock(2)
		assert.Equal(t, 2, len(events))

		spanEvent := events[0]
		// assert.Equal(t, time.Unix(0, int64(12345)).UTC(), spanEvent.Timestamp)
		assert.Equal(t, huskyotlp.BytesToTraceID(traceID), spanEvent.Data.Get("trace.trace_id"))
		assert.Equal(t, hex.EncodeToString(spanID), spanEvent.Data.Get("trace.span_id"))
		assert.Equal(t, "span_link", spanEvent.Data.Get("span.name"))
		assert.Equal(t, "span_with_event", spanEvent.Data.Get("parent.name"))
		assert.Equal(t, "span_event", spanEvent.Data.MetaAnnotationType)
		assert.Equal(t, "event_attr_key", spanEvent.Data.Get("event_attr_val"))
	})

	t.Run("creates events for span links", func(t *testing.T) {
		t.Skip("need additional work to support inspecting outbound JSON")

		traceID := []byte{0, 0, 0, 0, 1}
		spanID := []byte{1, 0, 0, 0, 0}
		linkTraceID := []byte{0, 0, 0, 0, 2}
		linkSpanID := []byte{2, 0, 0, 0, 0}

		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: []*trace.Span{{
						Name:    "span_with_link",
						TraceId: traceID,
						SpanId:  spanID,
						Links: []*trace.Span_Link{{
							TraceId:    traceID,
							SpanId:     spanID,
							TraceState: "link_trace_state",
							Attributes: []*common.KeyValue{{
								Key: "link_attr_key", Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: "link_attr_val"}},
							}},
						}},
					}},
				}},
			}},
		}
		ctx := createGRPCContext(map[string]string{
			"x-honeycomb-team":    legacyAPIKey,
			"x-honeycomb-dataset": "ds",
		})
		_, err := grpcClient.Export(ctx, req)
		if err != nil {
			t.Errorf(`Unexpected error: %s`, err)
		}

		events := mockTransmission.GetBlock(2)
		assert.Equal(t, 2, len(events))

		spanLink := events[1]
		assert.Equal(t, huskyotlp.BytesToTraceID(traceID), spanLink.Data.Get("trace.trace_id"))
		assert.Equal(t, hex.EncodeToString(spanID), spanLink.Data.Get("trace.span_id"))
		assert.Equal(t, huskyotlp.BytesToTraceID(linkTraceID), spanLink.Data.Get("trace.link.trace_id"))
		assert.Equal(t, hex.EncodeToString(linkSpanID), spanLink.Data.Get("trace.link.span_id"))
		assert.Equal(t, "link", spanLink.Data.MetaAnnotationType)
		assert.Equal(t, "link_attr_val", spanLink.Data.Get("link_attr_key"))
	})

	t.Run("invalid headers", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{}
		body, err := proto.Marshal(req)
		assert.NoError(t, err)
		anEmptyRequestBody := bytes.NewReader(body) // Empty because we're testing headers, not the body.

		testCases := []struct {
			name                        string
			requestContentType          string
			expectedResponseStatus      int
			expectedResponseContentType string
			expectedResponseBody        string
		}{
			{
				name:                        "no key/bad content-type",
				requestContentType:          "application/nope",
				expectedResponseStatus:      http.StatusUnsupportedMediaType, // Prioritize erroring on bad content type over other header issues.
				expectedResponseContentType: "text/plain",
				expectedResponseBody:        huskyotlp.ErrInvalidContentType.Message,
			},
			{
				name:                        "no key/json",
				requestContentType:          "application/json",
				expectedResponseStatus:      http.StatusUnauthorized,
				expectedResponseContentType: "application/json",
				expectedResponseBody:        fmt.Sprintf("{\"message\":\"%s\"}", huskyotlp.ErrMissingAPIKeyHeader.Message),
			},
			{
				name:                        "no key/protobuf",
				requestContentType:          "application/protobuf",
				expectedResponseStatus:      http.StatusUnauthorized,
				expectedResponseContentType: "application/protobuf",
				expectedResponseBody:        fmt.Sprintf("\x12!%s", huskyotlp.ErrMissingAPIKeyHeader.Message),
			},
		}

		for _, tC := range testCases {
			t.Run(tC.name, func(t *testing.T) {
				muxxer := mux.NewRouter()
				router.AddOTLPMuxxer(muxxer)
				server := httptest.NewServer(muxxer)
				defer server.Close()

				request, err := http.NewRequest("POST", server.URL+"/v1/traces", anEmptyRequestBody)
				require.NoError(t, err)
				request.Header = http.Header{}
				request.Header.Set("content-type", tC.requestContentType)

				resp, err := http.DefaultClient.Do(request)
				require.NoError(t, err)

				respBody, err := io.ReadAll(resp.Body)
				require.NoError(t, err)

				assert.Equal(t, tC.expectedResponseStatus, resp.StatusCode)
				assert.Equal(t, tC.expectedResponseContentType, resp.Header.Get("content-type"))
				assert.Equal(t, tC.expectedResponseBody, string(respBody))
			})
		}
	})

	t.Run("can receive OTLP over HTTP/protobuf", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		body, err := proto.Marshal(req)
		if err != nil {
			t.Error(err)
		}

		request, _ := http.NewRequest("POST", "/v1/traces", strings.NewReader(string(body)))
		request.Header = http.Header{}
		request.Header.Set("content-type", "application/protobuf")
		request.Header.Set("x-honeycomb-team", legacyAPIKey)
		request.Header.Set("x-honeycomb-dataset", "dataset")

		currentCount, _ := router.Metrics.Get(router.metricsNames.routerOtlpTraceHttpProto)

		w := httptest.NewRecorder()
		router.postOTLPTrace(w, request)
		assert.Equal(t, w.Code, http.StatusOK)

		events := mockTransmission.GetBlock(2)
		assert.Equal(t, 2, len(events))

		v, _ := router.Metrics.Get(router.metricsNames.routerOtlpTraceHttpProto)
		assert.Equal(t, 1.0, v-currentCount)
	})

	t.Run("can receive OTLP over HTTP/protobuf with gzip encoding", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		body, err := proto.Marshal(req)
		if err != nil {
			t.Error(err)
		}

		buf := new(bytes.Buffer)
		writer := gzip.NewWriter(buf)
		writer.Write(body)
		writer.Close()
		if err != nil {
			t.Error(err)
		}

		request, _ := http.NewRequest("POST", "/v1/traces", strings.NewReader(buf.String()))
		request.Header = http.Header{}
		request.Header.Set("content-type", "application/protobuf")
		request.Header.Set("content-encoding", "gzip")
		request.Header.Set("x-honeycomb-team", legacyAPIKey)
		request.Header.Set("x-honeycomb-dataset", "dataset")

		currentCount, _ := router.Metrics.Get(router.metricsNames.routerOtlpTraceHttpProto)
		w := httptest.NewRecorder()
		router.postOTLPTrace(w, request)
		assert.Equal(t, w.Code, http.StatusOK)

		events := mockTransmission.GetBlock(2)
		assert.Equal(t, 2, len(events))

		v, _ := router.Metrics.Get(router.metricsNames.routerOtlpTraceHttpProto)
		assert.Equal(t, 1.0, v-currentCount)
	})

	t.Run("can receive OTLP over HTTP/protobuf with zstd encoding", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		body, err := proto.Marshal(req)
		if err != nil {
			t.Error(err)
		}

		buf := new(bytes.Buffer)
		writer, err := zstd.NewWriter(buf)
		if err != nil {
			t.Error(err)
		}
		writer.Write(body)
		writer.Close()
		if err != nil {
			t.Error(err)
		}

		request, _ := http.NewRequest("POST", "/v1/traces", strings.NewReader(buf.String()))
		request.Header = http.Header{}
		request.Header.Set("content-type", "application/protobuf")
		request.Header.Set("content-encoding", "zstd")
		request.Header.Set("x-honeycomb-team", legacyAPIKey)
		request.Header.Set("x-honeycomb-dataset", "dataset")

		w := httptest.NewRecorder()
		router.postOTLPTrace(w, request)
		assert.Equal(t, w.Code, http.StatusOK)

		events := mockTransmission.GetBlock(2)
		assert.Equal(t, 2, len(events))
	})

	t.Run("accepts OTLP over HTTP/JSON ", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		body, err := protojson.Marshal(req)
		if err != nil {
			t.Error(err)
		}

		request, _ := http.NewRequest("POST", "/v1/traces", bytes.NewReader(body))
		request.Header = http.Header{}
		request.Header.Set("content-type", "application/json")
		request.Header.Set("x-honeycomb-team", legacyAPIKey)
		request.Header.Set("x-honeycomb-dataset", "dataset")
		currentCount, _ := router.Metrics.Get(router.metricsNames.routerOtlpTraceHttpProto)
		jsonReqCount, _ := router.Metrics.Get(router.metricsNames.routerOtlpTraceHttpJson)
		w := httptest.NewRecorder()
		router.postOTLPTrace(w, request)
		assert.Equal(t, w.Code, http.StatusOK)
		assert.Equal(t, "{}", w.Body.String())

		events := mockTransmission.GetBlock(2)
		assert.Equal(t, 2, len(events))
		v, _ := router.Metrics.Get(router.metricsNames.routerOtlpTraceHttpProto)
		assert.Equal(t, 0.0, v-currentCount)
		jsonReqCountVal, _ := router.Metrics.Get(router.metricsNames.routerOtlpTraceHttpJson)
		assert.Equal(t, 1.0, jsonReqCountVal-jsonReqCount)
	})

	t.Run("events created with legacy keys use dataset header", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				Resource: &resource.Resource{
					Attributes: []*common.KeyValue{
						{Key: "service.name", Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: "my-service"}}},
					},
				},
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: []*trace.Span{{
						Name: "my-span",
					}},
				}},
			}},
		}
		ctx := createGRPCContext(map[string]string{
			"x-honeycomb-team":    legacyAPIKey,
			"x-honeycomb-dataset": testDatasetHeader,
		})
		_, err := grpcClient.Export(ctx, req)
		if err != nil {
			t.Errorf(`Unexpected error: %s`, err)
		}

		events := mockTransmission.GetBlock(1)
		assert.Equal(t, 1, len(events))

		event := events[0]
		assert.Equal(t, "my-dataset", event.Dataset)
		assert.Equal(t, "", event.Environment)
	})

	t.Run("events created with non-legacy keys lookup and use environment name", func(t *testing.T) {
		apiKey := "my-api-key"

		// add cached environment lookup
		router.environmentCache.addItem(apiKey, authData{environment: "local"}, time.Minute)

		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				Resource: &resource.Resource{
					Attributes: []*common.KeyValue{
						{Key: "service.name", Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: "my-service"}}},
					},
				},
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: []*trace.Span{{
						Name: "my-span",
					}},
				}},
			}},
		}
		ctx := createGRPCContext(map[string]string{
			"x-honeycomb-team": apiKey,
		})
		_, err := grpcClient.Export(ctx, req)
		if err != nil {
			t.Errorf(`Unexpected error: %s`, err)
		}

		events := mockTransmission.GetBlock(1)
		assert.Equal(t, 1, len(events))

		event := events[0]
		assert.Equal(t, "my-service", event.Dataset)
		assert.Equal(t, "local", event.Environment)
	})

	// A request whose environment cannot be looked up cannot be addressed. It
	// used to be dropped after a success response, so the sender never knew.
	t.Run("fails the request when the environment lookup fails - HTTP", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		body, err := protojson.Marshal(req)
		require.NoError(t, err)

		muxxer := mux.NewRouter()
		muxxer.Use(router.apiKeyProcessor)
		router.AddOTLPMuxxer(muxxer)
		server := httptest.NewServer(muxxer)
		defer server.Close()

		request, _ := http.NewRequest("POST", server.URL+"/v1/traces", bytes.NewReader(body))
		request.Header = http.Header{}
		request.Header.Set("content-type", "application/json")
		request.Header.Set("x-honeycomb-team", lookupFailsAPIKey)
		request.Header.Set("x-honeycomb-dataset", "dataset")

		resp, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		defer resp.Body.Close()

		assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
		respBody, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		assert.Contains(t, string(respBody), ErrEnvironmentLookup.Error())
		assert.NotContains(t, string(respBody), "key rejected", "the lookup's own error stays in the log")

		assert.Equal(t, 0, len(mockTransmission.GetBlock(0)))
	})

	t.Run("fails the request when the environment lookup fails - gRPC", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		ctx := createGRPCContext(map[string]string{
			"x-honeycomb-team":    lookupFailsAPIKey,
			"x-honeycomb-dataset": "ds",
		})
		_, err := grpcClient.Export(ctx, req)
		assert.Equal(t, codes.Internal, status.Code(err))

		assert.Equal(t, 0, len(mockTransmission.GetBlock(0)))
	})

	// When the lookup got no answer, the same request may succeed later, so the
	// sender is told to retry.
	t.Run("asks the sender to retry when the environment lookup is unavailable - HTTP", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		body, err := protojson.Marshal(req)
		require.NoError(t, err)

		muxxer := mux.NewRouter()
		muxxer.Use(router.apiKeyProcessor)
		router.AddOTLPMuxxer(muxxer)
		server := httptest.NewServer(muxxer)
		defer server.Close()

		request, _ := http.NewRequest("POST", server.URL+"/v1/traces", bytes.NewReader(body))
		request.Header = http.Header{}
		request.Header.Set("content-type", "application/json")
		request.Header.Set("x-honeycomb-team", lookupUnavailableAPIKey)
		request.Header.Set("x-honeycomb-dataset", "dataset")

		resp, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		defer resp.Body.Close()

		assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
		respBody, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		assert.Contains(t, string(respBody), "try again later")
		assert.NotContains(t, string(respBody), "auth is down")

		assert.Equal(t, 0, len(mockTransmission.GetBlock(0)))
	})

	t.Run("asks the sender to retry when the environment lookup is unavailable - gRPC", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		ctx := createGRPCContext(map[string]string{
			"x-honeycomb-team":    lookupUnavailableAPIKey,
			"x-honeycomb-dataset": "ds",
		})
		_, err := grpcClient.Export(ctx, req)
		assert.Equal(t, codes.Unavailable, status.Code(err))

		assert.Equal(t, 0, len(mockTransmission.GetBlock(0)))
	})

	t.Run("rejects bad API keys - HTTP", func(t *testing.T) {
		router.Config.(*config.MockConfig).GetAccessKeyConfigVal = config.AccessKeyConfig{
			ReceiveKeys:          []string{},
			AcceptOnlyListedKeys: true,
		}
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		body, err := protojson.Marshal(req)
		if err != nil {
			t.Error(err)
		}

		muxxer := mux.NewRouter()
		muxxer.Use(router.apiKeyProcessor)
		router.AddOTLPMuxxer(muxxer)
		server := httptest.NewServer(muxxer)
		defer server.Close()

		request, _ := http.NewRequest("POST", server.URL+"/v1/traces", bytes.NewReader(body))
		request.Header = http.Header{}
		request.Header.Set("content-type", "application/json")
		request.Header.Set("x-honeycomb-team", legacyAPIKey)
		request.Header.Set("x-honeycomb-dataset", "dataset")

		resp, err := http.DefaultClient.Do(request)
		require.NoError(t, err)

		assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
		respBody, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		assert.Contains(t, string(respBody), "not found in list of authorized keys")

		events := mockTransmission.GetBlock(0)
		assert.Equal(t, 0, len(events))
	})

	t.Run("rejects bad API keys - gRPC", func(t *testing.T) {
		router.Config.(*config.MockConfig).GetAccessKeyConfigVal = config.AccessKeyConfig{
			ReceiveKeys:          []string{},
			AcceptOnlyListedKeys: true,
		}
		defer func() {
			router.Config.(*config.MockConfig).GetAccessKeyConfigVal = config.AccessKeyConfig{
				ReceiveKeys:          []string{legacyAPIKey},
				AcceptOnlyListedKeys: false,
			}
		}()

		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		ctx := createGRPCContext(map[string]string{
			"x-honeycomb-team":    legacyAPIKey,
			"x-honeycomb-dataset": "ds",
		})
		_, err := grpcClient.Export(ctx, req)
		assert.Equal(t, codes.Unauthenticated, status.Code(err))
		assert.Contains(t, err.Error(), "not found in list of authorized keys")

		events := mockTransmission.GetBlock(0)
		assert.Equal(t, 0, len(events))
	})

	t.Run("rejects missing dataset header - gRPC", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		ctx := createGRPCContext(map[string]string{
			"x-honeycomb-team": legacyAPIKey,
		})
		_, err := grpcClient.Export(ctx, req)
		require.Error(t, err)
		assert.Equal(t, codes.Unauthenticated.String(), status.Code(err).String())

		events := mockTransmission.GetBlock(0)
		assert.Equal(t, 0, len(events))
	})

	// With EnableMigratedClassicAsEnvironment on, a classic environment that has
	// migrated in place is treated as an Environments & Services one, so receiving
	// with its classic keys no longer needs a dataset header. The handlers signal
	// this to the header validation functions by setting ri.EnvironmentName.
	// The option-off path is covered by "rejects missing dataset header" above.
	t.Run("use EnableMigratedClassicAsEnvironment", func(t *testing.T) {
		conf.EnableMigratedClassicAsEnvironment = true
		defer func() { conf.EnableMigratedClassicAsEnvironment = false }()

		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				Resource: createResource(),
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: []*trace.Span{{Name: "my-span"}},
				}},
			}},
		}
		body, err := protojson.Marshal(req)
		require.NoError(t, err)

		t.Run("accepted without a dataset header - HTTP", func(t *testing.T) {
			request, _ := http.NewRequest("POST", "/v1/traces", bytes.NewReader(body))
			request.Header = http.Header{}
			request.Header.Set("content-type", "application/json")
			request.Header.Set("x-honeycomb-team", migratedClassicAPIKey)

			w := httptest.NewRecorder()
			router.postOTLPTrace(w, request)
			require.Equal(t, http.StatusOK, w.Code, "a classic key in a migrated environment no longer needs the dataset header")

			events := mockTransmission.GetBlock(1)
			require.Equal(t, 1, len(events), "the accepted span should be sent upstream")
			assert.Equal(t, testServiceName, events[0].Dataset, "with no header sent, the dataset comes from service.name")
			assert.Equal(t, migratedEnvName, events[0].Environment, "the event's environment name should be the migrated one")
		})

		t.Run("accepted without a dataset header - gRPC", func(t *testing.T) {
			ctx := createGRPCContext(map[string]string{"x-honeycomb-team": migratedClassicAPIKey})
			_, err := grpcClient.Export(ctx, req)
			require.NoError(t, err, "a classic key in a migrated environment no longer needs the dataset header")

			events := mockTransmission.GetBlock(1)
			require.Equal(t, 1, len(events), "the accepted span should be sent upstream")
			assert.Equal(t, testServiceName, events[0].Dataset, "with no header sent, the dataset comes from service.name")
			assert.Equal(t, migratedEnvName, events[0].Environment, "the event's environment name should be the migrated one")
		})

		t.Run("ignores the dataset header - HTTP", func(t *testing.T) {
			request, _ := http.NewRequest("POST", "/v1/traces", bytes.NewReader(body))
			request.Header = http.Header{}
			request.Header.Set("content-type", "application/json")
			request.Header.Set("x-honeycomb-team", migratedClassicAPIKey)
			request.Header.Set("x-honeycomb-dataset", testDatasetHeader)

			w := httptest.NewRecorder()
			router.postOTLPTrace(w, request)
			require.Equal(t, http.StatusOK, w.Code, "a request with both a header and service.name is still accepted")

			events := mockTransmission.GetBlock(1)
			require.Equal(t, 1, len(events), "the accepted span should be sent upstream")
			assert.Equal(t, testServiceName, events[0].Dataset, "the dataset should come from service.name, not the header")
			assert.Equal(t, migratedEnvName, events[0].Environment, "the event's environment name should be the migrated one")
		})

		t.Run("ignores the dataset header - gRPC", func(t *testing.T) {
			ctx := createGRPCContext(map[string]string{
				"x-honeycomb-team":    migratedClassicAPIKey,
				"x-honeycomb-dataset": testDatasetHeader,
			})
			_, err := grpcClient.Export(ctx, req)
			require.NoError(t, err, "a request with both a header and service.name is still accepted")

			events := mockTransmission.GetBlock(1)
			require.Equal(t, 1, len(events), "the accepted span should be sent upstream")
			assert.Equal(t, testServiceName, events[0].Dataset, "the dataset should come from service.name, not the header")
			assert.Equal(t, migratedEnvName, events[0].Environment, "the event's environment name should be the migrated one")
		})

		// SendKeyMode "all" replaces the incoming key, so only a lookup against
		// the replacement key can find the migrated environment.
		t.Run("with a replaced key", func(t *testing.T) {
			conf.GetAccessKeyConfigVal = config.AccessKeyConfig{
				SendKey:     migratedClassicAPIKey,
				SendKeyMode: "all",
			}
			defer func() { conf.GetAccessKeyConfigVal = config.AccessKeyConfig{} }()

			t.Run("environment lookup uses the replacement key - HTTP", func(t *testing.T) {
				request, _ := http.NewRequest("POST", "/v1/traces", bytes.NewReader(body))
				request.Header = http.Header{}
				request.Header.Set("content-type", "application/json")
				request.Header.Set("x-honeycomb-team", unmigratedClassicAPIKey)

				w := httptest.NewRecorder()
				router.postOTLPTrace(w, request)
				require.Equal(t, http.StatusOK, w.Code, "the environment lookup must use the replacement key, not the incoming one")

				events := mockTransmission.GetBlock(1)
				require.Equal(t, 1, len(events), "the accepted span should be sent upstream")
				assert.Equal(t, migratedEnvName, events[0].Environment, "the replacement key's environment should be the one resolved")
			})

			t.Run("environment lookup uses the replacement key - gRPC", func(t *testing.T) {
				ctx := createGRPCContext(map[string]string{"x-honeycomb-team": unmigratedClassicAPIKey})
				_, err := grpcClient.Export(ctx, req)
				require.NoError(t, err, "the environment lookup must use the replacement key, not the incoming one")

				events := mockTransmission.GetBlock(1)
				require.Equal(t, 1, len(events), "the accepted span should be sent upstream")
				assert.Equal(t, migratedEnvName, events[0].Environment, "the replacement key's environment should be the one resolved")
			})
		})

		t.Run("an unmigrated environment is unaffected", func(t *testing.T) {
			t.Run("still uses the dataset header", func(t *testing.T) {
				w := sendOTLPTrace(t, router, unmigratedClassicAPIKey, testDatasetHeader, req)
				require.Equal(t, http.StatusOK, w.Code, "a classic key sending the dataset header is always accepted")

				events := mockTransmission.GetBlock(1)
				require.Equal(t, 1, len(events), "the accepted span should be sent upstream")
				assert.Equal(t, testDatasetHeader, events[0].Dataset, "an unmigrated environment still takes its dataset from the header")
				assert.Equal(t, "", events[0].Environment, "an unmigrated environment resolves no name")
			})

			t.Run("still requires the dataset header", func(t *testing.T) {
				w := sendOTLPTrace(t, router, unmigratedClassicAPIKey, "", req)
				assert.Equal(t, http.StatusUnauthorized, w.Code, "the option does not excuse an unmigrated environment from the dataset header")

				events := mockTransmission.GetBlock(0)
				assert.Equal(t, 0, len(events), "a rejected request produces no event")
			})
		})
	})

	// While the option is off, Refinery treats a migrated environment like an unmigrated one.
	t.Run("EnableMigratedClassicAsEnvironment off leaves a migrated environment alone", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				Resource: resourceWithServiceName(testServiceName),
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: []*trace.Span{{Name: "my-span"}},
				}},
			}},
		}

		t.Run("still uses the dataset header", func(t *testing.T) {
			w := sendOTLPTrace(t, router, migratedClassicAPIKey, testDatasetHeader, req)
			require.Equal(t, http.StatusOK, w.Code, "a classic key sending the dataset header is always accepted")

			events := mockTransmission.GetBlock(1)
			require.Equal(t, 1, len(events), "the accepted span should be sent upstream")
			assert.Equal(t, testDatasetHeader, events[0].Dataset, "with the option off, the dataset still comes from the header")
			assert.Equal(t, "", events[0].Environment, "with the option off, a classic key's environment is never looked up")
		})

		t.Run("still requires the dataset header", func(t *testing.T) {
			w := sendOTLPTrace(t, router, migratedClassicAPIKey, "", req)
			assert.Equal(t, http.StatusUnauthorized, w.Code, "with the option off, a migrated environment is rejected the same as an unmigrated one")

			events := mockTransmission.GetBlock(0)
			assert.Equal(t, 0, len(events), "a rejected request produces no event")
		})
	})

	// An E&S key always resolves an environment name, so it takes the same
	// dataset-clearing branch a migrated Classic environment does. That branch
	// must stay invisible here: an E&S key's dataset has never come from the
	// header, at either setting of the option.
	t.Run("EnableMigratedClassicAsEnvironment leaves E&S traffic alone", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				Resource: resourceWithServiceName(testServiceName),
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: []*trace.Span{{Name: "my-span"}},
				}},
			}},
		}

		for _, option := range []struct {
			name  string
			state bool
		}{
			{"option off", false},
			{"option on", true},
		} {
			t.Run(option.name, func(t *testing.T) {
				conf.EnableMigratedClassicAsEnvironment = option.state
				defer func() { conf.EnableMigratedClassicAsEnvironment = false }()

				for _, tc := range []struct {
					name          string
					datasetHeader string
				}{
					{"without a dataset header", ""},
					{"with a dataset header", testDatasetHeader},
				} {
					t.Run(tc.name+" - HTTP", func(t *testing.T) {
						w := sendOTLPTrace(t, router, esAPIKey, tc.datasetHeader, req)
						require.Equal(t, http.StatusOK, w.Code, "an E&S key is accepted with or without a dataset header")

						events := mockTransmission.GetBlock(1)
						require.Equal(t, 1, len(events), "the accepted span should be sent upstream")
						assert.Equal(t, testServiceName, events[0].Dataset, "an E&S key's dataset comes from service.name, never the header")
						assert.Equal(t, esEnvName, events[0].Environment, "an E&S key's environment is unaffected by the option")
					})

					t.Run(tc.name+" - gRPC", func(t *testing.T) {
						headers := map[string]string{"x-honeycomb-team": esAPIKey}
						if tc.datasetHeader != "" {
							headers["x-honeycomb-dataset"] = tc.datasetHeader
						}
						_, err := grpcClient.Export(createGRPCContext(headers), req)
						require.NoError(t, err, "an E&S key is accepted with or without a dataset header")

						events := mockTransmission.GetBlock(1)
						require.Equal(t, 1, len(events), "the accepted span should be sent upstream")
						assert.Equal(t, testServiceName, events[0].Dataset, "an E&S key's dataset comes from service.name, never the header")
						assert.Equal(t, esEnvName, events[0].Environment, "an E&S key's environment is unaffected by the option")
					})
				}
			})
		}
	})

	t.Run("spans record incoming user agent - gRPC", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		ctx := createGRPCContext(map[string]string{
			"x-honeycomb-team":    legacyAPIKey,
			"x-honeycomb-dataset": "ds",
			"user-agent":          "my-user-agent",
		})
		_, err := grpcClient.Export(ctx, req)
		if err != nil {
			t.Errorf(`Unexpected error: %s`, err)
		}

		events := mockTransmission.GetBlock(2)
		assert.Equal(t, 2, len(events))

		event := events[0]
		// Note: GRPC clients override the user-agent header with their own value.
		// This is expected behavior and differs from HTTP where custom user-agents are preserved.
		assert.Regexp(t, `^grpc-go/\d+\.\d+\.\d+$`, event.Data.MetaRefineryIncomingUserAgent)
	})

	t.Run("spans record incoming user agent - HTTP", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		body, err := protojson.Marshal(req)
		if err != nil {
			t.Error(err)
		}

		request, _ := http.NewRequest("POST", "/v1/traces", bytes.NewReader(body))
		request.Header = http.Header{}
		request.Header.Set("content-type", "application/json")
		request.Header.Set("x-honeycomb-team", legacyAPIKey)
		request.Header.Set("x-honeycomb-dataset", "dataset")
		request.Header.Set("user-agent", "my-user-agent")

		w := httptest.NewRecorder()
		router.postOTLPTrace(w, request)

		events := mockTransmission.GetBlock(2)
		assert.Equal(t, 2, len(events))

		event := events[0]
		assert.Equal(t, "my-user-agent", event.Data.MetaRefineryIncomingUserAgent)
	})

	t.Run("postOTLPTrace error cases", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}

		t.Run("unsupported content type", func(t *testing.T) {
			body, err := proto.Marshal(req)
			require.NoError(t, err)

			request, _ := http.NewRequest("POST", "/v1/traces", bytes.NewReader(body))
			request.Header = http.Header{}
			request.Header.Set("content-type", "application/xml") // Unsupported content type
			request.Header.Set("x-honeycomb-team", legacyAPIKey)
			request.Header.Set("x-honeycomb-dataset", "dataset")

			w := httptest.NewRecorder()
			router.postOTLPTrace(w, request)

			assert.Equal(t, http.StatusUnsupportedMediaType, w.Code)
			assert.Contains(t, w.Body.String(), "unsupported content-type")
		})

		t.Run("malformed protobuf body", func(t *testing.T) {
			// Send invalid protobuf data
			invalidBody := []byte("this is not valid protobuf data")

			request, _ := http.NewRequest("POST", "/v1/traces", bytes.NewReader(invalidBody))
			request.Header = http.Header{}
			request.Header.Set("content-type", "application/protobuf")
			request.Header.Set("x-honeycomb-team", legacyAPIKey)
			request.Header.Set("x-honeycomb-dataset", "dataset")

			w := httptest.NewRecorder()
			router.postOTLPTrace(w, request)

			assert.Equal(t, http.StatusBadRequest, w.Code)

			assert.Contains(t, w.Body.String(), "failed to parse OTLP request body")
			assert.NotContains(t, w.Body.String(), "proto:", "response reports general error, not the decoder's cause")

			events := router.Logger.(*logger.MockLogger).Events
			require.NotEmpty(t, events)
			logged := events[len(events)-1].Fields
			assert.Equal(t, "failed to parse OTLP request body", logged["error"])
			assert.Contains(t, logged["cause"], "failed to parse OTLP request body: proto:", "log includes the decoder's error as cause")
		})

		t.Run("malformed JSON body", func(t *testing.T) {
			// Send invalid JSON data
			invalidBody := []byte(`{"invalid": json syntax}`)

			request, _ := http.NewRequest("POST", "/v1/traces", bytes.NewReader(invalidBody))
			request.Header = http.Header{}
			request.Header.Set("content-type", "application/json")
			request.Header.Set("x-honeycomb-team", legacyAPIKey)
			request.Header.Set("x-honeycomb-dataset", "dataset")

			w := httptest.NewRecorder()
			router.postOTLPTrace(w, request)

			assert.Equal(t, http.StatusBadRequest, w.Code)

			assert.Contains(t, w.Body.String(), "failed to parse OTLP request body")
			assert.NotContains(t, w.Body.String(), "cannot parse JSON", "response reports general error, not the decoder's cause")

			events := router.Logger.(*logger.MockLogger).Events
			require.NotEmpty(t, events)
			logged := events[len(events)-1].Fields
			assert.Equal(t, "failed to parse OTLP request body", logged["error"])
			assert.Contains(t, logged["cause"], "failed to parse OTLP request body: cannot parse JSON", "log includes the decoder's error as cause")
		})

		t.Run("empty body", func(t *testing.T) {
			request, _ := http.NewRequest("POST", "/v1/traces", bytes.NewReader([]byte{}))
			request.Header = http.Header{}
			request.Header.Set("content-type", "application/json")
			request.Header.Set("x-honeycomb-team", legacyAPIKey)
			request.Header.Set("x-honeycomb-dataset", "dataset")

			w := httptest.NewRecorder()
			router.postOTLPTrace(w, request)

			assert.Equal(t, http.StatusBadRequest, w.Code)
			assert.NotEmpty(t, w.Body.String())
		})

		t.Run("oversized request body", func(t *testing.T) {
			// Create a very large request that exceeds defaultMaxRequestBodySize (20MB)
			largeSpans := make([]*trace.Span, 0)
			// Create many spans with large attribute values to exceed the limit
			for i := 0; i < 1000; i++ {
				largeValue := strings.Repeat("x", 50000) // 50KB per span
				span := &trace.Span{
					Name: "large-span",
					Attributes: []*common.KeyValue{{
						Key:   "large_attr",
						Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: largeValue}},
					}},
				}
				largeSpans = append(largeSpans, span)
			}

			largeReq := &collectortrace.ExportTraceServiceRequest{
				ResourceSpans: []*trace.ResourceSpans{{
					ScopeSpans: []*trace.ScopeSpans{{
						Spans: largeSpans,
					}},
				}},
			}

			body, err := protojson.Marshal(largeReq)
			require.NoError(t, err)

			// Verify the body is actually large enough
			require.Greater(t, len(body), defaultMaxRequestBodySize, "Test body should exceed max request size")

			request, _ := http.NewRequest("POST", "/v1/traces", bytes.NewReader(body))
			request.Header = http.Header{}
			request.Header.Set("content-type", "application/json")
			request.Header.Set("x-honeycomb-team", legacyAPIKey)
			request.Header.Set("x-honeycomb-dataset", "dataset")

			w := httptest.NewRecorder()
			router.postOTLPTrace(w, request)

			assert.Equal(t, http.StatusBadRequest, w.Code)
			assert.NotEmpty(t, w.Body.String())
		})
	})

	t.Run("use SendKeyMode override", func(t *testing.T) {
		req := &collectortrace.ExportTraceServiceRequest{
			ResourceSpans: []*trace.ResourceSpans{{
				ScopeSpans: []*trace.ScopeSpans{{
					Spans: helperOTLPRequestSpansWithStatus(),
				}},
			}},
		}
		body, err := protojson.Marshal(req)
		if err != nil {
			t.Error(err)
		}

		for _, tt := range []struct {
			apiKey         string
			sendKey        string
			receiverKeys   []string
			mode           string
			acceptOnly     bool
			wantStatus     int
			wantBody       string
			wantEventCount int
		}{
			{
				sendKey:    "my-send-key",
				mode:       "none",
				wantStatus: http.StatusUnauthorized,
				wantBody:   `{"message":"missing 'x-honeycomb-team' header"}`,
			},
			{
				mode:       "none",
				wantStatus: http.StatusUnauthorized,
				wantBody:   `{"message":"missing 'x-honeycomb-team' header"}`,
			},
			{
				sendKey:        "my-send-key",
				mode:           "all",
				wantStatus:     http.StatusOK,
				wantBody:       "{}",
				wantEventCount: 2,
			},
			{
				mode:       "all",
				wantStatus: http.StatusUnauthorized,
				wantBody:   `{"message":"missing 'x-honeycomb-team' header"}`,
			},
			{
				sendKey:    "my-send-key",
				mode:       "nonblank",
				wantStatus: http.StatusUnauthorized,
				wantBody:   `{"message":"missing 'x-honeycomb-team' header"}`,
			},
			{
				mode:       "nonblank",
				wantStatus: http.StatusUnauthorized,
				wantBody:   `{"message":"missing 'x-honeycomb-team' header"}`,
			},
			{
				apiKey:         "my-api-key",
				sendKey:        "my-send-key",
				mode:           "nonblank",
				wantStatus:     http.StatusOK,
				wantBody:       "{}",
				wantEventCount: 2,
			},
			{
				apiKey:         "my-api-key",
				mode:           "nonblank",
				wantStatus:     http.StatusOK,
				wantBody:       "{}",
				wantEventCount: 2,
			},
			{
				sendKey:    "my-send-key",
				mode:       "invalid-mode",
				wantStatus: http.StatusUnauthorized,
				wantBody:   `{"message":"missing 'x-honeycomb-team' header"}`,
			},
			{
				mode:       "invalid-mode",
				wantStatus: http.StatusUnauthorized,
				wantBody:   `{"message":"missing 'x-honeycomb-team' header"}`,
			},
			{
				apiKey:         "my-api-key",
				sendKey:        "my-send-key",
				receiverKeys:   []string{"my-api-key"},
				mode:           "listedonly",
				wantStatus:     http.StatusOK,
				wantBody:       "{}",
				wantEventCount: 2,
			},
			{
				sendKey:    "my-send-key",
				mode:       "listedonly",
				wantStatus: http.StatusUnauthorized,
				wantBody:   `{"message":"missing 'x-honeycomb-team' header"}`,
			},
			{
				mode:       "listedonly",
				wantStatus: http.StatusUnauthorized,
				wantBody:   `{"message":"missing 'x-honeycomb-team' header"}`,
			},
			{
				sendKey:        "my-send-key",
				mode:           "missingonly",
				wantStatus:     http.StatusOK,
				wantBody:       "{}",
				wantEventCount: 2,
			},
			{
				mode:       "missingonly",
				wantStatus: http.StatusUnauthorized,
				wantBody:   `{"message":"missing 'x-honeycomb-team' header"}`,
			},
			{
				apiKey:         "my-api-key",
				sendKey:        "my-send-key",
				receiverKeys:   []string{},
				mode:           "unlisted",
				wantStatus:     http.StatusOK,
				wantBody:       "{}",
				wantEventCount: 2,
			},
			{
				sendKey:    "my-send-key",
				mode:       "unlisted",
				wantStatus: http.StatusUnauthorized,
				wantBody:   `{"message":"missing 'x-honeycomb-team' header"}`,
			},
			{
				mode:       "unlisted",
				wantStatus: http.StatusUnauthorized,
				wantBody:   `{"message":"missing 'x-honeycomb-team' header"}`,
			},
			// With AcceptOnlyListedKeys, the caller's own key must be listed,
			// whatever SendKeyMode would replace it with.
			{
				apiKey:         "my-api-key",
				sendKey:        "my-send-key",
				receiverKeys:   []string{"my-api-key"},
				mode:           "all",
				acceptOnly:     true,
				wantStatus:     http.StatusOK,
				wantBody:       "{}",
				wantEventCount: 2,
			},
			{
				apiKey:       "my-api-key",
				sendKey:      "my-send-key",
				receiverKeys: []string{"other-key"},
				mode:         "all",
				acceptOnly:   true,
				wantStatus:   http.StatusUnauthorized,
				wantBody:     `{"message":"api key my-api-k... not found in list of authorized keys"}`,
			},
			{
				apiKey:       "my-api-key",
				sendKey:      "my-send-key",
				receiverKeys: []string{"other-key"},
				mode:         "nonblank",
				acceptOnly:   true,
				wantStatus:   http.StatusUnauthorized,
				wantBody:     `{"message":"api key my-api-k... not found in list of authorized keys"}`,
			},
			{
				apiKey:       "my-api-key",
				sendKey:      "my-send-key",
				receiverKeys: []string{"other-key"},
				mode:         "unlisted",
				acceptOnly:   true,
				wantStatus:   http.StatusUnauthorized,
				wantBody:     `{"message":"api key my-api-k... not found in list of authorized keys"}`,
			},
			{
				sendKey:      "my-send-key",
				receiverKeys: []string{"other-key"},
				mode:         "all",
				acceptOnly:   true,
				wantStatus:   http.StatusUnauthorized,
				wantBody:     `{"message":"api key ... not found in list of authorized keys"}`,
			},
			{
				sendKey:      "my-send-key",
				receiverKeys: []string{"other-key"},
				mode:         "missingonly",
				acceptOnly:   true,
				wantStatus:   http.StatusUnauthorized,
				wantBody:     `{"message":"api key ... not found in list of authorized keys"}`,
			},
		} {
			t.Run(fmt.Sprintf("ApiKey %s SendKeyMode %s SendKey %s AcceptOnlyListedKeys %v", tt.apiKey, tt.mode, tt.sendKey, tt.acceptOnly), func(t *testing.T) {
				router.environmentCache.addItem(tt.apiKey, authData{environment: "local"}, time.Minute)
				router.environmentCache.addItem(tt.sendKey, authData{environment: "local"}, time.Minute)

				// HTTP
				request, _ := http.NewRequest("POST", "/v1/traces", bytes.NewReader(body))
				request.Header = http.Header{}
				if len(tt.apiKey) > 0 {
					request.Header.Set("x-honeycomb-team", tt.apiKey)
				}
				request.Header.Set("content-type", "application/json")
				w := httptest.NewRecorder()
				router.Config.(*config.MockConfig).GetAccessKeyConfigVal = config.AccessKeyConfig{
					SendKey:              tt.sendKey,
					SendKeyMode:          tt.mode,
					ReceiveKeys:          tt.receiverKeys,
					AcceptOnlyListedKeys: tt.acceptOnly,
				}
				router.postOTLPTrace(w, request)
				require.Equal(t, tt.wantStatus, w.Code)
				require.Equal(t, tt.wantBody, w.Body.String())

				if tt.wantEventCount > 0 {
					events := mockTransmission.GetBlock(tt.wantEventCount)
					assert.Equal(t, tt.wantEventCount, len(events))
				}

				// gRPC
				opts := map[string]string{}
				if len(tt.apiKey) > 0 {
					opts["x-honeycomb-team"] = tt.apiKey
				}
				ctx := createGRPCContext(opts)
				_, err := grpcClient.Export(ctx, req)
				if tt.wantStatus == http.StatusOK {
					require.NoError(t, err)
				} else {
					require.Equal(t, codes.Unauthenticated, status.Code(err))
				}

				if tt.wantEventCount > 0 {
					events := mockTransmission.GetBlock(tt.wantEventCount)
					assert.Equal(t, tt.wantEventCount, len(events))
				}
			})
		}
	})
}

// resourceWithServiceName builds an OTLP resource with only service.name.
func resourceWithServiceName(serviceName string) *resource.Resource {
	return &resource.Resource{
		Attributes: []*common.KeyValue{
			{Key: "service.name", Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: serviceName}}},
		},
	}
}

// otlpTraceRequestWithTraceID builds a span with an explicit trace.trace_id
// attribute, so it is held and sampled as part of a trace. An event with no
// trace_id is not part of a trace and goes straight upstream.
func otlpTraceRequestWithTraceID(traceID string) *collectortrace.ExportTraceServiceRequest {
	return &collectortrace.ExportTraceServiceRequest{
		ResourceSpans: []*trace.ResourceSpans{{
			Resource: resourceWithServiceName(testServiceName),
			ScopeSpans: []*trace.ScopeSpans{{
				Spans: []*trace.Span{{
					Name: "my-span",
					Attributes: []*common.KeyValue{
						{Key: "trace.trace_id", Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: traceID}}},
					},
				}},
			}},
		}},
	}
}

// sendOTLPTrace POSTs a trace request through postOTLPTrace and returns the
// recorded response. A blank datasetHeader sends no dataset header at all.
func sendOTLPTrace(t *testing.T, router *Router, apiKey, datasetHeader string, req *collectortrace.ExportTraceServiceRequest) *httptest.ResponseRecorder {
	body, err := protojson.Marshal(req)
	require.NoError(t, err)

	request, _ := http.NewRequest("POST", "/v1/traces", bytes.NewReader(body))
	request.Header = http.Header{}
	request.Header.Set("content-type", "application/json")
	request.Header.Set("x-honeycomb-team", apiKey)
	if datasetHeader != "" {
		request.Header.Set("x-honeycomb-dataset", datasetHeader)
	}

	w := httptest.NewRecorder()
	router.postOTLPTrace(w, request)
	return w
}

func helperOTLPRequestSpansWithoutStatus() []*trace.Span {
	now := time.Now()
	return []*trace.Span{
		{
			StartTimeUnixNano: uint64(now.UnixNano()),
			Events: []*trace.Span_Event{
				{
					TimeUnixNano: uint64(now.UnixNano()),
					Attributes: []*common.KeyValue{
						{
							Key: "attribute_key",
							Value: &common.AnyValue{
								Value: &common.AnyValue_StringValue{StringValue: "attribute_value"},
							},
						},
					},
				},
			},
		},
	}
}

func helperOTLPRequestSpansWithStatus() []*trace.Span {
	now := time.Now()
	return []*trace.Span{
		{
			TraceId:           []byte{0, 0, 0, 0, 1},
			SpanId:            []byte{1, 0, 0, 0, 0},
			Name:              "span_with_event",
			StartTimeUnixNano: uint64(now.UnixNano()),
			Events: []*trace.Span_Event{
				{
					TimeUnixNano: uint64(now.UnixNano()),
					Attributes: []*common.KeyValue{
						{
							Key: "attribute_key",
							Value: &common.AnyValue{
								Value: &common.AnyValue_StringValue{StringValue: "attribute_value"},
							},
						},
					},
				},
			},
			Status: &trace.Status{Code: trace.Status_STATUS_CODE_OK},
		},
	}
}
