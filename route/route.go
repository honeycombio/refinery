package route

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/mux"
	jsoniter "github.com/json-iterator/go"
	"github.com/klauspost/compress/zstd"
	"github.com/pelletier/go-toml/v2"
	"github.com/tinylib/msgp/msgp"
	"github.com/vmihailenco/msgpack/v5"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthserver "google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"gopkg.in/yaml.v3"

	// grpc/gzip compressor, auto registers on import
	_ "google.golang.org/grpc/encoding/gzip"

	// grpc/zstd compressor, auto registers on import
	_ "github.com/honeycombio/refinery/internal/grpccomp"

	huskyotlp "github.com/honeycombio/husky/otlp"

	"github.com/honeycombio/refinery/collect"
	"github.com/honeycombio/refinery/config"
	"github.com/honeycombio/refinery/internal/health"
	"github.com/honeycombio/refinery/logger"
	"github.com/honeycombio/refinery/metrics"
	"github.com/honeycombio/refinery/sharder"
	"github.com/honeycombio/refinery/transmit"
	"github.com/honeycombio/refinery/types"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/trace"
	collectorlogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
)

const (
	traceIDShortLength     = 8
	traceIDLongLength      = 16
	GRPCMessageSizeMax int = 5_000_000 // 5MB
	HTTPMessageSizeMax     = 5_000_000 // 5MB
	defaultSampleRate      = 1
)

type Router struct {
	Config               config.Config         `inject:""`
	Logger               logger.Logger         `inject:""`
	Health               health.Reporter       `inject:""`
	HTTPTransport        *http.Transport       `inject:"upstreamTransport"`
	UpstreamTransmission transmit.Transmission `inject:"upstreamTransmission"`
	PeerTransmission     transmit.Transmission `inject:"peerTransmission"`
	Sharder              sharder.Sharder       `inject:""`
	Collector            collect.Collector     `inject:""`
	Metrics              metrics.Metrics       `inject:"metrics"`
	Tracer               trace.Tracer          `inject:"tracer"`

	// version is set on startup so that the router may answer HTTP requests for
	// the version
	versionStr string

	proxyClient *http.Client

	// type indicates whether this should listen for incoming events or content
	// redirected from a peer
	routerType types.RouterType

	// iopLogger is a logger that knows whether it's incoming or peer
	iopLogger iopLogger

	zstdDecoder *zstd.Decoder

	server     *http.Server
	grpcServer *grpc.Server
	doneWG     sync.WaitGroup
	donech     chan struct{}

	environmentCache *environmentCache
	hsrv             *healthserver.Server

	metricsNames routerMetricKeys
}

type BatchResponse struct {
	Status int    `json:"status"`
	Error  string `json:"error,omitempty"`
}

type iopLogger struct {
	logger.Logger
	incomingOrPeer string
}

func (i *iopLogger) Debug() logger.Entry {
	return i.Logger.Debug().WithField("router_iop", i.incomingOrPeer)
}

func (i *iopLogger) Info() logger.Entry {
	return i.Logger.Info().WithField("router_iop", i.incomingOrPeer)
}

func (i *iopLogger) Error() logger.Entry {
	return i.Logger.Error().WithField("router_iop", i.incomingOrPeer)
}

// ShareEnvironmentCache makes r use the environment cache of other, which must
// already be listening, so that the two routers look up each API key once
// between them instead of once each.
func (r *Router) ShareEnvironmentCache(other *Router) {
	r.environmentCache = other.environmentCache
}

func (r *Router) SetVersion(ver string) {
	r.versionStr = ver
}

func (r *Router) SetType(rt types.RouterType) {
	r.routerType = rt
}

var routerMetrics = []metrics.Metadata{
	{Name: "_router_proxied", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of events proxied to another refinery"},
	{Name: "_router_event", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of events received"},
	{Name: "_router_event_bytes", Type: metrics.Histogram, Unit: metrics.Bytes, Description: "the number of bytes per event received"},
	{Name: "_router_span", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of spans received"},
	{Name: "_router_dropped", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of events dropped because the channel was full"},
	{Name: "_router_nonspan", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of non-span events received"},
	{Name: "_router_peer", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of spans proxied to a peer"},
	{Name: "_router_batch", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of batches of events received"},
	{Name: "_router_batch_events", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of events received in batches"},
	{Name: "_router_otlp_events", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of events received in otlp requests"},
	{Name: "_router_otlp_log_http_proto", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of otlp log http/protobuf requests received"},
	{Name: "_router_otlp_log_http_json", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of otlp log http/json requests received"},
	{Name: "_router_otlp_log_grpc", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of otlp log grpc requests received"},
	{Name: "_router_otlp_trace_http_proto", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of otlp trace http/protobuf requests received"},
	{Name: "_router_otlp_trace_http_json", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of otlp trace http/json requests received"},
	{Name: "_router_otlp_trace_grpc", Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of otlp trace grpc requests received"},
	{Name: "bytes_received_traces", Type: metrics.Counter, Unit: metrics.Bytes, Description: "the number of bytes received in trace events"},
	{Name: "bytes_received_logs", Type: metrics.Counter, Unit: metrics.Bytes, Description: "the number of bytes received in log events"},
}

func (r *Router) registerMetricNames() {
	for _, metric := range routerMetrics {
		fullname := r.routerType.String() + metric.Name
		switch metric.Name {
		case "_router_proxied":
			r.metricsNames.routerProxied = fullname
		case "_router_event":
			r.metricsNames.routerEvent = fullname
		case "_router_event_bytes":
			r.metricsNames.routerEventBytes = fullname
		case "_router_span":
			r.metricsNames.routerSpan = fullname
		case "_router_dropped":
			r.metricsNames.routerDropped = fullname
		case "_router_nonspan":
			r.metricsNames.routerNonspan = fullname
		case "_router_peer":
			r.metricsNames.routerPeer = fullname
		case "_router_batch":
			r.metricsNames.routerBatch = fullname
		case "_router_batch_events":
			r.metricsNames.routerBatchEvents = fullname
		case "_router_otlp_log_http_json":
			r.metricsNames.routerOtlpLogHttpJson = fullname
		case "_router_otlp_log_http_proto":
			r.metricsNames.routerOtlpLogHttpProto = fullname
		case "_router_otlp_log_grpc":
			r.metricsNames.routerOtlpLogGrpc = fullname
		case "_router_otlp_trace_http_proto":
			r.metricsNames.routerOtlpTraceHttpProto = fullname
		case "_router_otlp_trace_http_json":
			r.metricsNames.routerOtlpTraceHttpJson = fullname
		case "_router_otlp_trace_grpc":
			r.metricsNames.routerOtlpTraceGrpc = fullname
		case "_router_otlp_events":
			r.metricsNames.routerOtlpEvents = fullname
		}

		metric.Name = fullname
		r.Metrics.Register(metric)
	}
}

type routerMetricKeys struct {
	routerProxied            string
	routerEvent              string
	routerEventBytes         string
	routerSpan               string
	routerDropped            string
	routerNonspan            string
	routerPeer               string
	routerBatch              string
	routerBatchEvents        string
	routerOtlpLogHttpJson    string
	routerOtlpLogHttpProto   string
	routerOtlpLogGrpc        string
	routerOtlpTraceHttpProto string
	routerOtlpTraceHttpJson  string
	routerOtlpTraceGrpc      string
	routerOtlpEvents         string
}

// LnS spins up the Listen and Serve portion of the router. A router is
// initialized as being for either incoming traffic from clients or traffic from
// a peer. They listen on different addresses so peer traffic can be
// prioritized.
func (r *Router) LnS() {
	r.iopLogger = iopLogger{
		Logger:         r.Logger,
		incomingOrPeer: r.routerType.String(),
	}

	r.proxyClient = &http.Client{
		Timeout:   time.Second * 10,
		Transport: r.HTTPTransport,
	}
	// The peer router shares the incoming router's cache, see ShareEnvironmentCache.
	if r.environmentCache == nil {
		for _, metric := range environmentLookupMetrics {
			r.Metrics.Register(metric)
		}
		r.environmentCache = newEnvironmentCache(r.Config.GetEnvironmentCacheTTL, r.timedLookupEnvironment)
	}

	var err error
	r.zstdDecoder, err = makeDecoders(0)
	if err != nil {
		r.iopLogger.Error().Logf("couldn't start zstd decoder: %s", err.Error())
		return
	}

	r.registerMetricNames()

	muxxer := mux.NewRouter()

	muxxer.Use(r.setResponseHeaders)
	muxxer.Use(r.requestLogger)
	muxxer.Use(r.panicCatcher)

	muxxer.HandleFunc("/alive", r.alive).Name("local health")
	muxxer.HandleFunc("/ready", r.ready).Name("local readiness")
	muxxer.HandleFunc("/panic", r.panic).Name("intentional panic")
	muxxer.HandleFunc("/version", r.version).Name("report version info")

	// require a local auth for query usage
	queryMuxxer := muxxer.PathPrefix("/query/").Methods("GET").Subrouter()
	queryMuxxer.Use(r.queryTokenChecker)

	queryMuxxer.HandleFunc("/trace/{traceID}", r.debugTrace).Name("get debug information for given trace ID")
	queryMuxxer.HandleFunc("/rules/{format}/{dataset}", r.getSamplerRules).Name("get formatted sampler rules for given dataset")
	queryMuxxer.HandleFunc("/allrules/{format}", r.getAllSamplerRules).Name("get formatted sampler rules for all datasets")
	queryMuxxer.HandleFunc("/configmetadata", r.getConfigMetadata).Name("get configuration metadata")

	// require an auth header for events and batches
	authedMuxxer := muxxer.PathPrefix("/1/").Methods("POST").Subrouter()
	authedMuxxer.UseEncodedPath()
	authedMuxxer.Use(r.apiKeyProcessor)

	// handle events and batches
	// Adds the OpenTelemetry instrumentation to the handler to enable tracing
	authedMuxxer.Handle("/events/{datasetName}", otelhttp.NewHandler(http.HandlerFunc(r.event), "handle_event")).Name("event")
	authedMuxxer.Handle("/batch/{datasetName}", otelhttp.NewHandler(http.HandlerFunc(r.batch), "handle_batch")).Name("batch")

	r.AddOTLPMuxxer(muxxer)

	// pass everything else through unmolested
	muxxer.PathPrefix("/").HandlerFunc(r.proxy).Name("proxy")

	var listenAddr, grpcAddr string
	if r.routerType.IsIncoming() {
		listenAddr = r.Config.GetListenAddr()
		// GRPC listen addr is optional
		grpcAddr = r.Config.GetGRPCListenAddr()
	} else {
		listenAddr = r.Config.GetPeerListenAddr()
	}

	r.iopLogger.Info().Logf("Listening on %s", listenAddr)
	r.server = &http.Server{
		Addr:        listenAddr,
		Handler:     muxxer,
		IdleTimeout: r.Config.GetHTTPIdleTimeout(),
	}

	r.donech = make(chan struct{})
	if r.Config.GetGRPCEnabled() && len(grpcAddr) > 0 {
		l, err := net.Listen("tcp", grpcAddr)
		if err != nil {
			r.iopLogger.Error().Logf("failed to listen to grpc addr: %s", grpcAddr)
		}

		r.iopLogger.Info().Logf("gRPC listening on %s", grpcAddr)
		grpcConfig := r.Config.GetGRPCConfig()
		serverOpts := []grpc.ServerOption{
			grpc.MaxSendMsgSize(int(grpcConfig.MaxSendMsgSize)),
			grpc.MaxRecvMsgSize(int(grpcConfig.MaxRecvMsgSize)),
			grpc.KeepaliveParams(keepalive.ServerParameters{
				MaxConnectionIdle:     time.Duration(grpcConfig.MaxConnectionIdle),
				MaxConnectionAge:      time.Duration(grpcConfig.MaxConnectionAge),
				MaxConnectionAgeGrace: time.Duration(grpcConfig.MaxConnectionAgeGrace),
				Time:                  time.Duration(grpcConfig.KeepAlive),
				Timeout:               time.Duration(grpcConfig.KeepAliveTimeout),
			}),
			// Add the OpenTelemetry interceptor to the gRPC server to enable tracing
			grpc.StatsHandler(otelgrpc.NewServerHandler()),
		}
		r.grpcServer = grpc.NewServer(serverOpts...)

		traceServer := NewTraceServer(r)
		// Register custom service handler that can access raw bytes for msgpack optimization
		registerCustomTraceService(r.grpcServer, traceServer)

		logsServer := NewLogsServer(r)
		collectorlogs.RegisterLogsServiceServer(r.grpcServer, logsServer)

		// health check -- manufactured by grpc health package
		r.hsrv = healthserver.NewServer()
		grpc_health_v1.RegisterHealthServer(r.grpcServer, r.hsrv)
		r.startGRPCHealthMonitor()

		go r.grpcServer.Serve(l)
	}

	r.doneWG.Add(1)
	go func() {
		defer r.doneWG.Done()

		err = r.server.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			r.iopLogger.Error().Logf("failed to ListenAndServe: %s", err)
		}
	}()
}

func (r *Router) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	err := r.server.Shutdown(ctx)
	if err != nil {
		return err
	}
	if r.grpcServer != nil {
		r.grpcServer.GracefulStop()
	}
	close(r.donech)
	r.doneWG.Wait()
	return nil
}

func (r *Router) alive(w http.ResponseWriter, req *http.Request) {
	r.iopLogger.Debug().Logf("answered /alive check")

	alive := r.Health.IsAlive()
	r.Metrics.Gauge("is_alive", metrics.ConvertBoolToFloat(alive))
	if !alive {
		w.WriteHeader(http.StatusServiceUnavailable)
		r.marshalToFormat(w, map[string]interface{}{"source": "refinery", "alive": "no"}, "json")
		return
	}
	r.marshalToFormat(w, map[string]interface{}{"source": "refinery", "alive": "yes"}, "json")
}

func (r *Router) ready(w http.ResponseWriter, req *http.Request) {
	r.iopLogger.Debug().Logf("answered /ready check")

	ready := r.Health.IsReady()
	r.Metrics.Gauge("is_ready", metrics.ConvertBoolToFloat(ready))
	if !ready {
		w.WriteHeader(http.StatusServiceUnavailable)
		r.marshalToFormat(w, map[string]interface{}{"source": "refinery", "ready": "no"}, "json")
		return
	}
	r.marshalToFormat(w, map[string]interface{}{"source": "refinery", "ready": "yes"}, "json")
}

func (r *Router) panic(w http.ResponseWriter, req *http.Request) {
	panic("panic? never!")
}

func (r *Router) version(w http.ResponseWriter, req *http.Request) {
	w.Write([]byte(fmt.Sprintf(`{"source":"refinery","version":"%s"}`, r.versionStr)))
}

func (r *Router) debugTrace(w http.ResponseWriter, req *http.Request) {
	traceID := mux.Vars(req)["traceID"]
	shard := r.Sharder.WhichShard(traceID)
	w.Write([]byte(fmt.Sprintf(`{"traceID":"%s","node":"%s"}`, html.EscapeString(traceID), shard.GetAddress())))
}

func (r *Router) getSamplerRules(w http.ResponseWriter, req *http.Request) {
	format := strings.ToLower(mux.Vars(req)["format"])
	dataset := mux.Vars(req)["dataset"]
	cfg, name := r.Config.GetSamplerConfigForDestName(dataset)
	r.marshalToFormat(w, map[string]interface{}{name: cfg}, format)
}

func (r *Router) getAllSamplerRules(w http.ResponseWriter, req *http.Request) {
	format := strings.ToLower(mux.Vars(req)["format"])
	cfgs := r.Config.GetAllSamplerRules()
	r.marshalToFormat(w, cfgs, format)
}

func (r *Router) getConfigMetadata(w http.ResponseWriter, req *http.Request) {
	cm := r.Config.GetConfigMetadata()
	r.marshalToFormat(w, cm, "json")
}

func (r *Router) marshalToFormat(w http.ResponseWriter, obj interface{}, format string) {
	var body []byte
	var err error
	switch format {
	case "json":
		body, err = json.Marshal(obj)
		if err != nil {
			w.Write([]byte(fmt.Sprintf("got error %v trying to marshal to json\n", err)))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
	case "toml":
		body, err = toml.Marshal(obj)
		if err != nil {
			w.Write([]byte(fmt.Sprintf("got error %v trying to marshal to toml\n", err)))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
	case "yaml":
		body, err = yaml.Marshal(obj)
		if err != nil {
			w.Write([]byte(fmt.Sprintf("got error %v trying to marshal to toml\n", err)))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
	default:
		w.Write([]byte(fmt.Sprintf("invalid format '%s' when marshaling\n", format)))
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/"+format)
	w.Write(body)
}

// event is handler for /1/event/
func (r *Router) event(w http.ResponseWriter, req *http.Request) {
	r.Metrics.Increment(r.metricsNames.routerEvent)

	ctx := req.Context()
	bodyBuffer, err := r.readAndCloseMaybeCompressedBody(req)
	if err != nil {
		r.handlerReturnWithError(w, ErrPostBody, err)
		return
	}
	defer recycleHTTPBodyBuffer(bodyBuffer)

	ev, err := r.requestToEvent(ctx, req, bodyBuffer.Bytes())
	if err != nil {
		if errors.As(err, new(environmentLookupError)) {
			r.handlerReturnWithError(w, environmentLookupHandlerError(err), err)
			return
		}
		r.handlerReturnWithError(w, ErrReqToEvent, err)
		return
	}
	addIncomingUserAgent(ev, getUserAgentFromRequest(req))

	reqID := ctx.Value(types.RequestIDContextKey{})
	err = r.processEvent(ev, reqID)
	if err != nil {
		r.handlerReturnWithError(w, ErrReqToEvent, err)
		return
	}
}

func (r *Router) requestToEvent(ctx context.Context, req *http.Request, reqBod []byte) (*types.Event, error) {
	// get necessary bits out of the incoming event
	apiKey := req.Header.Get(types.APIKeyHeader)
	if apiKey == "" {
		apiKey = req.Header.Get(types.APIKeyHeaderShort)
	}
	sampleRate, err := strconv.Atoi(req.Header.Get(types.SampleRateHeader))
	if err != nil {
		sampleRate = 1
	}
	eventTime := getEventTime(req.Header.Get(types.TimestampHeader))
	dataset, err := getDatasetFromRequest(req)
	if err != nil {
		return nil, err
	}

	apiHost := r.Config.GetHoneycombAPI()

	// get environment name - will be empty for legacy keys
	environment, err := r.getEnvironmentName(apiKey)
	if err != nil {
		return nil, environmentLookupError{err}
	}

	data := map[string]interface{}{}
	err = unmarshal(req, reqBod, &data)
	if err != nil {
		return nil, err
	}

	if len(data) == 0 {
		return nil, fmt.Errorf("empty event data")
	}

	return &types.Event{
		Context:     ctx,
		APIHost:     apiHost,
		APIKey:      apiKey,
		Dataset:     dataset,
		Environment: environment,
		SampleRate:  uint(sampleRate),
		Timestamp:   eventTime,
		Data:        types.NewPayload(r.Config, data),
	}, nil
}

func (r *Router) batch(w http.ResponseWriter, req *http.Request) {
	r.Metrics.Increment(r.metricsNames.routerBatch)

	ctx := req.Context()
	reqID := ctx.Value(types.RequestIDContextKey{})
	debugLog := r.iopLogger.Debug().WithField("request_id", reqID)

	bodyBuffer, err := r.readAndCloseMaybeCompressedBody(req)
	if err != nil {
		r.handlerReturnWithError(w, ErrPostBody, err)
		return
	}
	defer recycleHTTPBodyBuffer(bodyBuffer)

	dataset, err := getDatasetFromRequest(req)
	if err != nil {
		r.handlerReturnWithError(w, ErrReqToEvent, err)
		return
	}

	apiKey := req.Header.Get(types.APIKeyHeader)
	if apiKey == "" {
		apiKey = req.Header.Get(types.APIKeyHeaderShort)
	}

	// get environment name - will be empty for legacy keys
	environment, err := r.getEnvironmentName(apiKey)
	if err != nil {
		r.handlerReturnWithError(w, environmentLookupHandlerError(err), err)
		return
	}

	batchedEvents := newBatchedEvents(
		types.CoreFieldsUnmarshalerOptions{
			Config:  r.Config,
			APIKey:  apiKey,
			Env:     environment,
			Dataset: dataset,
		})
	err = unmarshal(req, bodyBuffer.Bytes(), batchedEvents)
	if err != nil {
		debugLog.WithField("error", err.Error()).WithField("request.url", req.URL).WithField("body", string(bodyBuffer.Bytes())).Logf("error parsing json")
		r.handlerReturnWithError(w, ErrBatchToEvent, err)
		return
	}
	r.Metrics.Count(r.metricsNames.routerBatchEvents, int64(len(batchedEvents.events)))

	apiHost := r.Config.GetHoneycombAPI()
	userAgent := getUserAgentFromRequest(req)
	batchedResponses := make([]*BatchResponse, 0, len(batchedEvents.events))
	em := eventMetricsPool.Get().(*eventMetrics)
	defer r.flushEventMetrics(em)
	for _, bev := range batchedEvents.events {
		if !bev.Data.IsEmpty() {
			ev := &types.Event{
				Context:     ctx,
				APIHost:     apiHost,
				APIKey:      apiKey,
				Dataset:     dataset,
				Environment: environment,
				SampleRate:  bev.getSampleRate(),
				Timestamp:   bev.getEventTime(),
				Data:        bev.Data,
			}

			addIncomingUserAgent(ev, userAgent)
			err = r.processEventInto(ev, reqID, em)
		} else {
			err = fmt.Errorf("empty event data")
		}

		var resp BatchResponse
		switch {
		case errors.Is(err, collect.ErrWouldBlock):
			resp.Status = http.StatusTooManyRequests
			resp.Error = err.Error()
		case err != nil:
			resp.Status = http.StatusBadRequest
			resp.Error = err.Error()
		default:
			resp.Status = http.StatusAccepted
		}
		batchedResponses = append(batchedResponses, &resp)
	}
	response, err := json.Marshal(batchedResponses)
	if err != nil {
		r.handlerReturnWithError(w, ErrJSONBuildFailed, err)
		return
	}
	w.Write(response)
}

// processOTLPRequest processes OTLP requests with Batch (map[string]interface{}) events
func (router *Router) processOTLPRequest(
	ctx context.Context,
	batches []huskyotlp.Batch,
	apiKey string,
	incomingUserAgent string,
) error {
	var requestID types.RequestIDContextKey
	apiHost := router.Config.GetHoneycombAPI()

	// get environment name - will be empty for legacy keys
	environment, err := router.getEnvironmentName(apiKey)
	if err != nil {
		// setOTLPEnvironmentName has already logged the cause. Failing the
		// request lets the sender see that it was not accepted.
		return environmentLookupFailure(err)
	}
	totalEvents := 0
	em := eventMetricsPool.Get().(*eventMetrics)
	defer router.flushEventMetrics(em)
	for _, batch := range batches {
		totalEvents += len(batch.Events)
		for _, ev := range batch.Events {
			event := &types.Event{
				Context:     ctx,
				APIHost:     apiHost,
				APIKey:      apiKey,
				Dataset:     batch.Dataset,
				Environment: environment,
				SampleRate:  uint(ev.SampleRate),
				Timestamp:   ev.Timestamp,
				Data:        types.NewPayload(router.Config, ev.Attributes),
			}
			addIncomingUserAgent(event, incomingUserAgent)
			if err := router.processEventInto(event, requestID, em); err != nil {
				router.Logger.Error().Logf("Error processing event: %s", err.Error())
			}
		}
	}

	router.Metrics.Count(router.metricsNames.routerOtlpEvents, int64(totalEvents))
	return nil
}

// processOTLPRequestBatchMsgp processes OTLP requests with BatchMsgp ([]byte) events
func (router *Router) processOTLPRequestBatchMsgp(
	ctx context.Context,
	batches []huskyotlp.BatchMsgp,
	apiKey string,
	incomingUserAgent string,
) error {
	var requestID types.RequestIDContextKey
	apiHost := router.Config.GetHoneycombAPI()

	// get environment name - will be empty for legacy keys
	environment, err := router.getEnvironmentName(apiKey)
	if err != nil {
		// setOTLPEnvironmentName has already logged the cause. Failing the
		// request lets the sender see that it was not accepted.
		return environmentLookupFailure(err)
	}
	totalEvents := 0
	em := eventMetricsPool.Get().(*eventMetrics)
	defer router.flushEventMetrics(em)
	for _, batch := range batches {
		coreFieldsUnmarshaler := types.NewCoreFieldsUnmarshaler(types.CoreFieldsUnmarshalerOptions{
			Config:  router.Config,
			APIKey:  apiKey,
			Env:     environment,
			Dataset: batch.Dataset,
		})
		totalEvents += len(batch.Events)
		for _, ev := range batch.Events {
			payload := types.NewPayload(router.Config, nil)
			// In large Refinery deployments, most incoming spans are forwarded to peers for sampling,
			// so the ingesting node doesn't need to extract or memoize sampling key fields. Skipping
			// this work reduces allocations and improves memory efficiency.
			//
			// This optimization currently applies only to OTLP data because OTLP is accepted only from
			// external sources, not from peers.
			//
			// TODO: Apply this optimization to all incoming data instead of relying on OTLP-specific behavior.
			err := coreFieldsUnmarshaler.UnmarshalMsgpEventMetadataOnly(ev.Attributes, &payload)
			if err != nil {
				router.Logger.Error().Logf("Error unmarshaling payload: %s", err.Error())
				continue
			}

			event := &types.Event{
				Context:     ctx,
				APIHost:     apiHost,
				APIKey:      apiKey,
				Dataset:     batch.Dataset,
				Environment: environment,
				SampleRate:  uint(ev.SampleRate),
				Timestamp:   ev.Timestamp,
				Data:        payload,
			}
			addIncomingUserAgent(event, incomingUserAgent)
			if err := router.processEventInto(event, requestID, em); err != nil {
				router.Logger.Error().Logf("Error processing event: %s", err.Error())
			}
		}
	}
	router.Metrics.Count(router.metricsNames.routerOtlpEvents, int64(totalEvents))
	return nil
}

// eventMetrics accumulates the per-event metrics of one request so they are
// recorded once per request instead of once per event.
type eventMetrics struct {
	eventBytes                      []float64
	spans, nonspans, peers, dropped int64
	logBytes, traceBytes            int64
}

const maxPooledEventBytes = 4096

var eventMetricsPool = sync.Pool{
	New: func() any { return new(eventMetrics) },
}

func (r *Router) flushEventMetrics(em *eventMetrics) {
	if len(em.eventBytes) > 0 {
		r.Metrics.HistogramBatch(r.metricsNames.routerEventBytes, em.eventBytes)
	}
	for _, c := range []struct {
		name string
		n    int64
	}{
		{r.metricsNames.routerSpan, em.spans},
		{r.metricsNames.routerNonspan, em.nonspans},
		{r.metricsNames.routerPeer, em.peers},
		{r.metricsNames.routerDropped, em.dropped},
		{"bytes_received_logs", em.logBytes},
		{"bytes_received_traces", em.traceBytes},
	} {
		if c.n != 0 {
			r.Metrics.Count(c.name, c.n)
		}
	}

	eventBytes := em.eventBytes[:0]
	if cap(eventBytes) > maxPooledEventBytes {
		eventBytes = nil
	}
	*em = eventMetrics{eventBytes: eventBytes}
	eventMetricsPool.Put(em)
}

// processEvent handles a single event and records its metrics immediately.
func (r *Router) processEvent(ev *types.Event, reqID interface{}) error {
	em := eventMetricsPool.Get().(*eventMetrics)
	defer r.flushEventMetrics(em)
	return r.processEventInto(ev, reqID, em)
}

// processEventInto handles an event and adds its metrics to em, which the
// caller flushes with flushEventMetrics once its request is done.
func (r *Router) processEventInto(ev *types.Event, reqID interface{}, em *eventMetrics) error {
	debugLog := r.iopLogger.Debug().
		WithField("request_id", reqID).
		WithString("api_host", ev.APIHost).
		WithString("dataset", ev.Dataset).
		WithString("environment", ev.Environment)

	// record the event bytes size
	// we do this early so can include all event types (span, event, log, etc)
	em.eventBytes = append(em.eventBytes, float64(ev.GetDataSize()))

	// An error here is effectively a parsing error, so return it up the stack.
	if err := ev.Data.ExtractMetadata(); err != nil {
		return err
	}
	// check if this is a probe from another refinery; if so, we should drop it
	if ev.Data.MetaRefineryProbe.HasValue && ev.Data.MetaRefineryProbe.Value {
		debugLog.Logf("dropping probe")
		return nil
	}

	if ev.Data.MetaTraceID == "" {
		// not part of a trace. send along upstream
		em.nonspans++
		debugLog.WithString("api_host", ev.APIHost).
			WithString("dataset", ev.Dataset).
			Logf("sending non-trace event from batch")
		r.UpstreamTransmission.EnqueueEvent(ev)
		return nil
	}

	debugLog = debugLog.WithString("trace_id", ev.Data.MetaTraceID)

	span := &types.Span{
		Event:   ev,
		TraceID: ev.Data.MetaTraceID,
		IsRoot:  ev.Data.MetaRefineryRoot.Value,
	}

	// only record bytes received for incoming traffic when opamp is enabled and record usage is set to true
	if r.routerType.IsIncoming() && r.Config.GetOpAMPConfig().Enabled && r.Config.GetOpAMPConfig().RecordUsage.Get() {
		if span.Data.MetaSignalType == "log" {
			em.logBytes += int64(span.GetDataSize())
		} else {
			em.traceBytes += int64(span.GetDataSize())
		}
	}

	em.spans++

	// we know we're a span, but we need to check if we're in Stress Relief mode;
	// if we are, then we want to make an immediate, deterministic trace decision
	// and either drop or send the trace without even trying to cache or forward it.
	isProbe := false
	if r.Collector.Stressed() {
		// only process spans that are not decision spans through stress relief
		processed, kept := r.Collector.ProcessSpanImmediately(span)

		if processed {
			if !kept {
				return nil

			}

			// If the span was kept, it has already been queued for upstream. We
			// want to generate a probe that we'll forward to a peer IF this
			// span would have been forwarded.
			isProbe = true
		}
	}

	// Figure out if we should handle this span locally or pass on to a peer
	targetShard := r.Sharder.WhichShard(ev.Data.MetaTraceID)
	if !targetShard.Equals(r.Sharder.MyShard()) {
		em.peers++
		debugLog.
			WithString("peer", targetShard.GetAddress()).
			WithField("isprobe", isProbe).
			Logf("Sending span from batch to peer")

		if isProbe {
			// ev is already queued for upstream, so mark and address a copy
			// instead of ev itself. The copy shares the payload's underlying
			// data, which nothing modifies from here on.
			probe := *ev
			probe.Data.MetaRefineryProbe.Set(true)
			ev = &probe
		}
		ev.APIHost = targetShard.GetAddress()

		// Unfortunately this doesn't tell us if the event was actually
		// enqueued; we need to watch the response channel to find out, at
		// which point it's too late to tell the client.
		r.PeerTransmission.EnqueueEvent(ev)
		return nil
	}

	if isProbe {
		// If we got here it's because the span we were using for a probe was
		// intended for us, so just skip it.
		return nil
	}

	var err error
	// we're supposed to handle it normally
	if r.routerType.IsIncoming() {
		err = r.Collector.AddSpan(span)
	} else {
		err = r.Collector.AddSpanFromPeer(span)
	}
	if err != nil {
		em.dropped++
		debugLog.Logf("Dropping span from batch, channel full")
		return err
	}

	debugLog.WithField("source", r.routerType.String()).Logf("Accepting span from batch for collection into a trace")
	return nil
}

// A pool of buffers for HTTP bodies; there's no sorting by size here, since
// the assumption is that over time these will converge on the largest typical
// body size used in this environment.
var httpBodyBufferPool = sync.Pool{
	New: func() any {
		return new(bytes.Buffer)
	},
}

func recycleHTTPBodyBuffer(b *bytes.Buffer) {
	if b != nil {
		b.Reset()
		httpBodyBufferPool.Put(b)
	}
}

// When finished with the returned buffer, callers should return it to the pool
// by calling recycleHTTPBodyBuffer.
// Reads the body and immediately closes it, releasing resources as soon as possible.
func (r *Router) readAndCloseMaybeCompressedBody(req *http.Request) (*bytes.Buffer, error) {
	defer req.Body.Close()

	switch req.Header.Get("Content-Encoding") {
	case "gzip":
		return r.readGzipBody(req.Body)
	case "zstd":
		return r.readZstdBody(req.Body)
	default:
		return r.readUncompressedBody(req.Body)
	}
}

func (r *Router) readGzipBody(body io.Reader) (*bytes.Buffer, error) {
	gzipReader, err := gzip.NewReader(body)
	if err != nil {
		return nil, err
	}
	defer gzipReader.Close()

	return r.readBodyToBuffer(gzipReader)
}

func (r *Router) readZstdBody(body io.Reader) (*bytes.Buffer, error) {
	// First read the compressed data into a buffer
	compressedBuf, err := r.readBodyToBuffer(body)
	if err != nil {
		return nil, err
	}
	defer recycleHTTPBodyBuffer(compressedBuf)

	// Decompress the data
	decompressedBuf := httpBodyBufferPool.Get().(*bytes.Buffer)
	decompressed, err := r.zstdDecoder.DecodeAll(compressedBuf.Bytes(), decompressedBuf.Bytes())
	if err != nil {
		recycleHTTPBodyBuffer(decompressedBuf)
		return nil, err
	}

	decompressedBuf.Write(decompressed)
	return decompressedBuf, nil
}

func (r *Router) readUncompressedBody(body io.Reader) (*bytes.Buffer, error) {
	return r.readBodyToBuffer(body)
}

func (r *Router) readBodyToBuffer(reader io.Reader) (*bytes.Buffer, error) {
	buffer := httpBodyBufferPool.Get().(*bytes.Buffer)

	_, err := io.Copy(buffer, io.LimitReader(reader, HTTPMessageSizeMax))
	if err != nil {
		recycleHTTPBodyBuffer(buffer)
		return nil, err
	}

	return buffer, nil
}

// getEventTime tries to guess the time format in our time header!
// Allowable options are
// * RFC3339Nano
// * RFC3339
// * Unix Epoch time (integer seconds since 1970, eg 1535589382)
// * High resolution unix epoch time (eg 'unixmillis' 1535589382641)
// * High resolution unix epoch time as a float (eg 1535589382.641)
func getEventTime(etHeader string) time.Time {
	var eventTime time.Time
	if etHeader != "" {
		// Great, they sent us a time header. let's try and parse it.
		// RFC3339Nano is the default that we send from all our SDKs
		eventTime, _ = time.Parse(time.RFC3339Nano, etHeader)
		if eventTime.IsZero() {
			// the default didn't catch it, let's try a few other things
			// is it all numeric? then try unix epoch times
			epochInt, err := strconv.ParseInt(etHeader, 0, 64)
			if err == nil {
				// it might be seconds or it might be milliseconds! Who can know!
				// 10-digit numbers are seconds, 13-digit milliseconds, 16 microseconds
				if len(etHeader) == 10 {
					eventTime = time.Unix(epochInt, 0)
				} else if len(etHeader) > 10 {
					// turn it into seconds and fractional seconds
					fractionalTime := etHeader[:10] + "." + etHeader[10:]
					// then chop it into the int part and the fractional part
					if epochFloat, err := strconv.ParseFloat(fractionalTime, 64); err == nil {
						sec, dec := math.Modf(epochFloat)
						eventTime = time.Unix(int64(sec), int64(dec*(1e9)))
					}

				}
			} else {
				epochFloat, err := strconv.ParseFloat(etHeader, 64)
				if err == nil {
					sec, dec := math.Modf(epochFloat)
					eventTime = time.Unix(int64(sec), int64(dec*(1e9)))
				}
			}
		}
	}
	return eventTime.UTC()
}

func makeDecoders(concurrency int) (*zstd.Decoder, error) {
	d, err := zstd.NewReader(
		nil,
		// When a value of 0 is provided GOMAXPROCS will be used.
		// By default this will be set to 4 or GOMAXPROCS, whatever is lower.
		zstd.WithDecoderConcurrency(concurrency),
		zstd.WithDecoderLowmem(true),
		// This bounds both the window and the output of DecodeAll. The gzip and
		// uncompressed body readers already stop at HTTPMessageSizeMax, so
		// anything larger than this could not be decoded by those paths either.
		zstd.WithDecoderMaxMemory(8*1024*1024),
	)
	if err != nil {
		return nil, err
	}
	return d, nil
}

func unmarshal(r *http.Request, data []byte, v interface{}) error {
	switch r.Header.Get("Content-Type") {
	case "application/x-msgpack", "application/msgpack":
		// The batch decoder bounds its own event count, and nothing below it
		// sizes from a header, so it needs no pass over the body.
		if unmarshaler, ok := v.(msgp.Unmarshaler); ok {
			_, err := unmarshaler.UnmarshalMsg(data)
			return err
		}
		// The msgpack decoder has no such bound, so check the body first.
		if err := checkMsgpackDeclaredLengths(data); err != nil {
			return err
		}
		decoder := msgpack.NewDecoder(bytes.NewReader(data))
		decoder.UseLooseInterfaceDecoding(true)
		return decoder.Decode(v)
	default:
		// If UnmarshalJSON is available, call it directly, which is surprisingly
		// much more efficient than allowing it to be called from the library.
		if unmarshaler, ok := v.(json.Unmarshaler); ok {
			err := unmarshaler.UnmarshalJSON(data)
			return err
		}
		return jsoniter.Unmarshal(data, v)
	}
}

func getAPIKeyAndDatasetFromMetadata(md metadata.MD) (apiKey string, dataset string) {
	apiKey = getFirstValueFromMetadata(types.APIKeyHeader, md)
	if apiKey == "" {
		apiKey = getFirstValueFromMetadata(types.APIKeyHeaderShort, md)
	}
	dataset = getFirstValueFromMetadata(types.DatasetHeader, md)

	return apiKey, dataset
}

// getFirstValueFromMetadata returns the first value of a metadata entry using a
// case-insensitive key
func getFirstValueFromMetadata(key string, md metadata.MD) string {
	if values := md.Get(key); len(values) > 0 {
		return values[0]
	}
	return ""
}

// authData holds the information retrieved from the Honeycomb /1/auth endpoint
// and stored in the environment cache.
type authData struct {
	environment string
	keyID       string
}

// maxConcurrentLookups caps how many /1/auth calls run at once, so a burst of
// unknown keys cannot turn into an unbounded number of upstream requests.
const maxConcurrentLookups = 10

// maxStaleAge is how long past its expiry an entry may still be served while a
// lookup renews it. An entry nobody asked for in longer than that waits for a
// fresh lookup instead.
const maxStaleAge = time.Minute

// maxStaleOnError is how long past its expiry an entry may still be served when
// the lookup that would renew it fails in a way that may pass, such as a 429 or
// a 5xx. It is the longest a key that /1/auth would now reject stays usable
// because /1/auth is unavailable.
const maxStaleOnError = 10 * time.Minute

// environmentCache remembers what /1/auth says about each API key. It never
// holds its lock during a lookup: concurrent callers for one key share a single
// lookup, and an expired entry is served while a background lookup replaces it.
type environmentCache struct {
	mutex sync.RWMutex
	items map[string]*cacheItem
	// failures remembers the keys /1/auth rate limited, until they may retry.
	failures map[string]rateLimitedFailure
	// ttl is read when an entry is stored, so a reloaded TTL applies to every
	// entry stored after the reload.
	ttl     func() time.Duration
	getFn   func(string) (authData, error)
	lookups singleflight.Group
	slots   chan struct{}
}

// SetEnvironmentCache replaces the environment cache with a new one using the
// provided TTL and lookup function. The lookup function returns only the
// environment name, and the key ID will be empty in the cached authData.
// This method exists for backward compatibility with tests.
func (r *Router) SetEnvironmentCache(ttl time.Duration, getFn func(string) (string, error)) {
	r.environmentCache = newEnvironmentCache(fixedTTL(ttl), func(key string) (authData, error) {
		env, err := getFn(key)
		return authData{environment: env}, err
	})
}

func fixedTTL(ttl time.Duration) func() time.Duration {
	return func() time.Duration { return ttl }
}

func newEnvironmentCache(ttl func() time.Duration, getFn func(string) (authData, error)) *environmentCache {
	return &environmentCache{
		items:    make(map[string]*cacheItem),
		failures: make(map[string]rateLimitedFailure),
		ttl:      ttl,
		getFn:    getFn,
		slots:    make(chan struct{}, maxConcurrentLookups),
	}
}

// cacheItem is never modified after it is stored, so a reader may keep using
// one after releasing the cache lock.
type cacheItem struct {
	expiresAt  time.Time
	staleUntil time.Time
	// retryAt is when a failed renewal may be tried again.
	retryAt time.Time
	value   authData
}

// get returns the cached value for key. A miss waits for a lookup. An entry that
// expired less than maxStaleAge ago is returned right away while a background
// lookup replaces it, so a busy key never waits on the /1/auth call that renews
// it. If that lookup fails in a way that may pass, the entry keeps being
// served, for up to maxStaleOnError past its expiry.
func (c *environmentCache) get(key string) (authData, error) {
	c.mutex.RLock()
	item, ok := c.items[key]
	c.mutex.RUnlock()

	if now := time.Now(); ok && now.Before(item.staleUntil) {
		if !now.Before(item.expiresAt) && !now.Before(item.retryAt) {
			// Only the first caller starts the lookup; the rest join it and
			// discard the result.
			c.lookups.DoChan(key, func() (any, error) { return c.lookup(key) })
		}
		return item.value, nil
	}

	val, err, _ := c.lookups.Do(key, func() (any, error) { return c.lookup(key) })
	if err != nil {
		// The lookup keeps an entry it may still serve when it fails.
		c.mutex.RLock()
		item, ok = c.items[key]
		c.mutex.RUnlock()
		if ok && time.Now().Before(item.staleUntil) {
			return item.value, nil
		}
		return authData{}, err
	}
	return val.(authData), nil
}

// lookup asks getFn about key and stores the answer. A key that /1/auth rate
// limited is not asked about again until its Retry-After has passed. A failure
// that may pass keeps the entry, if it expired less than maxStaleOnError ago,
// and delays the next try. Any other failure removes the entry, so a key that
// /1/auth no longer accepts is not served from the cache. It runs inside the
// singleflight group, one call per key at a time.
func (c *environmentCache) lookup(key string) (any, error) {
	// A lookup that finished after the caller missed has already stored its
	// answer.
	c.mutex.RLock()
	item, ok := c.items[key]
	failure, limited := c.failures[key]
	c.mutex.RUnlock()
	if ok && time.Now().Before(item.expiresAt) {
		return item.value, nil
	}
	if limited && time.Now().Before(failure.until) {
		return authData{}, failure.errorNow()
	}

	c.slots <- struct{}{}
	val, err := c.getFn(key)
	<-c.slots

	c.mutex.Lock()
	defer c.mutex.Unlock()
	if err != nil {
		c.rememberRateLimit(key, err)
		var retryable retryableLookupError
		if now := time.Now(); ok && errors.As(err, &retryable) && now.Before(item.expiresAt.Add(maxStaleOnError)) {
			c.items[key] = &cacheItem{
				expiresAt:  item.expiresAt,
				staleUntil: item.expiresAt.Add(maxStaleOnError),
				retryAt:    now.Add(retryDelay(err)),
				value:      item.value,
			}
		} else {
			delete(c.items, key)
		}
		return authData{}, err
	}
	delete(c.failures, key)
	c.addItem(key, val, jitterTTL(c.ttl()))
	return val, nil
}

const (
	// defaultRetryAfter is how long to leave a rate limited key alone when
	// /1/auth does not say.
	defaultRetryAfter = 5 * time.Second
	// maxRetryAfter limits how long a key is left alone, whatever /1/auth says.
	maxRetryAfter = time.Minute
	// maxRememberedFailures and maxFailureKeyLength keep unique or oversized
	// keys from growing the failure map without bound.
	maxRememberedFailures = 10_000
	maxFailureKeyLength   = 128
)

// rateLimitedError is a lookup failure that /1/auth gave with a 429.
type rateLimitedError struct {
	error
	// retryAfter is how long /1/auth asked senders to wait, or zero if it did
	// not say.
	retryAfter time.Duration
}

func (e rateLimitedError) Unwrap() error { return e.error }

type rateLimitedFailure struct {
	err   retryableLookupError
	until time.Time
}

// errorNow returns the remembered error with the time left until the key may be
// asked about again.
func (f rateLimitedFailure) errorNow() error {
	var rl rateLimitedError
	errors.As(f.err, &rl)
	rl.retryAfter = max(time.Until(f.until), 0)
	return retryableLookupError{rl}
}

// rememberRateLimit records when key may be looked up again if err is a 429.
// The caller must hold the write lock.
func (c *environmentCache) rememberRateLimit(key string, err error) {
	var retryable retryableLookupError
	var limited rateLimitedError
	if !errors.As(err, &retryable) || !errors.As(err, &limited) || len(key) > maxFailureKeyLength {
		return
	}
	if len(c.failures) >= maxRememberedFailures {
		now := time.Now()
		for k, f := range c.failures {
			if !now.Before(f.until) {
				delete(c.failures, k)
			}
		}
		if len(c.failures) >= maxRememberedFailures {
			return
		}
	}
	c.failures[key] = rateLimitedFailure{err: retryable, until: time.Now().Add(retryDelay(err))}
}

// retryDelay is how long to leave a key alone after a lookup failed with err:
// what /1/auth asked for if it asked, otherwise defaultRetryAfter.
func retryDelay(err error) time.Duration {
	var limited rateLimitedError
	if errors.As(err, &limited) && limited.retryAfter > 0 {
		return min(limited.retryAfter, maxRetryAfter)
	}
	return defaultRetryAfter
}

// ttlJitter is the fraction by which the lifetime of each entry varies, so
// entries stored together do not all expire, and get looked up again, together.
const ttlJitter = 0.1

func jitterTTL(ttl time.Duration) time.Duration {
	return ttl + time.Duration((rand.Float64()*2-1)*ttlJitter*float64(ttl))
}

// addItem create a new cache entry in the environment cache.
// The caller must hold the write lock, or be a test with no other users.
func (c *environmentCache) addItem(key string, value authData, ttl time.Duration) {
	expiresAt := time.Now().Add(ttl)
	c.items[key] = &cacheItem{
		expiresAt:  expiresAt,
		staleUntil: expiresAt.Add(maxStaleAge),
		value:      value,
	}
}

type TeamInfo struct {
	Slug string `json:"slug"`
}

type EnvironmentInfo struct {
	Slug string `json:"slug"`
	Name string `json:"name"`
}

type AuthInfo struct {
	APIKeyAccess map[string]bool `json:"api_key_access"`
	Team         TeamInfo        `json:"team"`
	Environment  EnvironmentInfo `json:"environment"`
	ID           string          `json:"id"`
}

// ErrEnvironmentLookup is returned for an OTLP request whose API key's
// environment could not be looked up, for example because the key was
// rejected. Its events cannot be addressed, so the request is rejected instead
// of being dropped after a success response. Retrying would not help.
var ErrEnvironmentLookup = errors.New("failed to look up environment for API key")

// ErrEnvironmentUnavailable is the retryable form of ErrEnvironmentLookup, for
// when the lookup failed to get an answer at all and may succeed later.
var ErrEnvironmentUnavailable = huskyotlp.OTLPError{
	Message:        "failed to look up environment for API key, try again later",
	HTTPStatusCode: http.StatusServiceUnavailable,
	GRPCStatusCode: codes.Unavailable,
}

// retryableLookupError marks a lookupEnvironment failure that may succeed if
// tried again: no response, a 429, or a 5xx.
type retryableLookupError struct{ error }

func (e retryableLookupError) Unwrap() error { return e.error }

// environmentLookupError marks an error from requestToEvent that came from the
// environment lookup rather than from the event itself.
type environmentLookupError struct{ error }

func (e environmentLookupError) Unwrap() error { return e.error }

// environmentLookupFailure picks the error to return to the sender of a request
// whose environment lookup failed with err.
func environmentLookupFailure(err error) error {
	var retryable retryableLookupError
	if errors.As(err, &retryable) {
		return ErrEnvironmentUnavailable
	}
	return ErrEnvironmentLookup
}

// environmentLookupHandlerError is environmentLookupFailure for the event and
// batch endpoints.
func environmentLookupHandlerError(err error) handlerError {
	var retryable retryableLookupError
	if errors.As(err, &retryable) {
		return ErrEnvironmentLookupUnavailable
	}
	return ErrEnvironmentLookupFailed
}

func (r *Router) getEnvironmentName(apiKey string) (string, error) {
	if apiKey == "" {
		return "", nil
	}
	if config.IsLegacyAPIKey(apiKey) && !r.Config.GetEnableMigratedClassicAsEnvironment() {
		return "", nil
	}

	data, err := r.environmentCache.get(apiKey)
	if err != nil {
		return "", err
	}
	return data.environment, nil
}

// otlpSignal names the OTLP signal an ingest handler serves.
type otlpSignal string

const (
	otlpSignalTrace otlpSignal = "trace"
	otlpSignalLog   otlpSignal = "log"
)

// setOTLPEnvironmentName looks up the environment name associated with an
// apiKey and records it on a RequestInfo instance. EnvironmentName is left
// blank if the lookup fails. A trace request destined for an environment with a
// non-blank name ("E&Sish": E&S or a migrated Classic) has its dataset header
// value removed, so that its destination dataset comes from service.name
// instead.
func (r *Router) setOTLPEnvironmentName(
	ri *huskyotlp.RequestInfo,
	apiKey string,
	signal otlpSignal,
) {
	envName, err := r.getEnvironmentName(apiKey)
	if err != nil {
		r.Logger.Error().WithString("cause", err.Error()).WithField("signal", string(signal)).Logf("failed to look up environment name for OTLP request")
	}
	ri.EnvironmentName = envName

	// ignore dataset header for traces destined for an E&Sish environment
	if signal == otlpSignalTrace && ri.EnvironmentName != "" {
		ri.Dataset = ""
	}
}

// getKeyID returns the Honeycomb ingest key ID associated with the given API
// key. It uses the environment cache, so no additional API call is made if the
// key has already been looked up. Returns an empty string for legacy keys,
// blank keys, or if the lookup fails.
func (r *Router) getKeyID(apiKey string) string {
	if apiKey == "" || config.IsLegacyAPIKey(apiKey) {
		return ""
	}
	data, _ := r.environmentCache.get(apiKey)
	return data.keyID
}

const (
	environmentLookupDuration    = "environment_lookup_duration_ms"
	environmentLookupOK          = "environment_lookup_ok"
	environmentLookupRejected    = "environment_lookup_rejected"
	environmentLookupUnavailable = "environment_lookup_unavailable"

	// slowEnvironmentLookup is how long a lookup takes before it is logged.
	slowEnvironmentLookup = time.Second
)

var environmentLookupMetrics = []metrics.Metadata{
	{Name: environmentLookupDuration, Type: metrics.Histogram, Unit: metrics.Milliseconds, Description: "the time taken by each /1/auth lookup of an API key"},
	{Name: environmentLookupOK, Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of /1/auth lookups that identified the API key"},
	{Name: environmentLookupRejected, Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of /1/auth lookups that failed in a way retrying will not fix, such as a 401 for the API key"},
	{Name: environmentLookupUnavailable, Type: metrics.Counter, Unit: metrics.Dimensionless, Description: "the number of /1/auth lookups that got no answer, a 429 or a 5xx, and may succeed if tried again"},
}

// timedLookupEnvironment is lookupEnvironment with its duration and outcome
// recorded, and a log entry when it is slow.
func (r *Router) timedLookupEnvironment(apiKey string) (authData, error) {
	start := time.Now()
	data, err := r.lookupEnvironment(apiKey)
	elapsed := time.Since(start)

	r.Metrics.Histogram(environmentLookupDuration, float64(elapsed)/float64(time.Millisecond))
	outcome := "ok"
	var retryable retryableLookupError
	switch {
	case err == nil:
		r.Metrics.Increment(environmentLookupOK)
	case errors.As(err, &retryable):
		outcome = "unavailable"
		r.Metrics.Increment(environmentLookupUnavailable)
	default:
		outcome = "rejected"
		r.Metrics.Increment(environmentLookupRejected)
	}
	if elapsed >= slowEnvironmentLookup {
		r.Logger.Warn().
			WithField("duration_ms", elapsed.Milliseconds()).
			WithString("outcome", outcome).
			Logf("slow environment lookup")
	}
	return data, err
}

// parseRetryAfter reads a Retry-After header, which is a number of seconds or an
// HTTP date. It returns zero when the header is missing, malformed, or in the
// past.
func parseRetryAfter(header string, now time.Time) time.Duration {
	if secs, err := strconv.Atoi(strings.TrimSpace(header)); err == nil {
		return time.Duration(max(secs, 0)) * time.Second
	}
	if at, err := http.ParseTime(header); err == nil {
		return max(at.Sub(now), 0)
	}
	return 0
}

func (r *Router) lookupEnvironment(apiKey string) (authData, error) {
	apiEndpoint := r.Config.GetHoneycombAPI()
	authURL, err := url.Parse(apiEndpoint)
	if err != nil {
		return authData{}, fmt.Errorf("failed to parse Honeycomb API URL config value. %w", err)
	}

	authURL.Path = "/1/auth"
	req, err := http.NewRequest("GET", authURL.String(), nil)
	if err != nil {
		return authData{}, fmt.Errorf("failed to create AuthInfo request. %w", err)
	}

	req.Header.Set("x-Honeycomb-team", apiKey)

	r.Logger.Debug().WithString("endpoint", authURL.String()).Logf("Attempting to get environment name using API key")
	resp, err := r.proxyClient.Do(req)
	if err != nil {
		return authData{}, retryableLookupError{fmt.Errorf("failed sending AuthInfo request to Honeycomb API. %w", err)}
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode == http.StatusUnauthorized:
		return authData{}, fmt.Errorf("received 401 response for AuthInfo request from Honeycomb API - check your API key")
	case resp.StatusCode == http.StatusTooManyRequests:
		err := rateLimitedError{
			error:      fmt.Errorf("received %d response for AuthInfo request from Honeycomb API", resp.StatusCode),
			retryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
		}
		return authData{}, retryableLookupError{err}
	case resp.StatusCode >= 500:
		return authData{}, retryableLookupError{fmt.Errorf("received %d response for AuthInfo request from Honeycomb API", resp.StatusCode)}
	case resp.StatusCode > 299:
		return authData{}, fmt.Errorf("received %d response for AuthInfo request from Honeycomb API", resp.StatusCode)
	}

	authinfo := AuthInfo{}
	if err := json.NewDecoder(resp.Body).Decode(&authinfo); err != nil {
		return authData{}, fmt.Errorf("failed to JSON decode of AuthInfo response from Honeycomb API")
	}
	r.Logger.Debug().WithString("environment", authinfo.Environment.Name).Logf("Got environment")
	return authData{
		environment: authinfo.Environment.Name,
		keyID:       authinfo.ID,
	}, nil
}

func (r *Router) Check(ctx context.Context, req *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	r.iopLogger.Debug().Logf("answered grpc_health_v1 check")
	return &grpc_health_v1.HealthCheckResponse{
		Status: grpc_health_v1.HealthCheckResponse_SERVING,
	}, nil
}

func (r *Router) Watch(req *grpc_health_v1.HealthCheckRequest, server grpc_health_v1.Health_WatchServer) error {
	r.iopLogger.Debug().Logf("serving grpc_health_v1 watch")
	return server.Send(&grpc_health_v1.HealthCheckResponse{
		Status: grpc_health_v1.HealthCheckResponse_SERVING,
	})
}

// startGRPCHealthMonitor starts a goroutine that periodically checks the health of the system and updates the grpc health server
func (r *Router) startGRPCHealthMonitor() {
	const (
		system      = "" // empty string represents the generic health of the whole system (corresponds to "ready")
		systemReady = "ready"
		systemAlive = "alive"
	)
	r.iopLogger.Debug().Logf("running grpc health monitor")

	setStatus := func(svc string, stat bool) {
		if stat {
			r.hsrv.SetServingStatus(svc, grpc_health_v1.HealthCheckResponse_SERVING)
		} else {
			r.hsrv.SetServingStatus(svc, grpc_health_v1.HealthCheckResponse_NOT_SERVING)
		}
	}

	r.doneWG.Add(1)
	go func() {
		defer r.doneWG.Done()
		// TODO: Does this time need to be configurable?
		watchticker := time.NewTicker(3 * time.Second)
		defer watchticker.Stop()
		for {
			select {
			case <-watchticker.C:
				alive := r.Health.IsAlive()
				ready := r.Health.IsReady()

				// we can just update everything because the grpc health server will only send updates if the status changes
				setStatus(systemReady, ready)
				setStatus(systemAlive, alive)
				setStatus(system, ready && alive)
			case <-r.donech:
				return
			}
		}
	}()
}

// AddOTLPMuxxer adds muxxer for OTLP requests
func (r *Router) AddOTLPMuxxer(muxxer *mux.Router) {
	// auth header is handled inside the postOTLPTrace and postOTLPLogs to prioritize content-type error handling
	otlpMuxxer := muxxer.PathPrefix("/v1/").Methods("POST").Subrouter()

	// handle OTLP trace requests
	otlpMuxxer.HandleFunc("/traces", r.postOTLPTrace).Name("otlp_traces")
	otlpMuxxer.HandleFunc("/traces/", r.postOTLPTrace).Name("otlp_traces")

	// handle OTLP logs requests
	otlpMuxxer.HandleFunc("/logs", r.postOTLPLogs).Name("otlp_logs")
	otlpMuxxer.HandleFunc("/logs/", r.postOTLPLogs).Name("otlp_logs")
}

func getDatasetFromRequest(req *http.Request) (string, error) {
	dataset := mux.Vars(req)["datasetName"]
	if dataset == "" {
		return "", fmt.Errorf("missing dataset name")
	}
	dataset, err := url.PathUnescape(dataset)
	if err != nil {
		return "", err
	}
	return dataset, nil
}

func getUserAgentFromRequest(req *http.Request) string {
	return req.Header.Get("User-Agent")
}

func addIncomingUserAgent(ev *types.Event, userAgent string) {
	if userAgent != "" && ev.Data.MetaRefineryIncomingUserAgent == "" {
		ev.Data.MetaRefineryIncomingUserAgent = userAgent
	}
}

// registerCustomTraceService registers our custom trace service that can access raw bytes
// for msgpack optimization, replacing the standard OTLP registration.
func registerCustomTraceService(grpcServer *grpc.Server, traceServer *TraceServer) {
	// Create custom service descriptor that uses our raw bytes handler
	customTraceServiceDesc := grpc.ServiceDesc{
		ServiceName: "opentelemetry.proto.collector.trace.v1.TraceService",
		HandlerType: (*CustomTraceServiceServer)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "Export",
				Handler:    customTraceExportHandler,
			},
		},
		Streams:  []grpc.StreamDesc{},
		Metadata: "opentelemetry/proto/collector/trace/v1/trace_service.proto",
	}

	// Register our custom service directly with the GRPC server
	grpcServer.RegisterService(&customTraceServiceDesc, traceServer)
}
