package config

import (
	"fmt"
	"regexp"

	"gopkg.in/yaml.v3"
)

// SerializeToYAML serializes the Config to a YAML string. Secrets (API keys,
// access keys, passwords, tokens) are replaced with redaction markers, so the
// output is safe to report outside of Refinery. It is a report, not a config
// to load: a marker is not a valid secret, and loading one would replace the
// real value with the marker.
func SerializeToYAML(cfg Config) ([]byte, []byte, error) {
	// Create a configContents struct and populate it from the Config interface
	contents := populateConfigContents(cfg)
	redactSecrets(&contents)

	yamlBytes, err := yaml.Marshal(contents)
	if err != nil {
		return nil, nil, fmt.Errorf("error serializing config to YAML: %w", err)
	}
	yamlBytes = []byte(ingestKeyRegex.ReplaceAllStringFunc(string(yamlBytes), MaskAPIKey))

	rules := cfg.GetAllSamplerRules()
	rulesYamlBytes, err := yaml.Marshal(rules)
	if err != nil {
		return nil, nil, fmt.Errorf("error serializing rules to YAML: %w", err)
	}

	return yamlBytes, rulesYamlBytes, nil
}

const redactedMarker = "[REDACTED]"

// ingestKeyRegex matches an ingest key. A key is distinct enough to match
// wherever it appears, including in a URL or in a free-form value such as
// AdditionalAttributes. The characters of a key never include a quote, so
// replacing the match leaves the quoting of the YAML around it as it was.
var ingestKeyRegex = regexp.MustCompile(`hc[a-z]{3}_[a-z0-9]{58}`)

var (
	// keyAttributeName and keyAttributeValue match an attribute that holds a
	// Honeycomb key in another format than an ingest key. Those are not
	// distinct, so the name decides first. They are checked on the values of
	// the AdditionalAttributes maps, not in the serialized text, because
	// replacing text can change how the YAML around it is quoted.
	keyAttributeName  = regexp.MustCompile(`(?i)^(value|x-honeycomb-team|APIKey)$`)
	keyAttributeValue = regexp.MustCompile(`(?i)^[a-z0-9]{17,}$`)
)

// redactSecrets masks or replaces every secret-bearing field in contents. It
// assigns new values rather than editing slices in place, because the
// slices are shared with the live config.
func redactSecrets(contents *configContents) {
	contents.AccessKeys.SendKey = redactKey(contents.AccessKeys.SendKey)
	contents.AccessKeys.ReceiveKeys = redactKeys(contents.AccessKeys.ReceiveKeys)
	contents.HoneycombLogger.APIKey = redactKey(contents.HoneycombLogger.APIKey)
	contents.OTelMetrics.APIKey = redactKey(contents.OTelMetrics.APIKey)
	contents.OTelTracing.APIKey = redactKey(contents.OTelTracing.APIKey)

	contents.Debugging.QueryAuthToken = redactSecret(contents.Debugging.QueryAuthToken)
	contents.RedisPeerManagement.Username = redactSecret(contents.RedisPeerManagement.Username)
	contents.RedisPeerManagement.Password = redactSecret(contents.RedisPeerManagement.Password)
	contents.RedisPeerManagement.AuthCode = redactSecret(contents.RedisPeerManagement.AuthCode)

	contents.HoneycombLogger.AdditionalAttributes = redactAttributes(contents.HoneycombLogger.AdditionalAttributes)
	contents.OTelMetrics.AdditionalAttributes = redactAttributes(contents.OTelMetrics.AdditionalAttributes)
	contents.Specialized.AdditionalAttributes = redactAttributes(contents.Specialized.AdditionalAttributes)
}

// redactKey returns the form of an API or access key that MaskAPIKey considers
// safe to show: the key ID of an ingest key, which is what the Honeycomb UI
// uses to identify it. Empty values stay empty, so the report still shows
// whether a key is set.
func redactKey(v string) string {
	if v == "" {
		return ""
	}
	return MaskAPIKey(v)
}

func redactKeys(vs []string) []string {
	if vs == nil {
		return nil
	}
	out := make([]string, len(vs))
	for i, v := range vs {
		out[i] = redactKey(v)
	}
	return out
}

// redactAttributes returns a copy of attrs with the value of an attribute that
// holds a key replaced by a marker. It builds a new map because the original
// is shared with the live config.
func redactAttributes(attrs map[string]string) map[string]string {
	if attrs == nil {
		return nil
	}
	out := make(map[string]string, len(attrs))
	for name, value := range attrs {
		if keyAttributeName.MatchString(name) && keyAttributeValue.MatchString(value) {
			value = redactedMarker
		}
		out[name] = value
	}
	return out
}

// redactSecret returns a fixed marker for a password or token. No part of the
// value is reported. Empty values stay empty.
func redactSecret(v string) string {
	if v == "" {
		return ""
	}
	return redactedMarker
}

// populateConfigContents creates a configContents struct from a Config interface.
// Network.AdditionalHeaders is not populated, so it is not reported. Headers
// can hold a key, so redact it in redactSecrets before populating it here.
func populateConfigContents(cfg Config) configContents {
	opAMPConfig := cfg.GetOpAMPConfig()
	upstreamTLS := cfg.GetUpstreamTLSConfig()

	return configContents{
		General: cfg.GetGeneralConfig(),
		Network: NetworkConfig{
			ListenAddr:          cfg.GetListenAddr(),
			PeerListenAddr:      cfg.GetPeerListenAddr(),
			HoneycombAPI:        cfg.GetHoneycombAPI(),
			HTTPIdleTimeout:     Duration(cfg.GetHTTPIdleTimeout()),
			MaxIdleConnsPerHost: cfg.GetMaxIdleConnsPerHost(),
			UpstreamTLSCertFile: upstreamTLS.CertFile,
			UpstreamTLSKeyFile:  upstreamTLS.KeyFile,
			UpstreamTLSCAFile:   upstreamTLS.CAFile,
		},
		OpAMP: OpAMPConfig{
			Endpoint:    opAMPConfig.Endpoint,
			Enabled:     opAMPConfig.Enabled,
			RecordUsage: getDefaultTrueValue(cfg.GetOpAMPConfig().RecordUsage.Get()),
		},
		AccessKeys: cfg.GetAccessKeyConfig(),
		Telemetry:  getRefineryTelemetryConfig(cfg),
		Traces:     cfg.GetTracesConfig(),
		Debugging: DebuggingConfig{
			DebugServiceAddr:      cfg.GetDebugServiceAddr(),
			QueryAuthToken:        cfg.GetQueryAuthToken(),
			AdditionalErrorFields: cfg.GetAdditionalErrorFields(),
			DryRun:                cfg.GetIsDryRun(),
		},
		Logger: LoggerConfig{
			Type:  cfg.GetLoggerType(),
			Level: cfg.GetLoggerLevel(),
		},
		HoneycombLogger:     cfg.GetHoneycombLoggerConfig(),
		StdoutLogger:        cfg.GetStdoutLoggerConfig(),
		PrometheusMetrics:   cfg.GetPrometheusMetricsConfig(),
		OTelMetrics:         cfg.GetOTelMetricsConfig(),
		OTelTracing:         cfg.GetOTelTracingConfig(),
		PeerManagement:      getPeerManagementConfig(cfg),
		RedisPeerManagement: cfg.GetRedisPeerManagement(),
		Collection:          cfg.GetCollectionConfig(),
		Specialized: SpecializedConfig{
			EnvironmentCacheTTL:       Duration(cfg.GetEnvironmentCacheTTL()),
			CompressPeerCommunication: getDefaultTrueValue(cfg.GetCompressPeerCommunication()),
			AdditionalAttributes:      cfg.GetAdditionalAttributes(),
		},
		IDFieldNames: IDFieldsConfig{
			TraceNames:  cfg.GetTraceIdFieldNames(),
			ParentNames: cfg.GetParentIdFieldNames(),
		},
		GRPCServerParameters: cfg.GetGRPCConfig(),
		SampleCache:          cfg.GetSampleCacheConfig(),
		StressRelief:         cfg.GetStressReliefConfig(),
	}
}

// Helper function to get RefineryTelemetryConfig
func getRefineryTelemetryConfig(cfg Config) RefineryTelemetryConfig {
	return RefineryTelemetryConfig{
		AddRuleReasonToTrace:   cfg.GetAddRuleReasonToTrace(),
		AddSpanCountToRoot:     getDefaultTrueValue(cfg.GetAddSpanCountToRoot()),
		AddCountsToRoot:        cfg.GetAddCountsToRoot(),
		AddHostMetadataToTrace: getDefaultTrueValue(cfg.GetAddHostMetadataToTrace()),
	}
}

// Helper function to get PeerManagementConfig
func getPeerManagementConfig(cfg Config) PeerManagementConfig {
	return PeerManagementConfig{
		Type:                    cfg.GetPeerManagementType(),
		Identifier:              cfg.GetRedisIdentifier(),
		IdentifierInterfaceName: cfg.GetIdentifierInterfaceName(),
		UseIPV6Identifier:       cfg.GetUseIPV6Identifier(),
		Peers:                   cfg.GetPeers(),
	}
}

func getDefaultTrueValue(value bool) *DefaultTrue {
	dt := DefaultTrue(value)
	return &dt
}
