package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestSerializeToYAMLRedactsSecrets(t *testing.T) {
	// The passwords and tokens are shaped like ingest keys, so using the key
	// redaction on them, or the secret redaction on a key, changes the output.
	// An ingest key is 64 characters: its first 32 are the type prefix and key
	// ID, which the report may show, and the rest is the secret. Any other key
	// reports only its last four characters.
	const (
		sendKey  = "hcaik_17d15m1ik5ckddmmrwz5beq8bclu6tnqq1gqze88b7op8vj6a43fiwo1m0"
		receive1 = "hcxik_33p15tmivzz5jp4d25wy96evxbu4mqff5d2l0d0y8rho1gx1m8c883fbgm"
		receive2 = "hcxik_xf842x7o7ymc65g3q70nwu9k4mo91pvez3302cnpfn82dc1nx652analmf"
		// The API keys are not ingest keys, so only the field redaction
		// masks them. The key pass over the text does not.
		hcLogger  = "00112233445566778899aabbccddeeff"
		metrics   = "ffeeddccbbaa99887766554433221100"
		tracing   = "a1b2c3d4e5f60718293a4b5c6d7e8f90"
		queryAuth = "hcqat_hlpwatpaxpnp65j0ibdp8artwbzzsfy9r0ozckvcbnfg8732qfb08ivxrs"
		redisUser = "hcusr_qvkbzd44d8q34uamm0neaqinsugjiohz63r9890bepezqv51a5xsebyc3u"
		redisPass = "hcpwd_8vdjme9ec8s2t704qqox64zpeyct6no7h2knyzirnobt594qw2f6quyxa0"
		redisAuth = "hcath_bmnmc82dp7oe87frwtm0ip84n3r12loz69wz8hzkac9fo2z5fkq9hi113k"
		legacyKey = "0123456789abcdef0123456789abcdef"

		sendKeyShown  = "hcaik_17d15m1ik5ckddmmrwz5beq8bc"
		receive1Shown = "hcxik_33p15tmivzz5jp4d25wy96evxb"
		receive2Shown = "hcxik_xf842x7o7ymc65g3q70nwu9k4m"
		hcLoggerShown = "****eeff"
		metricsShown  = "****1100"
		tracingShown  = "****8f90"
	)
	// None of the raw values may appear. The assertions below pin the exact
	// output of each field, so no part of a key's secret can appear either.
	secrets := []string{sendKey, receive1, receive2, legacyKey, hcLogger, metrics, tracing, queryAuth, redisUser, redisPass, redisAuth}

	receiveKeys := []string{receive1, receive2, legacyKey}
	cfg := &MockConfig{
		GetLoggerLevelVal: InfoLevel,
		GetAccessKeyConfigVal: AccessKeyConfig{
			SendKey:       sendKey,
			SendKeyMode:   "all",
			ReceiveKeys:   receiveKeys,
			ReceiveKeyIDs: []string{"key-id-1"},
		},
		QueryAuthToken:              queryAuth,
		GetHoneycombLoggerConfigVal: HoneycombLoggerConfig{APIKey: hcLogger},
		GetOTelMetricsConfigVal:     OTelMetricsConfig{APIKey: metrics},
		GetOTelTracingConfigVal:     OTelTracingConfig{APIKey: tracing},
		GetRedisPeerManagementVal: RedisPeerManagementConfig{
			Host:     "redis:6379",
			Username: redisUser,
			Password: redisPass,
			AuthCode: redisAuth,
		},
	}

	configYAML, _, err := SerializeToYAML(cfg)
	require.NoError(t, err)

	for _, secret := range secrets {
		assert.NotContains(t, string(configYAML), secret)
	}

	var got configContents
	require.NoError(t, yaml.Unmarshal(configYAML, &got))

	// Ingest keys report their key ID, so a key can be identified and a
	// rotation is visible. Other keys report nothing that identifies them.
	assert.Equal(t, sendKeyShown, got.AccessKeys.SendKey)
	assert.Equal(t, []string{receive1Shown, receive2Shown, "****cdef"}, got.AccessKeys.ReceiveKeys)
	assert.NotEqual(t, got.AccessKeys.ReceiveKeys[0], got.AccessKeys.ReceiveKeys[1])
	assert.Equal(t, hcLoggerShown, got.HoneycombLogger.APIKey)
	assert.Equal(t, metricsShown, got.OTelMetrics.APIKey)
	assert.Equal(t, tracingShown, got.OTelTracing.APIKey)

	// Passwords and tokens report nothing about the value, not even a prefix.
	assert.Equal(t, "[REDACTED]", got.Debugging.QueryAuthToken)
	assert.Equal(t, "[REDACTED]", got.RedisPeerManagement.Username)
	assert.Equal(t, "[REDACTED]", got.RedisPeerManagement.Password)
	assert.Equal(t, "[REDACTED]", got.RedisPeerManagement.AuthCode)

	// Non-secret values are reported as they are, including key IDs.
	assert.Equal(t, "all", got.AccessKeys.SendKeyMode)
	assert.Equal(t, []string{"key-id-1"}, got.AccessKeys.ReceiveKeyIDs)
	assert.Equal(t, "redis:6379", got.RedisPeerManagement.Host)

	// The live config is not modified.
	assert.Equal(t, []string{receive1, receive2, legacyKey}, receiveKeys)
	assert.Equal(t, sendKey, cfg.GetAccessKeyConfigVal.SendKey)
}

func TestSerializeToYAMLUnsetPasswordsAndTokensStayEmpty(t *testing.T) {
	cfg := &MockConfig{GetLoggerLevelVal: InfoLevel}

	configYAML, _, err := SerializeToYAML(cfg)
	require.NoError(t, err)

	var got configContents
	require.NoError(t, yaml.Unmarshal(configYAML, &got))
	assert.Empty(t, got.Debugging.QueryAuthToken)
	assert.Empty(t, got.RedisPeerManagement.Username)
	assert.Empty(t, got.RedisPeerManagement.Password)
	assert.Empty(t, got.RedisPeerManagement.AuthCode)
}

func TestRedactSecret(t *testing.T) {
	// A value shaped like an ingest key still reports nothing.
	const key = "hcaik_u6wxd45fd3nmk9muoap311gib25mcbuzizsileoati8pvwfzm74siqtpau"
	assert.Equal(t, "[REDACTED]", redactSecret(key))
	assert.Equal(t, "[REDACTED]", redactSecret("hunter2"))
	assert.Empty(t, redactSecret(""))
}

func TestMaskIngestKey(t *testing.T) {
	const (
		key   = "hcaik_u6wxd45fd3nmk9muoap311gib25mcbuzizsileoati8pvwfzm74siqtpau"
		shown = "hcaik_u6wxd45fd3nmk9muoap311gib2"
	)

	for name, tc := range map[string]struct{ in, want string }{
		"ingest key":              {"note: " + key, "note: " + shown},
		"double quoted":           {`note: "` + key + `"`, `note: "` + shown + `"`},
		"single quoted":           {"note: '" + key + "'", "note: '" + shown + "'"},
		"in a URL query":          {"Endpoint: wss://host/v1?key=" + key, "Endpoint: wss://host/v1?key=" + shown},
		"two keys":                {"a: " + key + "\nb: " + key, "a: " + shown + "\nb: " + shown},
		"plain text":              {"label: plain-text-value", "label: plain-text-value"},
		"URL with credentials":    {"Endpoint: https://user:pass@host/path?token=abc", "Endpoint: https://user:pass@host/path?token=abc"},
		"key one character short": {"note: " + key[:63], "note: " + key[:63]},
		"already masked key":      {"SendKey: " + shown, "SendKey: " + shown},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, ingestKeyRegex.ReplaceAllStringFunc(tc.in, MaskAPIKey))
		})
	}
}

func TestRedactAttributes(t *testing.T) {
	const hexKey = "0123456789abcdef0123456789abcdef"

	assert.Nil(t, redactAttributes(nil))

	attrs := map[string]string{
		"x-honeycomb-team":  hexKey,
		"X-Honeycomb-Team":  hexKey,
		"APIKey":            "abcdefghijklmnopq",
		"value":             hexKey,
		"label":             "plain-text-value",
		"other":             hexKey, // a name that does not hold a key
		"value ":            hexKey, // not exactly one of the names
		"apikey":            "short",
		"ApiKey":            "AbCdEfGhIjKlMnOpQrStUv",     // 22 characters in mixed case
		"VALUE":             "abcdefghijklmnop",           // 16 characters, one short of a key
		"X-HONEYCOMB-TEAM":  "see abcdefghijklmnopq here", // only a whole value is replaced
		"x-honeycomb-team2": hexKey,
	}
	want := map[string]string{
		"x-honeycomb-team":  "[REDACTED]",
		"X-Honeycomb-Team":  "[REDACTED]",
		"APIKey":            "[REDACTED]",
		"value":             "[REDACTED]",
		"label":             "plain-text-value",
		"other":             hexKey,
		"value ":            hexKey,
		"apikey":            "short",
		"ApiKey":            "[REDACTED]",
		"VALUE":             "abcdefghijklmnop",
		"X-HONEYCOMB-TEAM":  "see abcdefghijklmnopq here",
		"x-honeycomb-team2": hexKey,
	}
	assert.Equal(t, want, redactAttributes(attrs))
	// The original is not modified.
	assert.Equal(t, hexKey, attrs["x-honeycomb-team"])
}

func TestSerializeToYAMLRedactsKeysInAnyField(t *testing.T) {
	const (
		key   = "hcaik_u6wxd45fd3nmk9muoap311gib25mcbuzizsileoati8pvwfzm74siqtpau"
		shown = "hcaik_u6wxd45fd3nmk9muoap311gib2"
	)
	cfg := &MockConfig{
		GetLoggerLevelVal:           InfoLevel,
		GetHoneycombLoggerConfigVal: HoneycombLoggerConfig{AdditionalAttributes: map[string]string{"note": key, "x-honeycomb-team": "0123456789abcdef0123456789abcdef"}},
		GetOTelMetricsConfigVal:     OTelMetricsConfig{AdditionalAttributes: map[string]string{"x-honeycomb-team": "0123456789abcdef0123456789abcdef"}},
		AdditionalAttributes:        map[string]string{"note": key, "x-honeycomb-team": "0123456789abcdef0123456789abcdef"},
	}

	configYAML, _, err := SerializeToYAML(cfg)
	require.NoError(t, err)

	// Each field reports the masked key, and the output is still valid YAML.
	var got configContents
	require.NoError(t, yaml.Unmarshal(configYAML, &got))
	assert.Equal(t, map[string]string{"note": shown, "x-honeycomb-team": "[REDACTED]"}, got.HoneycombLogger.AdditionalAttributes)
	assert.Equal(t, map[string]string{"x-honeycomb-team": "[REDACTED]"}, got.OTelMetrics.AdditionalAttributes)
	assert.Equal(t, map[string]string{"note": shown, "x-honeycomb-team": "[REDACTED]"}, got.Specialized.AdditionalAttributes)
}

func TestSerializeToYAMLStaysValidYAML(t *testing.T) {
	const key = "hcaik_u6wxd45fd3nmk9muoap311gib25mcbuzizsileoati8pvwfzm74siqtpau"
	// Values that contain text shaped like a key setting, and quotes around it.
	attrs := map[string]string{
		"a": "see value: 0123456789abcdef0123456789abcdef here",
		"b": "it's APIKey: abcdefghijklmnopqrstuvwxyz",
		"c": `say "` + key + `" now`,
		"d": "it's " + key + "'s",
		"e": "line1\nvalue: 0123456789abcdef0123456789abcdef\nline3",
	}
	cfg := &MockConfig{GetLoggerLevelVal: InfoLevel, AdditionalAttributes: attrs}

	configYAML, _, err := SerializeToYAML(cfg)
	require.NoError(t, err)

	var got configContents
	require.NoError(t, yaml.Unmarshal(configYAML, &got))
	assert.Equal(t, attrs["a"], got.Specialized.AdditionalAttributes["a"])
	assert.Equal(t, attrs["b"], got.Specialized.AdditionalAttributes["b"])
	assert.Equal(t, attrs["e"], got.Specialized.AdditionalAttributes["e"])
	assert.Equal(t, `say "hcaik_u6wxd45fd3nmk9muoap311gib2" now`, got.Specialized.AdditionalAttributes["c"])
	assert.Equal(t, "it's hcaik_u6wxd45fd3nmk9muoap311gib2's", got.Specialized.AdditionalAttributes["d"])
}
