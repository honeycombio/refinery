package route

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"

	husky "github.com/honeycombio/husky/otlp"
	"github.com/honeycombio/refinery/collect"
)

type errorResponse struct {
	Source string `json:"source"`
	Error  string `json:"error"`
}

type handlerError struct {
	// err is the error that we're throwing
	err error
	// msg is the human-readable context with which we're throwing the error
	msg string
	// status is the HTTP status code we should return
	status int
	// detailed is whether the err itself should be included in the msg response
	detailed bool
	// friendly is whether the msg can be returned as is or if we should use a
	// generic error
	friendly bool
}

var ErrGenericMessage = "unexpected error!"

var (
	ErrCaughtPanic         = handlerError{nil, "caught panic", http.StatusInternalServerError, false, false}
	ErrJSONFailed          = handlerError{nil, "failed to parse JSON", http.StatusBadRequest, false, true}
	ErrJSONBuildFailed     = handlerError{nil, "failed to build JSON response", http.StatusInternalServerError, false, true}
	ErrPostBody            = handlerError{nil, "failed to read request body", http.StatusInternalServerError, false, false}
	ErrAuthNeeded          = handlerError{nil, "unknown API key - check your credentials", http.StatusBadRequest, true, true}
	ErrAuthInvalid         = handlerError{nil, "invalid API key - check your credentials", http.StatusUnauthorized, true, true}
	ErrConfigReadFailed    = handlerError{nil, "failed to read config", http.StatusBadRequest, false, false}
	ErrUpstreamFailed      = handlerError{nil, "failed to create upstream request", http.StatusServiceUnavailable, true, true}
	ErrUpstreamUnavailable = handlerError{nil, "upstream target unavailable", http.StatusServiceUnavailable, true, true}
	ErrReqToEvent          = handlerError{nil, "failed to parse event", http.StatusBadRequest, false, true}
	ErrBatchToEvent        = handlerError{nil, "failed to parse event within batch", http.StatusBadRequest, false, true}
	ErrCollectorWouldBlock = handlerError{nil, collect.ErrWouldBlock.Error(), http.StatusTooManyRequests, false, true}
	ErrInvalidContentType  = handlerError{nil, husky.ErrInvalidContentType.Message, husky.ErrInvalidContentType.HTTPStatusCode, false, true}

	// These answer an event or batch request whose environment lookup failed,
	// with the same status codes the OTLP endpoints use for it.
	ErrEnvironmentLookupFailed      = handlerError{nil, ErrEnvironmentLookup.Error(), http.StatusInternalServerError, false, true}
	ErrEnvironmentLookupUnavailable = handlerError{nil, ErrEnvironmentUnavailable.Message, ErrEnvironmentUnavailable.HTTPStatusCode, false, true}
)

func (r *Router) handlerReturnWithError(w http.ResponseWriter, he handlerError, err error) {
	if err != nil {
		he.err = err
	}

	fields := map[string]interface{}{
		"error.err":         he.err.Error(),
		"error.msg":         he.msg,
		"error.status_code": he.status,
	}

	// this is a little jank but should work for now, we might want to rethink
	// how this section of the code works to make this nicer
	if he.msg == ErrCaughtPanic.msg {
		fields["error.stack_trace"] = string(debug.Stack())
	}

	r.Logger.Error().WithFields(fields).Logf("handler returning error")

	errmsg := he.msg

	if he.detailed {
		errmsg = he.msg + ": " + he.err.Error()
	}

	if !he.friendly {
		errmsg = ErrGenericMessage
	}

	resp := errorResponse{
		Source: "refinery",
		Error:  errmsg,
	}
	jsonErrMsg, err := json.Marshal(resp)
	if err != nil {
		jsonErrMsg = []byte(`{"source":"refinery","error":"unexpected error!"}`)
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(he.status)
	w.Write(jsonErrMsg)
}

// handleOTLPFailureResponse responds with otlpErr and logs it. Pass cause when
// otlpErr is a canonical husky error, which replaces the error husky returned
// and would otherwise leave the log with no reason. The response stays canonical
// either way, keeping parser internals out of it.
//
// The log also carries who sent the request (user agent, dataset header) and its
// shape (content type, encoding, length), so that failures can be traced back to
// a sender.
func (r *Router) handleOTLPFailureResponse(w http.ResponseWriter, req *http.Request, otlpErr husky.OTLPError, cause ...error) {
	entry := r.Logger.Error().WithField("content_length", req.ContentLength)
	for field, header := range map[string]string{
		"user_agent":       "User-Agent",
		"content_type":     "Content-Type",
		"content_encoding": "Content-Encoding",
		"dataset":          "X-Honeycomb-Dataset",
	} {
		if v := req.Header.Get(header); v != "" {
			entry = entry.WithString(field, v)
		}
	}
	if len(cause) > 0 && cause[0] != nil {
		entry = entry.WithString("cause", cause[0].Error())
	}
	entry.Logf("%s", otlpErr.Error())
	if err := husky.WriteOtlpHttpFailureResponse(w, req, otlpErr); err != nil {
		// If we made it here we had a problem writing an OTLP HTTP response
		resp := fmt.Sprintf("failed to write otlp http response, %v", err.Error())
		r.Logger.Error().Logf("%s", resp)
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, resp)
	}
}
