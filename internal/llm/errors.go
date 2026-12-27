package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const maxErrorBodyBytes = 16 * 1024

// APIError represents an HTTP or mid-stream error returned by an OpenAI-compatible
// LLM provider, including retryability classification and optional Retry-After hint.
type APIError struct {
	StatusCode int
	Message    string
	Type       string
	RetryAfter time.Duration
	Retryable  bool
}

func (e *APIError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.StatusCode > 0 {
		if e.Type != "" {
			return fmt.Sprintf("llm api error (status %d, type %s): %s", e.StatusCode, e.Type, e.Message)
		}
		return fmt.Sprintf("llm api error (status %d): %s", e.StatusCode, e.Message)
	}
	if e.Type != "" {
		return fmt.Sprintf("llm stream error (type %s): %s", e.Type, e.Message)
	}
	return fmt.Sprintf("llm error: %s", e.Message)
}

// ValidationError represents a permanent local input or configuration error
// (such as invalid input_json, invalid model_config_json, or missing model in live mode).
type ValidationError struct {
	Message string
}

func (e *ValidationError) Error() string {
	return "llm validation error: " + e.Message
}

// IsRetryable reports whether err is a transient failure that callers should retry
// with exponential backoff. Parent context cancellations, validation errors, and
// permanent 4xx responses are never retryable.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	// Never retry explicit context cancellation (e.g. graceful shutdown).
	if errors.Is(err, context.Canceled) {
		return false
	}
	var valErr *ValidationError
	if errors.As(err, &valErr) {
		return false
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr.Retryable
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return true
	}
	if errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	return false
}

// RetryAfter extracts a provider-supplied Retry-After delay from err if present.
func RetryAfter(err error) (time.Duration, bool) {
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.RetryAfter > 0 {
		return apiErr.RetryAfter, true
	}
	return 0, false
}

func isRetryableStatusCode(status int) bool {
	return status == http.StatusTooManyRequests ||
		status == http.StatusRequestTimeout ||
		(status >= 500 && status <= 599)
}

type errorEnvelope struct {
	Error *sseError `json:"error"`
}

func parseErrorResponse(statusCode int, headers http.Header, body io.Reader) *APIError {
	apiErr := &APIError{
		StatusCode: statusCode,
		Retryable:  isRetryableStatusCode(statusCode),
	}
	if headers != nil {
		apiErr.RetryAfter = parseRetryAfter(headers.Get("Retry-After"), time.Now())
	}

	var raw []byte
	if body != nil {
		raw, _ = io.ReadAll(io.LimitReader(body, maxErrorBodyBytes))
	}

	if len(raw) > 0 {
		var env errorEnvelope
		if err := json.Unmarshal(raw, &env); err == nil && env.Error != nil {
			apiErr.Message = strings.TrimSpace(env.Error.Message)
			apiErr.Type = strings.TrimSpace(env.Error.Type)
		}
		if apiErr.Message == "" {
			apiErr.Message = strings.TrimSpace(string(raw))
		}
	}
	if apiErr.Message == "" {
		apiErr.Message = http.StatusText(statusCode)
		if apiErr.Message == "" {
			apiErr.Message = "unexpected status code"
		}
	}
	return apiErr
}

func classifyStreamError(errObj *sseError) *APIError {
	if errObj == nil {
		return &APIError{Message: "unknown stream error"}
	}
	msg := strings.TrimSpace(errObj.Message)
	if msg == "" {
		msg = "stream error"
	}
	errType := strings.TrimSpace(errObj.Type)
	codeStr := strings.TrimSpace(errObj.CodeString())

	retryable := false
	statusCode := 0
	if n, err := strconv.Atoi(codeStr); err == nil && n >= 100 && n <= 599 {
		statusCode = n
		retryable = isRetryableStatusCode(n)
	}
	isPermanent4xx := statusCode >= 400 && statusCode < 500 && !isRetryableStatusCode(statusCode)
	if !isPermanent4xx {
		lowerCombined := strings.ToLower(errType + " " + codeStr + " " + msg)
		for _, token := range []string{
			"rate_limit",
			"rate limit",
			"too_many_requests",
			"overloaded",
			"server_error",
			"internal_error",
			"service_unavailable",
			"temporarily unavailable",
			"timeout",
		} {
			if strings.Contains(lowerCombined, token) {
				retryable = true
				break
			}
		}
	}

	return &APIError{
		StatusCode: statusCode,
		Message:    msg,
		Type:       errType,
		Retryable:  retryable,
	}
}

const maxRetryAfterDuration = 24 * time.Hour

// parseRetryAfter parses an HTTP Retry-After header containing either delta seconds
// or an HTTP-date timestamp, returning 0 when empty, unparseable, or in the past.
// Large positive values are clamped to maxRetryAfterDuration to avoid int64 overflow.
func parseRetryAfter(raw string, now time.Time) time.Duration {
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0
	}
	if secs, err := strconv.ParseFloat(v, 64); err == nil {
		if math.IsNaN(secs) || math.IsInf(secs, 0) || secs <= 0 {
			return 0
		}
		if secs >= maxRetryAfterDuration.Seconds() {
			return maxRetryAfterDuration
		}
		return time.Duration(secs * float64(time.Second))
	}
	for _, layout := range []string{http.TimeFormat, time.RFC1123, time.RFC850, time.ANSIC} {
		if t, err := time.Parse(layout, v); err == nil {
			d := t.Sub(now)
			if d <= 0 {
				return 0
			}
			if d > maxRetryAfterDuration {
				return maxRetryAfterDuration
			}
			return d
		}
	}
	return 0
}
