// Package llm implements an OpenAI-compatible streaming chat completions client
// (supporting Ollama, OpenAI, Groq, Gemini, etc.) alongside a deterministic
// offline mock mode for local development and tests.
package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Completer executes a single prompt evaluation against an LLM backend.
type Completer interface {
	Complete(ctx context.Context, req CompletionRequest) (CompletionResponse, error)
}

// Config configures a Client instance.
type Config struct {
	// Mode selects "mock" (default when empty) or "live".
	Mode string
	// BaseURL is the OpenAI-compatible base URL (required in live mode).
	BaseURL string
	// APIKey is an optional Bearer token (omitted when empty, e.g. local Ollama).
	APIKey string
	// HTTPClient overrides the default streaming-safe http.Client when non-nil.
	HTTPClient *http.Client
}

// CompletionRequest holds the raw run and test-case inputs for a single evaluation.
type CompletionRequest struct {
	PromptTemplate   string
	InputJSON        json.RawMessage
	ReferenceContext *string
	ModelConfigJSON  json.RawMessage
}

// CompletionResponse captures the generated output and measured execution telemetry.
type CompletionResponse struct {
	RawOutput        string
	LatencyMs        int
	TTFTMs           int
	PromptTokens     int
	CompletionTokens int
	CostUSD          float64
	Model            string
}

// Client implements Completer for live OpenAI-compatible SSE endpoints and mock mode.
type Client struct {
	mode       string
	baseURL    string
	apiKey     string
	httpClient *http.Client
}

// NewClient validates cfg and returns a configured Client.
func NewClient(cfg Config) (*Client, error) {
	mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
	if mode == "" {
		mode = "mock"
	}
	if mode != "mock" && mode != "live" {
		return nil, fmt.Errorf("invalid llm mode %q: must be \"mock\" or \"live\"", mode)
	}

	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if mode == "live" {
		if err := validateBaseURL(baseURL); err != nil {
			return nil, fmt.Errorf("invalid llm base_url %q: %w", cfg.BaseURL, err)
		}
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		// Streaming-safe transport timeouts: avoid a short http.Client.Timeout that
		// would prematurely abort valid long-running SSE streams mid-generation.
		httpClient = &http.Client{
			Transport: &http.Transport{
				DialContext: (&net.Dialer{
					Timeout:   10 * time.Second,
					KeepAlive: 30 * time.Second,
				}).DialContext,
				TLSHandshakeTimeout:   10 * time.Second,
				ResponseHeaderTimeout: 60 * time.Second,
				IdleConnTimeout:       90 * time.Second,
				MaxIdleConns:          100,
				MaxIdleConnsPerHost:   20,
			},
		}
	}

	return &Client{
		mode:       mode,
		baseURL:    baseURL,
		apiKey:     strings.TrimSpace(cfg.APIKey),
		httpClient: httpClient,
	}, nil
}

// Complete renders the prompt template, builds system/user messages, dispatches
// to either the offline mock backend or the live streaming endpoint, and returns
// exact TTFT, latency, token usage (with ~4 chars/token fallback), and cost_usd.
func (c *Client) Complete(ctx context.Context, req CompletionRequest) (CompletionResponse, error) {
	if err := ctx.Err(); err != nil {
		return CompletionResponse{}, err
	}

	renderedPrompt, err := RenderPrompt(req.PromptTemplate, req.InputJSON)
	if err != nil {
		return CompletionResponse{}, err
	}
	messages := BuildMessages(renderedPrompt, req.ReferenceContext)

	modelCfg, err := decodeJSONObject("model_config_json", req.ModelConfigJSON, true)
	if err != nil {
		return CompletionResponse{}, err
	}

	model, err := extractModelName(modelCfg)
	if err != nil {
		return CompletionResponse{}, err
	}

	if c.mode == "mock" {
		return completeMock(ctx, model, messages)
	}

	if model == "" {
		return CompletionResponse{}, &ValidationError{
			Message: "model_config_json.model is required in live mode",
		}
	}

	return c.completeLive(ctx, model, modelCfg, messages)
}

func (c *Client) completeLive(
	ctx context.Context,
	model string,
	modelCfg map[string]any,
	messages []Message,
) (CompletionResponse, error) {
	// Merge optional model_config_json keys verbatim (preserving explicit 0.0 floats
	// like temperature: 0.0), then enforce TraceBench's streaming/message invariants.
	payload := make(map[string]any, len(modelCfg)+4)
	for k, v := range modelCfg {
		payload[k] = v
	}
	payload["model"] = model
	payload["messages"] = messages
	payload["stream"] = true
	payload["stream_options"] = map[string]bool{"include_usage": true}

	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return CompletionResponse{}, &ValidationError{Message: fmt.Sprintf("marshal chat completions payload: %v", err)}
	}

	endpoint := c.baseURL + "/chat/completions"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return CompletionResponse{}, &ValidationError{Message: fmt.Sprintf("build http request: %v", err)}
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "text/event-stream")
	if c.apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	start := time.Now()
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return CompletionResponse{}, fmt.Errorf("post %s: %w", endpoint, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return CompletionResponse{}, parseErrorResponse(resp.StatusCode, resp.Header, resp.Body)
	}

	var parsed parsedStreamResult
	contentType := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.Contains(contentType, "application/json") {
		parsed, err = parseNonStreamingJSONFallback(resp.Body, start)
	} else {
		parsed, err = parseSSEStream(resp.Body, start)
	}
	if err != nil {
		return CompletionResponse{}, err
	}

	latencyMs := int(time.Since(start).Milliseconds())
	if latencyMs < 0 {
		latencyMs = 0
	}

	ttftMs := parsed.TTFTMs
	if !parsed.GotFirstToken {
		ttftMs = latencyMs
	}
	if ttftMs < 0 {
		ttftMs = 0
	}
	if ttftMs > latencyMs {
		ttftMs = latencyMs
	}

	promptTokens := 0
	completionTokens := 0
	if parsed.Usage != nil {
		if parsed.Usage.PromptTokens > 0 {
			promptTokens = parsed.Usage.PromptTokens
		}
		if parsed.Usage.CompletionTokens > 0 {
			completionTokens = parsed.Usage.CompletionTokens
		}
	}
	if promptTokens == 0 {
		promptTokens = EstimateMessagesTokens(messages)
	}
	if completionTokens == 0 && parsed.RawOutput != "" {
		completionTokens = EstimateTokens(parsed.RawOutput)
	}

	respModel := strings.TrimSpace(parsed.Model)
	if respModel == "" {
		respModel = model
	}
	pricingModel := respModel
	if _, ok := LookupPricing(pricingModel); !ok {
		pricingModel = model
	}
	costUSD := CalculateCostUSD(pricingModel, promptTokens, completionTokens)

	return CompletionResponse{
		RawOutput:        parsed.RawOutput,
		LatencyMs:        latencyMs,
		TTFTMs:           ttftMs,
		PromptTokens:     promptTokens,
		CompletionTokens: completionTokens,
		CostUSD:          costUSD,
		Model:            respModel,
	}, nil
}

func extractModelName(modelCfg map[string]any) (string, error) {
	raw, exists := modelCfg["model"]
	if !exists || raw == nil {
		return "", nil
	}
	s, ok := raw.(string)
	if !ok {
		return "", &ValidationError{Message: "model_config_json.model must be a string"}
	}
	return strings.TrimSpace(s), nil
}

func validateBaseURL(rawURL string) error {
	if rawURL == "" {
		return fmt.Errorf("must not be empty in live mode")
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return err
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("scheme must be http or https")
	}
	if strings.TrimSpace(u.Hostname()) == "" {
		return fmt.Errorf("host must not be empty")
	}
	return nil
}
