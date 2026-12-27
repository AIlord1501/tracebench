package llm_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/AIlord1501/tracebench/internal/llm"
)

func TestRenderPromptMatrix(t *testing.T) {
	t.Run("all_json_types_whitespace_dot_and_missing_keys", func(t *testing.T) {
		input := json.RawMessage(`{
			"s": "hello",
			"n": 9007199254740993,
			"f": 3.5,
			"b": true,
			"z": null,
			"arr": [1, 2],
			"obj": {"k": "v"},
			"question": "What is Go?"
		}`)
		tmpl := "s={{s}} space={{ s }} dot={{.question}} n={{n}} f={{f}} b={{b}} z=[{{z}}] arr={{arr}} obj={{obj}} miss={{unknown}} rep={{s}}"
		got, err := llm.RenderPrompt(tmpl, input)
		if err != nil {
			t.Fatalf("RenderPrompt error = %v", err)
		}
		want := `s=hello space=hello dot=What is Go? n=9007199254740993 f=3.5 b=true z=[] arr=[1,2] obj={"k":"v"} miss={{unknown}} rep=hello`
		if got != want {
			t.Fatalf("RenderPrompt =\n%q\nwant:\n%q", got, want)
		}
	})

	t.Run("no_recursive_expansion_and_no_dollar_backref_corruption", func(t *testing.T) {
		input := json.RawMessage(`{"a": "{{b}}", "b": "$100 $1 $$"}`)
		got, err := llm.RenderPrompt("{{a}} costs {{b}}", input)
		if err != nil {
			t.Fatalf("RenderPrompt error = %v", err)
		}
		want := "{{b}} costs $100 $1 $$"
		if got != want {
			t.Fatalf("RenderPrompt = %q, want %q", got, want)
		}
	})

	t.Run("invalid_or_non_object_input_json_is_permanent_error", func(t *testing.T) {
		for _, bad := range []string{``, `null`, `[]`, `"text"`, `123`, `{broken`} {
			_, err := llm.RenderPrompt("hi {{x}}", json.RawMessage(bad))
			if err == nil {
				t.Errorf("RenderPrompt(%q) expected error, got nil", bad)
				continue
			}
			if llm.IsRetryable(err) {
				t.Errorf("RenderPrompt(%q) error should not be retryable: %v", bad, err)
			}
		}
	})
}

func TestBuildMessages(t *testing.T) {
	empty := ""
	spaces := "   \n\t  "
	ref := "Use PostgreSQL 16."

	if msgs := llm.BuildMessages("hello", nil); len(msgs) != 1 || msgs[0].Role != "user" || msgs[0].Content != "hello" {
		t.Fatalf("nil reference_context messages = %+v", msgs)
	}
	if msgs := llm.BuildMessages("hello", &empty); len(msgs) != 1 {
		t.Fatalf("empty reference_context messages = %+v", msgs)
	}
	if msgs := llm.BuildMessages("hello", &spaces); len(msgs) != 1 {
		t.Fatalf("whitespace reference_context messages = %+v", msgs)
	}
	msgs := llm.BuildMessages("hello", &ref)
	if len(msgs) != 2 || msgs[0].Role != "system" || msgs[0].Content != ref || msgs[1].Role != "user" || msgs[1].Content != "hello" {
		t.Fatalf("non-empty reference_context messages = %+v", msgs)
	}
}

func TestEstimateTokensAndPricing(t *testing.T) {
	cases := []struct {
		text string
		want int
	}{
		{"", 0},
		{"a", 1},
		{"abcd", 1},
		{"abcde", 2},
		{"héllo🌍", 2}, // 6 runes -> (6+3)/4 = 2
	}
	for _, tc := range cases {
		if got := llm.EstimateTokens(tc.text); got != tc.want {
			t.Errorf("EstimateTokens(%q) = %d, want %d", tc.text, got, tc.want)
		}
	}

	// Longest-prefix determinism: gpt-4o-mini must never collide with gpt-4o.
	for i := 0; i < 50; i++ {
		miniCost := llm.CalculateCostUSD("gpt-4o-mini-2024-07-18", 1_000_000, 1_000_000)
		if math.Abs(miniCost-0.75) > 1e-9 {
			t.Fatalf("gpt-4o-mini-2024-07-18 cost = %v, want 0.75", miniCost)
		}
		fullCost := llm.CalculateCostUSD("gpt-4o-2024-08-06", 1_000_000, 1_000_000)
		if math.Abs(fullCost-12.50) > 1e-9 {
			t.Fatalf("gpt-4o-2024-08-06 cost = %v, want 12.50", fullCost)
		}
	}

	// Provider prefix strip & case insensitivity.
	if got := llm.CalculateCostUSD("OpenAI/GPT-4.1-mini-2025-04-14", 1_000_000, 0); math.Abs(got-0.40) > 1e-9 {
		t.Fatalf("provider-prefixed gpt-4.1-mini cost = %v, want 0.40", got)
	}

	// Local Ollama & unknown models cost $0.
	for _, m := range []string{"llama3.2:latest", "qwen2.5:7b", "mock-model", "unknown-custom-model"} {
		if got := llm.CalculateCostUSD(m, 5000, 2000); got != 0 {
			t.Errorf("model %q cost = %v, want 0", m, got)
		}
	}

	// 8-decimal rounding and negative token clamping.
	if got := llm.CalculateCostUSD("gpt-4o-mini", 1, 0); got != 0.00000015 {
		t.Errorf("tiny gpt-4o-mini cost = %.10f, want 0.00000015", got)
	}
	if got := llm.CalculateCostUSD("gpt-4o", -10, -20); got != 0 {
		t.Errorf("negative token cost = %v, want 0", got)
	}
}

func TestClientValidation(t *testing.T) {
	if _, err := llm.NewClient(llm.Config{Mode: "invalid"}); err == nil {
		t.Fatal("expected error for invalid mode")
	}
	if _, err := llm.NewClient(llm.Config{Mode: "live", BaseURL: ""}); err == nil {
		t.Fatal("expected error for empty live baseURL")
	}
	if _, err := llm.NewClient(llm.Config{Mode: "live", BaseURL: "ftp://example.com"}); err == nil {
		t.Fatal("expected error for non-http live baseURL")
	}
	if _, err := llm.NewClient(llm.Config{Mode: "live", BaseURL: "http://:11434/v1"}); err == nil {
		t.Fatal("expected error for port-only live baseURL without hostname")
	}
	if _, err := llm.NewClient(llm.Config{Mode: "live", BaseURL: "https://:443/v1"}); err == nil {
		t.Fatal("expected error for port-only https live baseURL without hostname")
	}
	// Empty API key must succeed in live mode (Ollama compatibility).
	if _, err := llm.NewClient(llm.Config{Mode: "live", BaseURL: "http://localhost:11434/v1", APIKey: ""}); err != nil {
		t.Fatalf("live mode with empty API key failed: %v", err)
	}
}

func TestMockModeDeterministicLatencyAndCancellation(t *testing.T) {
	client, err := llm.NewClient(llm.Config{Mode: "mock"})
	if err != nil {
		t.Fatalf("NewClient mock: %v", err)
	}

	ref := "TraceBench uses PostgreSQL 16."
	req := llm.CompletionRequest{
		PromptTemplate:   "Question: {{question}}",
		InputJSON:        json.RawMessage(`{"question":"Which DB?"}`),
		ReferenceContext: &ref,
		ModelConfigJSON:  json.RawMessage(`{}`), // Omitted model defaults to mock-model.
	}

	resp1, err := client.Complete(context.Background(), req)
	if err != nil {
		t.Fatalf("Complete 1 error = %v", err)
	}
	resp2, err := client.Complete(context.Background(), req)
	if err != nil {
		t.Fatalf("Complete 2 error = %v", err)
	}

	if resp1.RawOutput == "" || resp1.RawOutput != resp2.RawOutput {
		t.Fatalf("mock output not deterministic: %q vs %q", resp1.RawOutput, resp2.RawOutput)
	}
	if resp1.Model != "mock-model" {
		t.Errorf("Model = %q, want mock-model", resp1.Model)
	}
	if resp1.CostUSD != 0 {
		t.Errorf("mock-model CostUSD = %v, want 0", resp1.CostUSD)
	}
	if resp1.LatencyMs < 95 || resp1.LatencyMs > 450 {
		t.Errorf("LatencyMs = %d, want roughly in [100, 300]ms", resp1.LatencyMs)
	}
	if resp1.TTFTMs <= 0 || resp1.TTFTMs > resp1.LatencyMs {
		t.Errorf("TTFTMs = %d, LatencyMs = %d, want 0 < TTFTMs <= LatencyMs", resp1.TTFTMs, resp1.LatencyMs)
	}
	if resp1.PromptTokens <= 0 || resp1.CompletionTokens <= 0 {
		t.Errorf("expected positive tokens, got prompt=%d completion=%d", resp1.PromptTokens, resp1.CompletionTokens)
	}

	// Context cancellation during simulated sleep returns rapidly and is non-retryable.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = client.Complete(ctx, req)
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("canceled mock err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > 80*time.Millisecond {
		t.Errorf("mock cancellation took %v, expected < 80ms", elapsed)
	}

	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	_, err = client.Complete(canceledCtx, req)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled ctx err = %v, want context.Canceled", err)
	}
	if llm.IsRetryable(err) {
		t.Fatal("context.Canceled must NEVER be retryable")
	}
}

func TestLiveSSEStreamingMetricsHeadersAndFallbacks(t *testing.T) {
	t.Run("openai_sse_exact_ttft_space_tokens_usage_and_zero_temp_preserved", func(t *testing.T) {
		var capturedPath, capturedAuth string
		var capturedBody map[string]any

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			capturedPath = r.URL.Path
			capturedAuth = r.Header.Get("Authorization")
			raw, _ := io.ReadAll(r.Body)
			dec := json.NewDecoder(strings.NewReader(string(raw)))
			dec.UseNumber()
			_ = dec.Decode(&capturedBody)

			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)

			// 1. SSE comment + role-only empty content chunk (must NOT trigger TTFT).
			_, _ = fmt.Fprint(w, ": keep-alive\r\n\r\n")
			_, _ = fmt.Fprint(w, "data: {\"id\":\"1\",\"model\":\"gpt-4o-mini-2024-07-18\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\r\n\r\n")
			if flusher != nil {
				flusher.Flush()
			}

			// 2. Delay 65ms before first non-empty content delta ("Hello").
			time.Sleep(65 * time.Millisecond)
			_, _ = fmt.Fprint(w, "data: {\"id\":\"1\",\"model\":\"gpt-4o-mini-2024-07-18\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hello\"}}]}\r\n\r\n")
			if flusher != nil {
				flusher.Flush()
			}

			// 3. Space-only token delta (" ") and second word after 45ms.
			time.Sleep(45 * time.Millisecond)
			_, _ = fmt.Fprint(w, "data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\" \"}}]}\r\n\r\n")
			_, _ = fmt.Fprint(w, "data:{\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"world\"}}]}\r\n\r\n")
			// 4. Final empty choices: [] usage chunk + [DONE].
			_, _ = fmt.Fprint(w, "data: {\"id\":\"1\",\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":50,\"total_tokens\":150}}\r\n\r\n")
			_, _ = fmt.Fprint(w, "data: [DONE]\r\n\r\n")
			if flusher != nil {
				flusher.Flush()
			}
		}))
		defer srv.Close()

		// Intentionally pass trailing slashes to verify URL normalization.
		client, err := llm.NewClient(llm.Config{
			Mode:    "live",
			BaseURL: srv.URL + "/v1///",
			APIKey:  "sk-live-secret",
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		ref := "Be concise."
		resp, err := client.Complete(context.Background(), llm.CompletionRequest{
			PromptTemplate:   "Say hi to {{.name}}",
			InputJSON:        json.RawMessage(`{"name":"TraceBench"}`),
			ReferenceContext: &ref,
			// Explicitly test temperature: 0.0 preservation AND stream: false overwrite.
			ModelConfigJSON: json.RawMessage(`{"model":"gpt-4o-mini","temperature":0.0,"max_tokens":64,"stream":false}`),
		})
		if err != nil {
			t.Fatalf("Complete: %v", err)
		}

		if capturedPath != "/v1/chat/completions" {
			t.Errorf("request path = %q, want /v1/chat/completions", capturedPath)
		}
		if capturedAuth != "Bearer sk-live-secret" {
			t.Errorf("Authorization = %q, want Bearer sk-live-secret", capturedAuth)
		}
		if temp, ok := capturedBody["temperature"]; !ok || fmt.Sprint(temp) != "0.0" && fmt.Sprint(temp) != "0" {
			t.Errorf("temperature was not preserved: %#v", capturedBody["temperature"])
		}
		if streamVal, ok := capturedBody["stream"].(bool); !ok || !streamVal {
			t.Errorf("stream must be forced true, got %#v", capturedBody["stream"])
		}
		if streamOpts, ok := capturedBody["stream_options"].(map[string]any); !ok || streamOpts["include_usage"] != true {
			t.Errorf("stream_options must include_usage=true, got %#v", capturedBody["stream_options"])
		}

		if resp.RawOutput != "Hello world" {
			t.Errorf("RawOutput = %q, want \"Hello world\"", resp.RawOutput)
		}
		if resp.TTFTMs < 55 {
			t.Errorf("TTFTMs = %d, want >= 55ms (must ignore comment & role-only chunk)", resp.TTFTMs)
		}
		if resp.LatencyMs < resp.TTFTMs || resp.LatencyMs < 100 {
			t.Errorf("LatencyMs = %d, TTFTMs = %d, want LatencyMs >= max(TTFTMs, 100)", resp.LatencyMs, resp.TTFTMs)
		}
		if resp.PromptTokens != 100 || resp.CompletionTokens != 50 {
			t.Errorf("tokens = (%d, %d), want (100, 50)", resp.PromptTokens, resp.CompletionTokens)
		}
		// gpt-4o-mini: (100*0.15 + 50*0.60)/1e6 = 0.000045
		if math.Abs(resp.CostUSD-0.000045) > 1e-9 {
			t.Errorf("CostUSD = %.8f, want 0.00004500", resp.CostUSD)
		}
	})

	t.Run("ollama_omits_auth_and_uses_token_fallback_and_large_sse_line_and_bom_cr", func(t *testing.T) {
		var sawAuthHeader bool
		largeText := strings.Repeat("A", 130*1024) // >128 KiB exceeds bufio.Scanner's 64 KiB cap.

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, sawAuthHeader = r.Header["Authorization"]
			w.Header().Set("Content-Type", "text/event-stream")
			chunkPayload, _ := json.Marshal(map[string]any{
				"model": "llama3.2:latest",
				"choices": []map[string]any{
					{"index": 0, "delta": map[string]any{"content": largeText}},
				},
			})
			// Include UTF-8 BOM and CR-only line endings to exercise WHATWG SSE parser.
			_, _ = fmt.Fprintf(w, "\xEF\xBB\xBFdata:%s\rdata: [DONE]\r", string(chunkPayload))
		}))
		defer srv.Close()

		client, err := llm.NewClient(llm.Config{
			Mode:    "live",
			BaseURL: srv.URL + "/v1",
			APIKey:  "", // Empty for local Ollama.
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		resp, err := client.Complete(context.Background(), llm.CompletionRequest{
			PromptTemplate:  "Echo {{msg}}",
			InputJSON:       json.RawMessage(`{"msg":"12345678"}`),
			ModelConfigJSON: json.RawMessage(`{"model":"llama3.2:latest"}`),
		})
		if err != nil {
			t.Fatalf("Complete: %v", err)
		}
		if sawAuthHeader {
			t.Error("Authorization header must be omitted when LLM_API_KEY is empty")
		}
		if len(resp.RawOutput) != len(largeText) {
			t.Fatalf("len(RawOutput) = %d, want %d", len(resp.RawOutput), len(largeText))
		}
		// Prompt "Echo 12345678" = 13 runes -> (13+3)/4 = 4 tokens.
		if resp.PromptTokens != 4 {
			t.Errorf("fallback PromptTokens = %d, want 4", resp.PromptTokens)
		}
		if resp.CompletionTokens != (len(largeText)+3)/4 {
			t.Errorf("fallback CompletionTokens = %d, want %d", resp.CompletionTokens, (len(largeText)+3)/4)
		}
		if resp.CostUSD != 0 {
			t.Errorf("local Ollama CostUSD = %v, want 0", resp.CostUSD)
		}
	})

	t.Run("empty_completion_sets_ttft_equal_to_latency", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			time.Sleep(25 * time.Millisecond)
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\ndata: [DONE]\n\n")
		}))
		defer srv.Close()

		client, _ := llm.NewClient(llm.Config{Mode: "live", BaseURL: srv.URL})
		resp, err := client.Complete(context.Background(), llm.CompletionRequest{
			PromptTemplate:  "Hi",
			InputJSON:       json.RawMessage(`{}`),
			ModelConfigJSON: json.RawMessage(`{"model":"gpt-4o-mini"}`),
		})
		if err != nil {
			t.Fatalf("Complete empty stream: %v", err)
		}
		if resp.RawOutput != "" || resp.CompletionTokens != 0 {
			t.Errorf("empty stream output=%q completion_tokens=%d, want empty/0", resp.RawOutput, resp.CompletionTokens)
		}
		if resp.TTFTMs != resp.LatencyMs || resp.LatencyMs < 20 {
			t.Errorf("TTFTMs=%d LatencyMs=%d, want TTFTMs == LatencyMs >= 20", resp.TTFTMs, resp.LatencyMs)
		}
	})

	t.Run("non_sse_application_json_200_fallback", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"model":"gpt-4o-mini","choices":[{"index":0,"message":{"role":"assistant","content":"Non-streaming reply"}}],"usage":{"prompt_tokens":10,"completion_tokens":4}}`)
		}))
		defer srv.Close()

		client, _ := llm.NewClient(llm.Config{Mode: "live", BaseURL: srv.URL})
		resp, err := client.Complete(context.Background(), llm.CompletionRequest{
			PromptTemplate:  "Hi",
			InputJSON:       json.RawMessage(`{}`),
			ModelConfigJSON: json.RawMessage(`{"model":"gpt-4o-mini"}`),
		})
		if err != nil {
			t.Fatalf("Complete json fallback: %v", err)
		}
		if resp.RawOutput != "Non-streaming reply" || resp.PromptTokens != 10 || resp.CompletionTokens != 4 {
			t.Fatalf("unexpected fallback resp: %+v", resp)
		}
	})
}

func TestLiveErrorClassificationAndRetryAfter(t *testing.T) {
	statusCases := []struct {
		name        string
		status      int
		retryAfter  string
		wantRetry   bool
		wantDelayGt time.Duration
	}{
		{"429_seconds", http.StatusTooManyRequests, "3", true, 2 * time.Second},
		{"429_http_date", http.StatusTooManyRequests, time.Now().UTC().Add(5 * time.Second).Format(http.TimeFormat), true, 1 * time.Second},
		{"408_timeout", http.StatusRequestTimeout, "", true, 0},
		{"500_internal", http.StatusInternalServerError, "", true, 0},
		{"502_bad_gateway", http.StatusBadGateway, "", true, 0},
		{"503_unavailable", http.StatusServiceUnavailable, "2", true, 1 * time.Second},
		{"504_gateway_timeout", http.StatusGatewayTimeout, "", true, 0},
		{"400_bad_request", http.StatusBadRequest, "", false, 0},
		{"401_unauthorized", http.StatusUnauthorized, "", false, 0},
		{"402_payment_required", http.StatusPaymentRequired, "", false, 0},
		{"403_forbidden", http.StatusForbidden, "", false, 0},
		{"404_not_found", http.StatusNotFound, "", false, 0},
		{"422_unprocessable", http.StatusUnprocessableEntity, "", false, 0},
	}

	for _, tc := range statusCases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.retryAfter != "" {
					w.Header().Set("Retry-After", tc.retryAfter)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprintf(w, `{"error":{"message":"err %d","type":"test_error"}}`, tc.status)
			}))
			defer srv.Close()

			client, _ := llm.NewClient(llm.Config{Mode: "live", BaseURL: srv.URL})
			_, err := client.Complete(context.Background(), llm.CompletionRequest{
				PromptTemplate:  "test",
				InputJSON:       json.RawMessage(`{}`),
				ModelConfigJSON: json.RawMessage(`{"model":"gpt-4o-mini"}`),
			})
			if err == nil {
				t.Fatalf("status %d expected error, got nil", tc.status)
			}
			if llm.IsRetryable(err) != tc.wantRetry {
				t.Errorf("status %d IsRetryable = %v, want %v (err=%v)", tc.status, llm.IsRetryable(err), tc.wantRetry, err)
			}
			var apiErr *llm.APIError
			if !errors.As(err, &apiErr) || apiErr.StatusCode != tc.status {
				t.Fatalf("expected *APIError with status %d, got %T (%v)", tc.status, err, err)
			}
			if tc.wantDelayGt > 0 {
				ra, ok := llm.RetryAfter(err)
				if !ok || ra < tc.wantDelayGt {
					t.Errorf("RetryAfter = (%v, %v), want >= %v", ra, ok, tc.wantDelayGt)
				}
			}
		})
	}

	t.Run("mid_stream_transient_and_permanent_errors", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "data: {\"error\":{\"message\":\"overloaded\",\"type\":\"server_error\"}}\n\n")
		}))
		defer srv.Close()

		client, _ := llm.NewClient(llm.Config{Mode: "live", BaseURL: srv.URL})
		_, err := client.Complete(context.Background(), llm.CompletionRequest{
			PromptTemplate:  "test",
			InputJSON:       json.RawMessage(`{}`),
			ModelConfigJSON: json.RawMessage(`{"model":"gpt-4o-mini"}`),
		})
		if err == nil || !llm.IsRetryable(err) {
			t.Fatalf("transient mid-stream err = %v, want retryable error", err)
		}

		srvPerm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "data: {\"error\":{\"message\":\"content policy violation\",\"type\":\"invalid_request_error\",\"code\":400}}\n\n")
		}))
		defer srvPerm.Close()

		clientPerm, _ := llm.NewClient(llm.Config{Mode: "live", BaseURL: srvPerm.URL})
		_, err = clientPerm.Complete(context.Background(), llm.CompletionRequest{
			PromptTemplate:  "test",
			InputJSON:       json.RawMessage(`{}`),
			ModelConfigJSON: json.RawMessage(`{"model":"gpt-4o-mini"}`),
		})
		if err == nil || llm.IsRetryable(err) {
			t.Fatalf("permanent mid-stream err = %v, want non-retryable error", err)
		}

		// Explicit permanent 4xx mid-stream error mentioning a transient keyword ("timeout")
		// must remain non-retryable.
		srvPermTimeout := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "data: {\"error\":{\"code\":400,\"type\":\"invalid_request_error\",\"message\":\"invalid timeout value\"}}\n\n")
		}))
		defer srvPermTimeout.Close()

		clientPermTimeout, _ := llm.NewClient(llm.Config{Mode: "live", BaseURL: srvPermTimeout.URL})
		_, err = clientPermTimeout.Complete(context.Background(), llm.CompletionRequest{
			PromptTemplate:  "test",
			InputJSON:       json.RawMessage(`{}`),
			ModelConfigJSON: json.RawMessage(`{"model":"gpt-4o-mini"}`),
		})
		if err == nil || llm.IsRetryable(err) {
			t.Fatalf("permanent 400 mid-stream err mentioning timeout = %v, want non-retryable error", err)
		}
		var permAPI *llm.APIError
		if !errors.As(err, &permAPI) || permAPI.StatusCode != 400 {
			t.Fatalf("expected *APIError with status 400, got %T (%v)", err, err)
		}
	})

	t.Run("huge_retry_after_clamps_positively_without_int64_overflow", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "9223372037")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = fmt.Fprint(w, `{"error":{"message":"rate limited","type":"rate_limit_error"}}`)
		}))
		defer srv.Close()

		client, _ := llm.NewClient(llm.Config{Mode: "live", BaseURL: srv.URL})
		_, err := client.Complete(context.Background(), llm.CompletionRequest{
			PromptTemplate:  "test",
			InputJSON:       json.RawMessage(`{}`),
			ModelConfigJSON: json.RawMessage(`{"model":"gpt-4o-mini"}`),
		})
		if err == nil || !llm.IsRetryable(err) {
			t.Fatalf("429 err = %v, want retryable error", err)
		}
		var apiErr *llm.APIError
		if !errors.As(err, &apiErr) {
			t.Fatalf("expected *APIError, got %T (%v)", err, err)
		}
		if apiErr.RetryAfter <= 0 || apiErr.RetryAfter != 24*time.Hour {
			t.Fatalf("APIError.RetryAfter = %v, want positive clamped 24h", apiErr.RetryAfter)
		}
		ra, ok := llm.RetryAfter(err)
		if !ok || ra != 24*time.Hour {
			t.Fatalf("llm.RetryAfter(err) = (%v, %v), want (24h, true)", ra, ok)
		}
	})

	t.Run("truncated_mid_stream_eof_is_retryable", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial")
		}))
		defer srv.Close()

		client, _ := llm.NewClient(llm.Config{Mode: "live", BaseURL: srv.URL})
		_, err := client.Complete(context.Background(), llm.CompletionRequest{
			PromptTemplate:  "test",
			InputJSON:       json.RawMessage(`{}`),
			ModelConfigJSON: json.RawMessage(`{"model":"gpt-4o-mini"}`),
		})
		if err == nil || !llm.IsRetryable(err) {
			t.Fatalf("truncated SSE err = %v, want retryable unexpected EOF", err)
		}
	})

	t.Run("missing_model_and_non_object_model_config_in_live_mode", func(t *testing.T) {
		client, _ := llm.NewClient(llm.Config{Mode: "live", BaseURL: "http://127.0.0.1:1"})
		for _, cfg := range []string{`{}`, `[]`, `{"model":123}`} {
			_, err := client.Complete(context.Background(), llm.CompletionRequest{
				PromptTemplate:  "test",
				InputJSON:       json.RawMessage(`{}`),
				ModelConfigJSON: json.RawMessage(cfg),
			})
			if err == nil || llm.IsRetryable(err) {
				t.Errorf("model_config_json=%s err=%v, want permanent non-retryable error", cfg, err)
			}
		}
	})
}
