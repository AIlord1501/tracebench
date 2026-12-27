package llm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

const defaultMockModel = "mock-model"

// completeMock executes an offline, deterministic completion with zero HTTP calls.
// It simulates 100–300ms total latency split into TTFT and streaming phases while
// honoring ctx.Done() immediately.
func completeMock(ctx context.Context, model string, messages []Message) (CompletionResponse, error) {
	if strings.TrimSpace(model) == "" {
		model = defaultMockModel
	}

	var systemCtx, userPrompt string
	for _, m := range messages {
		switch m.Role {
		case "system":
			systemCtx = m.Content
		case "user":
			userPrompt = m.Content
		}
	}

	h := sha256.New()
	h.Write([]byte(model))
	h.Write([]byte{0})
	h.Write([]byte(systemCtx))
	h.Write([]byte{0})
	h.Write([]byte(userPrompt))
	sum := h.Sum(nil)
	digest := hex.EncodeToString(sum[:4])

	// Deterministic simulated latency in [100ms, 300ms].
	totalTargetMs := 100 + int(sum[0])%201
	ttftTargetMs := totalTargetMs / 3
	streamTargetMs := totalTargetMs - ttftTargetMs

	start := time.Now()
	if err := sleepWithContext(ctx, time.Duration(ttftTargetMs)*time.Millisecond); err != nil {
		return CompletionResponse{}, err
	}
	ttftMs := int(time.Since(start).Milliseconds())

	if err := sleepWithContext(ctx, time.Duration(streamTargetMs)*time.Millisecond); err != nil {
		return CompletionResponse{}, err
	}
	latencyMs := int(time.Since(start).Milliseconds())
	if ttftMs < 0 {
		ttftMs = 0
	}
	if latencyMs < 0 {
		latencyMs = 0
	}
	if ttftMs > latencyMs {
		ttftMs = latencyMs
	}

	rawOutput := buildDeterministicMockOutput(userPrompt, systemCtx, digest)
	promptTokens := EstimateMessagesTokens(messages)
	completionTokens := EstimateTokens(rawOutput)
	costUSD := CalculateCostUSD(model, promptTokens, completionTokens)

	return CompletionResponse{
		RawOutput:        rawOutput,
		LatencyMs:        latencyMs,
		TTFTMs:           ttftMs,
		PromptTokens:     promptTokens,
		CompletionTokens: completionTokens,
		CostUSD:          costUSD,
		Model:            model,
	}, nil
}

func buildDeterministicMockOutput(userPrompt, systemCtx, digest string) string {
	promptSnippet := summarizeText(userPrompt, 120)
	if systemCtx != "" {
		ctxSnippet := summarizeText(systemCtx, 120)
		return fmt.Sprintf(
			"Based on the provided context (%s), here is the response to %q. [mock:%s]",
			ctxSnippet,
			promptSnippet,
			digest,
		)
	}
	return fmt.Sprintf(
		"Deterministic mock response for %q. [mock:%s]",
		promptSnippet,
		digest,
	)
}

func summarizeText(s string, maxRunes int) string {
	collapsed := strings.Join(strings.Fields(s), " ")
	runes := []rune(collapsed)
	if len(runes) <= maxRunes {
		return collapsed
	}
	return string(runes[:maxRunes]) + "..."
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
