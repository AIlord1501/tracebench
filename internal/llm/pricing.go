package llm

import (
	"math"
	"sort"
	"strings"
	"unicode/utf8"
)

// ModelPricing defines token pricing in USD per 1,000,000 tokens.
type ModelPricing struct {
	InputPer1M  float64
	OutputPer1M float64
}

type pricingEntry struct {
	prefix  string
	pricing ModelPricing
}

// pricingTable holds model pricing entries sorted at init time by descending
// prefix length so longest-prefix lookup is always deterministic (for example,
// "gpt-4o-mini-2024-07-18" always matches "gpt-4o-mini" before "gpt-4o").
var pricingTable = []pricingEntry{
	// OpenAI
	{prefix: "gpt-4o-mini", pricing: ModelPricing{InputPer1M: 0.15, OutputPer1M: 0.60}},
	{prefix: "gpt-4o", pricing: ModelPricing{InputPer1M: 2.50, OutputPer1M: 10.00}},
	{prefix: "gpt-4.1-mini", pricing: ModelPricing{InputPer1M: 0.40, OutputPer1M: 1.60}},
	{prefix: "gpt-4.1-nano", pricing: ModelPricing{InputPer1M: 0.10, OutputPer1M: 0.40}},
	{prefix: "gpt-4.1", pricing: ModelPricing{InputPer1M: 2.00, OutputPer1M: 8.00}},
	{prefix: "gpt-3.5-turbo", pricing: ModelPricing{InputPer1M: 0.50, OutputPer1M: 1.50}},
	{prefix: "o3-mini", pricing: ModelPricing{InputPer1M: 1.10, OutputPer1M: 4.40}},
	{prefix: "o3", pricing: ModelPricing{InputPer1M: 2.00, OutputPer1M: 8.00}},

	// Google Gemini (OpenAI-compatible endpoint)
	{prefix: "gemini-2.5-flash-lite", pricing: ModelPricing{InputPer1M: 0.10, OutputPer1M: 0.40}},
	{prefix: "gemini-2.5-flash", pricing: ModelPricing{InputPer1M: 0.30, OutputPer1M: 2.50}},
	{prefix: "gemini-2.5-pro", pricing: ModelPricing{InputPer1M: 1.25, OutputPer1M: 10.00}},
	{prefix: "gemini-2.0-flash", pricing: ModelPricing{InputPer1M: 0.10, OutputPer1M: 0.40}},

	// Groq (OpenAI-compatible endpoint)
	{prefix: "llama-3.3-70b-versatile", pricing: ModelPricing{InputPer1M: 0.59, OutputPer1M: 0.79}},
	{prefix: "llama-3.1-8b-instant", pricing: ModelPricing{InputPer1M: 0.05, OutputPer1M: 0.08}},

	// Anthropic (if routed via OpenAI-compatible proxy)
	{prefix: "claude-3-5-sonnet", pricing: ModelPricing{InputPer1M: 3.00, OutputPer1M: 15.00}},
	{prefix: "claude-3-5-haiku", pricing: ModelPricing{InputPer1M: 0.80, OutputPer1M: 4.00}},

	// Local Ollama & offline mock models ($0.00)
	{prefix: "mock-model", pricing: ModelPricing{InputPer1M: 0, OutputPer1M: 0}},
	{prefix: "llama3.2", pricing: ModelPricing{InputPer1M: 0, OutputPer1M: 0}},
	{prefix: "llama3.1", pricing: ModelPricing{InputPer1M: 0, OutputPer1M: 0}},
	{prefix: "llama3", pricing: ModelPricing{InputPer1M: 0, OutputPer1M: 0}},
	{prefix: "mistral", pricing: ModelPricing{InputPer1M: 0, OutputPer1M: 0}},
	{prefix: "qwen", pricing: ModelPricing{InputPer1M: 0, OutputPer1M: 0}},
	{prefix: "gemma", pricing: ModelPricing{InputPer1M: 0, OutputPer1M: 0}},
	{prefix: "phi", pricing: ModelPricing{InputPer1M: 0, OutputPer1M: 0}},
	{prefix: "deepseek", pricing: ModelPricing{InputPer1M: 0, OutputPer1M: 0}},
	{prefix: "codellama", pricing: ModelPricing{InputPer1M: 0, OutputPer1M: 0}},
}

func init() {
	sort.SliceStable(pricingTable, func(i, j int) bool {
		if len(pricingTable[i].prefix) != len(pricingTable[j].prefix) {
			return len(pricingTable[i].prefix) > len(pricingTable[j].prefix)
		}
		return pricingTable[i].prefix < pricingTable[j].prefix
	})
}

func normalizeModelName(model string) string {
	norm := strings.ToLower(strings.TrimSpace(model))
	if idx := strings.LastIndexByte(norm, '/'); idx >= 0 && idx < len(norm)-1 {
		norm = norm[idx+1:]
	}
	return norm
}

// LookupPricing finds the USD-per-1M-tokens rate for model using normalized exact
// match followed by deterministic longest-prefix match on '-' or ':' boundaries.
func LookupPricing(model string) (ModelPricing, bool) {
	norm := normalizeModelName(model)
	if norm == "" {
		return ModelPricing{}, false
	}
	for _, entry := range pricingTable {
		if norm == entry.prefix {
			return entry.pricing, true
		}
	}
	for _, entry := range pricingTable {
		if strings.HasPrefix(norm, entry.prefix) {
			next := norm[len(entry.prefix)]
			if next == '-' || next == ':' {
				return entry.pricing, true
			}
		}
	}
	return ModelPricing{}, false
}

// EstimateTokens estimates token count using ~4 runes per token (ceiling).
// Empty text returns 0.
func EstimateTokens(text string) int {
	n := utf8.RuneCountInString(text)
	if n == 0 {
		return 0
	}
	return (n + 3) / 4
}

// EstimateMessagesTokens estimates prompt tokens across all message contents
// using ~4 runes per token (ceiling).
func EstimateMessagesTokens(messages []Message) int {
	totalRunes := 0
	for _, m := range messages {
		totalRunes += utf8.RuneCountInString(m.Content)
	}
	if totalRunes == 0 {
		return 0
	}
	return (totalRunes + 3) / 4
}

// CalculateCostUSD computes request cost in USD rounded to 8 decimal places
// (matching PostgreSQL NUMERIC(12, 8)). Unknown and local models return 0.0.
func CalculateCostUSD(model string, promptTokens, completionTokens int) float64 {
	if promptTokens < 0 {
		promptTokens = 0
	}
	if completionTokens < 0 {
		completionTokens = 0
	}
	pricing, ok := LookupPricing(model)
	if !ok {
		return 0
	}
	raw := (float64(promptTokens)*pricing.InputPer1M + float64(completionTokens)*pricing.OutputPer1M) / 1_000_000.0
	return math.Round(raw*1e8) / 1e8
}
