package llm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
)

// Message represents a single OpenAI-compatible chat message.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// placeholderRegexp matches single-level {{key}}, {{ key }}, and {{.key}} tokens.
var placeholderRegexp = regexp.MustCompile(`\{\{([^{}]+)\}\}`)

// RenderPrompt replaces {{key}} placeholders in template using top-level fields
// from inputJSON in a single pass. Whitespace inside braces (e.g. {{ key }}) is
// trimmed, and a leading dot (e.g. {{.key}}) falls back to key when exact lookup
// misses (for Milestone 1 template compatibility). Unknown placeholders remain
// verbatim. Returns a permanent *ValidationError if inputJSON is invalid or not
// a JSON object.
func RenderPrompt(template string, inputJSON json.RawMessage) (string, error) {
	inputs, err := decodeJSONObject("input_json", inputJSON, false)
	if err != nil {
		return "", err
	}

	rendered := placeholderRegexp.ReplaceAllStringFunc(template, func(match string) string {
		inner := match[2 : len(match)-2]
		key := strings.TrimSpace(inner)
		if key == "" {
			return match
		}
		val, ok := inputs[key]
		if !ok && strings.HasPrefix(key, ".") {
			alt := strings.TrimSpace(key[1:])
			if alt != "" {
				val, ok = inputs[alt]
			}
		}
		if !ok {
			return match
		}
		return formatJSONValue(val)
	})

	return rendered, nil
}

// BuildMessages constructs the ordered chat message array. When referenceContext
// is non-nil and contains non-whitespace characters, it is prepended as a system
// message before the rendered user prompt.
func BuildMessages(renderedPrompt string, referenceContext *string) []Message {
	if referenceContext != nil && strings.TrimSpace(*referenceContext) != "" {
		return []Message{
			{Role: "system", Content: *referenceContext},
			{Role: "user", Content: renderedPrompt},
		}
	}
	return []Message{
		{Role: "user", Content: renderedPrompt},
	}
}

// decodeJSONObject parses raw JSON with UseNumber() to preserve exact integer and
// decimal formatting, enforcing that the root JSON value is an object.
func decodeJSONObject(fieldName string, raw json.RawMessage, allowEmptyOrNull bool) (map[string]any, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		if allowEmptyOrNull {
			return map[string]any{}, nil
		}
		return nil, &ValidationError{Message: fmt.Sprintf("%s must be a non-null JSON object", fieldName)}
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()

	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return nil, &ValidationError{Message: fmt.Sprintf("invalid %s: %v", fieldName, err)}
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, &ValidationError{Message: fmt.Sprintf("%s must contain a single JSON object", fieldName)}
	}

	obj, ok := decoded.(map[string]any)
	if !ok {
		return nil, &ValidationError{Message: fmt.Sprintf("%s must be a JSON object", fieldName)}
	}
	return obj, nil
}

func formatJSONValue(v any) string {
	switch val := v.(type) {
	case nil:
		return ""
	case string:
		return val
	case json.Number:
		return val.String()
	case bool:
		return strconv.FormatBool(val)
	default:
		b, err := json.Marshal(val)
		if err != nil {
			return fmt.Sprint(val)
		}
		return string(b)
	}
}
