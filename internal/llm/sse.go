package llm

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"
)

const (
	// sseReadBufferSize sizes the bufio.Reader buffer for SSE parsing without imposing
	// bufio.Scanner's 64 KiB line limit.
	sseReadBufferSize = 64 * 1024
	// maxSSEResponseBytes caps total response body bytes read to guard worker memory.
	maxSSEResponseBytes = 32 << 20
)

type sseChunk struct {
	Model   string      `json:"model"`
	Choices []sseChoice `json:"choices"`
	Usage   *sseUsage   `json:"usage"`
	Error   *sseError   `json:"error"`
}

type sseChoice struct {
	Index        int      `json:"index"`
	Delta        sseDelta `json:"delta"`
	FinishReason *string  `json:"finish_reason"`
}

type sseDelta struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type sseUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

type sseError struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    any    `json:"code"`
}

func (e *sseError) CodeString() string {
	if e == nil || e.Code == nil {
		return ""
	}
	switch v := e.Code.(type) {
	case string:
		return v
	case float64:
		return fmt.Sprintf("%.0f", v)
	case json.Number:
		return v.String()
	default:
		return fmt.Sprint(v)
	}
}

type nonStreamingResponse struct {
	Model   string `json:"model"`
	Choices []struct {
		Index   int `json:"index"`
		Message struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
	Usage *sseUsage `json:"usage"`
	Error *sseError `json:"error"`
}

type parsedStreamResult struct {
	RawOutput     string
	TTFTMs        int
	GotFirstToken bool
	Model         string
	Usage         *sseUsage
}

// parseSSEStream incrementally parses a WHATWG/OpenAI text/event-stream body
// using bufio.Reader (supporting lines arbitrarily larger than 64 KiB, UTF-8 BOM,
// CRLF/LF/CR line endings, ':' comments, data: with or without leading space,
// [DONE], role-only chunks, empty choices usage chunks, and mid-stream errors).
func parseSSEStream(body io.Reader, start time.Time) (parsedStreamResult, error) {
	limited := io.LimitReader(body, maxSSEResponseBytes+1)
	reader := bufio.NewReaderSize(limited, sseReadBufferSize)

	var (
		out         strings.Builder
		result      parsedStreamResult
		dataBuf     strings.Builder
		bytesRead   int64
		lineNum     int
		sawAnyChunk bool
		sawDone     bool
	)

	processPayload := func(payload string) (stop bool, err error) {
		trimmed := strings.TrimSpace(payload)
		if trimmed == "" {
			return false, nil
		}
		if trimmed == "[DONE]" {
			sawDone = true
			return true, nil
		}

		var chunk sseChunk
		if err := json.Unmarshal([]byte(trimmed), &chunk); err != nil {
			return false, fmt.Errorf("decode sse chunk: %w", err)
		}
		sawAnyChunk = true

		if chunk.Error != nil {
			return false, classifyStreamError(chunk.Error)
		}
		if chunk.Model != "" {
			result.Model = chunk.Model
		}
		if len(chunk.Choices) > 0 {
			content := chunk.Choices[0].Delta.Content
			// Preserve space-only tokens (check byte length, never TrimSpace).
			if content != "" {
				if !result.GotFirstToken {
					ttft := int(time.Since(start).Milliseconds())
					if ttft < 0 {
						ttft = 0
					}
					result.TTFTMs = ttft
					result.GotFirstToken = true
				}
				out.WriteString(content)
			}
		}
		if chunk.Usage != nil {
			u := *chunk.Usage
			result.Usage = &u
		}
		return false, nil
	}

	for {
		line, nRead, eof, err := readSSELine(reader)
		bytesRead += int64(nRead)
		if bytesRead > maxSSEResponseBytes {
			return parsedStreamResult{}, fmt.Errorf("sse stream exceeded maximum size of %d bytes", maxSSEResponseBytes)
		}
		if err != nil {
			return parsedStreamResult{}, fmt.Errorf("read sse stream: %w", err)
		}

		if nRead > 0 {
			lineNum++
			if lineNum == 1 {
				line = strings.TrimPrefix(line, "\xEF\xBB\xBF")
			}

			switch {
			case line == "":
				// Blank line dispatches any buffered multi-line data payload.
				if dataBuf.Len() > 0 {
					stop, perr := processPayload(dataBuf.String())
					dataBuf.Reset()
					if perr != nil {
						return parsedStreamResult{}, perr
					}
					if stop {
						result.RawOutput = out.String()
						return result, nil
					}
				}
			case strings.HasPrefix(line, ":"):
				// SSE comment / proxy keep-alive — ignore without marking TTFT.
			case strings.HasPrefix(line, "data:"):
				payload := line[len("data:"):]
				// Per WHATWG SSE spec § 9.2, strip at most one leading U+0020 space.
				if strings.HasPrefix(payload, " ") {
					payload = payload[1:]
				}
				if dataBuf.Len() > 0 {
					dataBuf.WriteByte('\n')
				}
				dataBuf.WriteString(payload)

				// Dispatch immediately when a single-line payload is [DONE] or complete JSON
				// so TTFT is measured on the exact chunk line even if a proxy omits blank lines.
				candidate := strings.TrimSpace(dataBuf.String())
				if candidate == "[DONE]" || json.Valid([]byte(candidate)) {
					stop, perr := processPayload(candidate)
					dataBuf.Reset()
					if perr != nil {
						return parsedStreamResult{}, perr
					}
					if stop {
						result.RawOutput = out.String()
						return result, nil
					}
				}
			default:
				// Ignore event:, id:, retry:, or unknown SSE fields.
			}
		}

		if eof {
			if dataBuf.Len() > 0 {
				candidate := strings.TrimSpace(dataBuf.String())
				dataBuf.Reset()
				if candidate != "[DONE]" && !json.Valid([]byte(candidate)) {
					return parsedStreamResult{}, fmt.Errorf("truncated sse chunk at eof: %w", io.ErrUnexpectedEOF)
				}
				_, perr := processPayload(candidate)
				if perr != nil {
					return parsedStreamResult{}, perr
				}
			}
			if !sawDone && !sawAnyChunk {
				return parsedStreamResult{}, fmt.Errorf("empty sse stream without data or [DONE]: %w", io.ErrUnexpectedEOF)
			}
			result.RawOutput = out.String()
			return result, nil
		}
	}
}

// readSSELine reads a single line terminated by CRLF (\r\n), LF (\n), or CR (\r)
// without a 64 KiB token cap. Returns the line without its terminator, total bytes
// consumed, whether EOF was reached, and any non-EOF read error.
func readSSELine(r *bufio.Reader) (line string, bytesRead int, eof bool, err error) {
	var buf bytes.Buffer
	for {
		b, rerr := r.ReadByte()
		if rerr != nil {
			if rerr == io.EOF {
				return buf.String(), bytesRead, true, nil
			}
			return "", bytesRead, false, rerr
		}
		bytesRead++
		if b == '\n' {
			return buf.String(), bytesRead, false, nil
		}
		if b == '\r' {
			// Consume a following '\n' if CRLF; otherwise put it back for the next line.
			next, nerr := r.ReadByte()
			if nerr == nil {
				if next == '\n' {
					bytesRead++
				} else {
					_ = r.UnreadByte()
				}
			} else if nerr != io.EOF {
				return "", bytesRead, false, nerr
			}
			return buf.String(), bytesRead, false, nil
		}
		buf.WriteByte(b)
	}
}

// parseNonStreamingJSONFallback handles providers/proxies that ignore stream: true
// and return a standard application/json chat completion response (or 200 JSON error).
func parseNonStreamingJSONFallback(body io.Reader, start time.Time) (parsedStreamResult, error) {
	raw, err := io.ReadAll(io.LimitReader(body, maxSSEResponseBytes+1))
	if err != nil {
		return parsedStreamResult{}, fmt.Errorf("read json completion body: %w", err)
	}
	if int64(len(raw)) > maxSSEResponseBytes {
		return parsedStreamResult{}, fmt.Errorf("json completion exceeded maximum size of %d bytes", maxSSEResponseBytes)
	}

	var resp nonStreamingResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return parsedStreamResult{}, fmt.Errorf("decode non-streaming completion json: %w", err)
	}
	if resp.Error != nil {
		return parsedStreamResult{}, classifyStreamError(resp.Error)
	}

	latencyMs := int(time.Since(start).Milliseconds())
	if latencyMs < 0 {
		latencyMs = 0
	}

	var content string
	if len(resp.Choices) > 0 {
		content = resp.Choices[0].Message.Content
	}

	return parsedStreamResult{
		RawOutput:     content,
		TTFTMs:        latencyMs,
		GotFirstToken: content != "",
		Model:         resp.Model,
		Usage:         resp.Usage,
	}, nil
}
