package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
)

var errStreamDone = errors.New("stream done")

// upstreamStreamError carries an error object that arrived inside a 200 SSE
// stream (many relays report failures as {"error": {...}} chunks).
type upstreamStreamError struct {
	Raw json.RawMessage
}

func (e *upstreamStreamError) Error() string {
	return "upstream stream error: " + string(e.Raw)
}

type toolCallAcc struct {
	index int
	id    string
	typ   string
	name  string
	args  strings.Builder
}

type choiceAcc struct {
	index            int
	role             string
	content          strings.Builder
	reasoningContent strings.Builder
	reasoning        strings.Builder
	toolCalls        map[int]*toolCallAcc
	finishReason     string
}

type sseEvent struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	Model   string `json:"model"`
	Choices []struct {
		Index        int            `json:"index"`
		Delta        map[string]any `json:"delta"`
		FinishReason *string        `json:"finish_reason"`
	} `json:"choices"`
	Usage             map[string]any  `json:"usage"`
	Error             json.RawMessage `json:"error"`
	SystemFingerprint string          `json:"system_fingerprint"`
}

type streamAccumulator struct {
	id                string
	model             string
	created           int64
	systemFingerprint string
	choices           map[int]*choiceAcc
	usage             map[string]any
	chunks            int
	sawData           bool
}

func newStreamAccumulator() *streamAccumulator {
	return &streamAccumulator{choices: map[int]*choiceAcc{}}
}

func (a *streamAccumulator) Chunks() int { return a.chunks }

func (a *streamAccumulator) PromptTokens() any {
	if a.usage == nil {
		return nil
	}
	return a.usage["prompt_tokens"]
}

func (a *streamAccumulator) CompletionTokens() any {
	if a.usage == nil {
		return nil
	}
	return a.usage["completion_tokens"]
}

// Consume reads SSE lines from an upstream /chat/completions stream.
func (a *streamAccumulator) Consume(r io.Reader) error {
	br := bufio.NewReaderSize(r, 64*1024)
	for {
		line, err := br.ReadString('\n')
		if len(line) > 0 {
			if perr := a.consumeLine(strings.TrimRight(line, "\r\n")); perr != nil {
				if errors.Is(perr, errStreamDone) {
					if !a.sawData {
						return errors.New("upstream returned an empty stream")
					}
					return nil
				}
				return perr
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
	}
	if !a.sawData {
		return errors.New("upstream returned an empty stream")
	}
	return nil
}

func (a *streamAccumulator) consumeLine(line string) error {
	line = strings.TrimSpace(line)
	if line == "" || strings.HasPrefix(line, ":") {
		return nil
	}
	if !strings.HasPrefix(line, "data:") {
		return nil // event:, id:, retry: — not needed
	}
	payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
	if payload == "" {
		return nil
	}
	if payload == "[DONE]" {
		return errStreamDone
	}
	var ev sseEvent
	if err := json.Unmarshal([]byte(payload), &ev); err != nil {
		// Not a JSON chunk (keep-alive text etc.) — ignore.
		return nil
	}
	if len(ev.Error) > 0 && string(ev.Error) != "null" {
		return &upstreamStreamError{Raw: ev.Error}
	}
	a.sawData = true
	a.chunks++
	if ev.ID != "" {
		a.id = ev.ID
	}
	if ev.Model != "" {
		a.model = ev.Model
	}
	if ev.Created != 0 {
		a.created = ev.Created
	}
	if ev.SystemFingerprint != "" {
		a.systemFingerprint = ev.SystemFingerprint
	}
	if len(ev.Usage) > 0 {
		if a.usage == nil {
			a.usage = map[string]any{}
		}
		for k, v := range ev.Usage {
			a.usage[k] = v
		}
	}
	for _, c := range ev.Choices {
		ch := a.choice(c.Index)
		mergeDelta(ch, c.Delta)
		if c.FinishReason != nil && *c.FinishReason != "" {
			ch.finishReason = *c.FinishReason
		}
	}
	return nil
}

func (a *streamAccumulator) choice(index int) *choiceAcc {
	ch, ok := a.choices[index]
	if !ok {
		ch = &choiceAcc{index: index, toolCalls: map[int]*toolCallAcc{}}
		a.choices[index] = ch
	}
	return ch
}

func mergeDelta(ch *choiceAcc, delta map[string]any) {
	if len(delta) == 0 {
		return
	}
	if s, ok := delta["role"].(string); ok && s != "" {
		ch.role = s
	}
	if s, ok := delta["content"].(string); ok {
		ch.content.WriteString(s)
	}
	if s, ok := delta["reasoning_content"].(string); ok {
		ch.reasoningContent.WriteString(s)
	}
	if s, ok := delta["reasoning"].(string); ok {
		ch.reasoning.WriteString(s)
	}
	tcs, ok := delta["tool_calls"].([]any)
	if !ok {
		return
	}
	for pos, raw := range tcs {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		idx := pos
		if f, ok := item["index"].(float64); ok {
			idx = int(f)
		}
		tc, ok := ch.toolCalls[idx]
		if !ok {
			tc = &toolCallAcc{index: idx}
			ch.toolCalls[idx] = tc
		}
		if s, ok := item["id"].(string); ok && s != "" {
			tc.id = s
		}
		if s, ok := item["type"].(string); ok && s != "" {
			tc.typ = s
		}
		if fn, ok := item["function"].(map[string]any); ok {
			if s, ok := fn["name"].(string); ok && s != "" && tc.name == "" {
				// OpenAI sends the name whole in the first delta; first non-empty wins.
				tc.name = s
			}
			if s, ok := fn["arguments"].(string); ok {
				tc.args.WriteString(s)
			}
		}
	}
}

// Result builds the non-streaming chat.completion object.
func (a *streamAccumulator) Result() map[string]any {
	indices := make([]int, 0, len(a.choices))
	for i := range a.choices {
		indices = append(indices, i)
	}
	sort.Ints(indices)

	choices := make([]any, 0, len(indices))
	for _, i := range indices {
		ch := a.choices[i]
		role := ch.role
		if role == "" {
			role = "assistant"
		}
		msg := map[string]any{
			"role":    role,
			"content": ch.content.String(),
		}
		if s := ch.reasoningContent.String(); s != "" {
			msg["reasoning_content"] = s
		}
		if s := ch.reasoning.String(); s != "" {
			msg["reasoning"] = s
		}
		if len(ch.toolCalls) > 0 {
			tcIndices := make([]int, 0, len(ch.toolCalls))
			for ti := range ch.toolCalls {
				tcIndices = append(tcIndices, ti)
			}
			sort.Ints(tcIndices)
			list := make([]any, 0, len(tcIndices))
			for _, ti := range tcIndices {
				tc := ch.toolCalls[ti]
				typ := tc.typ
				if typ == "" {
					typ = "function"
				}
				entry := map[string]any{
					"type": typ,
					"function": map[string]any{
						"name":      tc.name,
						"arguments": tc.args.String(),
					},
				}
				if tc.id != "" {
					entry["id"] = tc.id
				}
				list = append(list, entry)
			}
			msg["tool_calls"] = list
		}
		finish := ch.finishReason
		if finish == "" {
			if len(ch.toolCalls) > 0 {
				finish = "tool_calls"
			} else {
				finish = "stop"
			}
		}
		choices = append(choices, map[string]any{
			"index":         ch.index,
			"message":       msg,
			"finish_reason": finish,
		})
	}

	id := a.id
	if id == "" {
		id = fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano())
	}
	created := a.created
	if created == 0 {
		created = time.Now().Unix()
	}
	out := map[string]any{
		"id":      id,
		"object":  "chat.completion",
		"created": created,
		"model":   a.model,
		"choices": choices,
	}
	if a.usage != nil {
		out["usage"] = a.usage
	}
	if a.systemFingerprint != "" {
		out["system_fingerprint"] = a.systemFingerprint
	}
	return out
}
