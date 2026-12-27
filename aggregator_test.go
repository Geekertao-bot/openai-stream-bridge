package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func sseLines(lines ...string) string {
	return strings.Join(lines, "\n\n") + "\n\n"
}

func TestAggregateContentReasoningUsage(t *testing.T) {
	stream := sseLines(
		`data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1700000000,"model":"deepseek-flash","choices":[{"index":0,"delta":{"role":"assistant","reasoning_content":"think "},"finish_reason":null}]}`,
		`data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1700000000,"model":"deepseek-flash","choices":[{"index":0,"delta":{"reasoning_content":"hard"},"finish_reason":null}]}`,
		`data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1700000000,"model":"deepseek-flash","choices":[{"index":0,"delta":{"content":"Hel"},"finish_reason":null}]}`,
		`data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1700000000,"model":"deepseek-flash","choices":[{"index":0,"delta":{"content":"lo"},"finish_reason":null}]}`,
		`data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1700000000,"model":"deepseek-flash","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`,
		`data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1700000000,"model":"deepseek-flash","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`,
		`data: [DONE]`,
	)
	acc := newStreamAccumulator()
	if err := acc.Consume(strings.NewReader(stream)); err != nil {
		t.Fatalf("Consume: %v", err)
	}
	res := acc.Result()
	if res["object"] != "chat.completion" || res["id"] != "chatcmpl-1" || res["model"] != "deepseek-flash" {
		t.Fatalf("unexpected envelope: %#v", res)
	}
	choices := res["choices"].([]any)
	if len(choices) != 1 {
		t.Fatalf("choices len = %d", len(choices))
	}
	c0 := choices[0].(map[string]any)
	if c0["finish_reason"] != "stop" {
		t.Fatalf("finish_reason = %v", c0["finish_reason"])
	}
	msg := c0["message"].(map[string]any)
	if msg["content"] != "Hello" || msg["reasoning_content"] != "think hard" || msg["role"] != "assistant" {
		t.Fatalf("message = %#v", msg)
	}
	usage := res["usage"].(map[string]any)
	if usage["total_tokens"].(float64) != 15 {
		t.Fatalf("usage = %#v", usage)
	}
	if acc.Chunks() != 6 {
		t.Fatalf("chunks = %d", acc.Chunks())
	}
}

func TestAggregateToolCalls(t *testing.T) {
	stream := sseLines(
		`data: {"id":"chatcmpl-2","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"get_weather","arguments":""}}]},"finish_reason":null}]}`,
		`data: {"id":"chatcmpl-2","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"city\":"}}]},"finish_reason":null}]}`,
		`data: {"id":"chatcmpl-2","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"北京\"}"}},{"index":1,"id":"call_2","type":"function","function":{"name":"get_time","arguments":""}}]},"finish_reason":null}]}`,
		`data: {"id":"chatcmpl-2","choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"function":{"arguments":"{}"}}]},"finish_reason":null}]}`,
		`data: {"id":"chatcmpl-2","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
		`data: [DONE]`,
	)
	acc := newStreamAccumulator()
	if err := acc.Consume(strings.NewReader(stream)); err != nil {
		t.Fatalf("Consume: %v", err)
	}
	res := acc.Result()
	c0 := res["choices"].([]any)[0].(map[string]any)
	if c0["finish_reason"] != "tool_calls" {
		t.Fatalf("finish_reason = %v", c0["finish_reason"])
	}
	msg := c0["message"].(map[string]any)
	tcs := msg["tool_calls"].([]any)
	if len(tcs) != 2 {
		t.Fatalf("tool_calls len = %d", len(tcs))
	}
	tc0 := tcs[0].(map[string]any)
	fn0 := tc0["function"].(map[string]any)
	if tc0["id"] != "call_1" || fn0["name"] != "get_weather" || fn0["arguments"] != `{"city":"北京"}` {
		t.Fatalf("tc0 = %#v", tc0)
	}
	tc1 := tcs[1].(map[string]any)
	fn1 := tc1["function"].(map[string]any)
	if fn1["name"] != "get_time" || fn1["arguments"] != "{}" {
		t.Fatalf("tc1 = %#v", tc1)
	}
}

func TestUpstreamErrorChunk(t *testing.T) {
	stream := `data: {"error":{"message":"rate limit","type":"rate_limit_error"}}` + "\n\n"
	acc := newStreamAccumulator()
	err := acc.Consume(strings.NewReader(stream))
	if err == nil || !strings.Contains(err.Error(), "rate limit") {
		t.Fatalf("expected upstream error, got %v", err)
	}
}

func TestEmptyStreamIsError(t *testing.T) {
	acc := newStreamAccumulator()
	if err := acc.Consume(strings.NewReader("data: [DONE]\n\n")); err == nil {
		t.Fatal("expected error for empty stream")
	}
}

func newBridgeForTest(t *testing.T, upstreamURL string) *httptest.Server {
	t.Helper()
	up, err := parseUpstream(upstreamURL)
	if err != nil {
		t.Fatalf("parseUpstream: %v", err)
	}
	g := &gateway{
		cfg:      config{Upstream: upstreamURL, Timeout: 10 * time.Second},
		upstream: up,
		client:   &http.Client{},
	}
	return httptest.NewServer(g)
}

func TestNonStreamClientGetsAggregatedJSON(t *testing.T) {
	var gotBody map[string]any
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			t.Errorf("upstream path = %q", r.URL.Path)
		}
		raw, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(raw, &gotBody); err != nil {
			t.Errorf("upstream body: %v", err)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseLines(
			`data: {"id":"chatcmpl-3","created":1700000001,"model":"deepseek-flash","choices":[{"index":0,"delta":{"role":"assistant","content":"Hi"},"finish_reason":null}]}`,
			`data: {"id":"chatcmpl-3","created":1700000001,"model":"deepseek-flash","choices":[{"index":0,"delta":{"content":"!"},"finish_reason":"stop"}]}`,
			`data: {"id":"chatcmpl-3","choices":[],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`,
			`data: [DONE]`,
		))
	}))
	defer upstream.Close()

	bridge := newBridgeForTest(t, upstream.URL)
	defer bridge.Close()

	resp, err := http.Post(bridge.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"deepseek-flash","messages":[{"role":"user","content":"hi"}],"stream":false}`))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
		t.Fatalf("content-type = %q", resp.Header.Get("Content-Type"))
	}
	raw, _ := io.ReadAll(resp.Body)
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode: %v (%s)", err, raw)
	}
	msg := out["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)
	if msg["content"] != "Hi!" {
		t.Fatalf("content = %v", msg["content"])
	}
	if out["usage"].(map[string]any)["total_tokens"].(float64) != 5 {
		t.Fatalf("usage = %v", out["usage"])
	}
	if stream, _ := gotBody["stream"].(bool); !stream {
		t.Fatalf("upstream body stream = %v (want true)", gotBody["stream"])
	}
	opts, _ := gotBody["stream_options"].(map[string]any)
	if opts == nil || opts["include_usage"] != true {
		t.Fatalf("upstream stream_options = %v", gotBody["stream_options"])
	}
}

func TestStreamClientIsPassedThroughUntouched(t *testing.T) {
	clientBody := `{"model":"deepseek-flash","messages":[],"stream":true}`
	var gotRaw string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		gotRaw = string(raw)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer upstream.Close()
	bridge := newBridgeForTest(t, upstream.URL)
	defer bridge.Close()

	resp, err := http.Post(bridge.URL+"/v1/chat/completions", "application/json", strings.NewReader(clientBody))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(raw), `"content":"x"`) || !strings.Contains(resp.Header.Get("Content-Type"), "event-stream") {
		t.Fatalf("passthrough broken: ct=%q body=%q", resp.Header.Get("Content-Type"), raw)
	}
	if gotRaw != clientBody {
		t.Fatalf("upstream got modified body: %q", gotRaw)
	}
}

func TestHealthz(t *testing.T) {
	bridge := newBridgeForTest(t, "http://127.0.0.1:1")
	defer bridge.Close()
	resp, err := http.Get(bridge.URL + "/healthz")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || !strings.Contains(string(raw), `"ok":true`) {
		t.Fatalf("healthz: %d %s", resp.StatusCode, raw)
	}
}
