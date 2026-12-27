// openai-stream-bridge: an OpenAI-compatible gateway that turns a streaming
// upstream into a single non-streaming response for clients that cannot (or
// should not) use SSE.
//
// Motivation: relays behind Cloudflare cut long non-streaming requests when
// the origin takes too long to reply; asking the upstream with stream=true
// lets bytes flow immediately, then the bridge assembles the complete
// chat.completion JSON and returns it once.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const version = "v1.0.0"

type config struct {
	Listen     string
	Upstream   string
	Timeout    time.Duration
	Verbose    bool
	NoUsageOpt bool
}

type gateway struct {
	cfg      config
	upstream *url.URL
	client   *http.Client
}

var hopByHop = map[string]bool{
	"connection":          true,
	"keep-alive":          true,
	"proxy-authenticate":  true,
	"proxy-authorization": true,
	"proxy-connection":    true,
	"te":                  true,
	"trailer":             true,
	"transfer-encoding":   true,
	"upgrade":             true,
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return def
}

func envBool(key string, def bool) bool {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return def
}

func main() {
	var cfg config
	flag.StringVar(&cfg.Listen, "listen", envOr("LISTEN", "0.0.0.0:8099"), "listen address (e.g. 0.0.0.0:8099)")
	flag.StringVar(&cfg.Upstream, "upstream", envOr("UPSTREAM_BASE", ""), "upstream base URL (e.g. https://relay.example.com)")
	flag.DurationVar(&cfg.Timeout, "timeout", envDuration("UPSTREAM_TIMEOUT", 15*time.Minute), "max duration of one upstream request")
	flag.BoolVar(&cfg.Verbose, "verbose", envBool("VERBOSE", false), "verbose logging")
	flag.BoolVar(&cfg.NoUsageOpt, "no-usage-opt", envBool("NO_USAGE_OPT", false), "do not force stream_options.include_usage=true")
	flag.Parse()

	if cfg.Upstream == "" {
		fmt.Fprintln(os.Stderr, "error: -upstream (or UPSTREAM_BASE) is required, e.g. https://relay.example.com")
		os.Exit(2)
	}
	up, err := parseUpstream(cfg.Upstream)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(2)
	}

	g := &gateway{
		cfg:      cfg,
		upstream: up,
		client: &http.Client{
			Transport: &http.Transport{
				Proxy: http.ProxyFromEnvironment,
				DialContext: (&net.Dialer{
					Timeout:   15 * time.Second,
					KeepAlive: 30 * time.Second,
				}).DialContext,
				ForceAttemptHTTP2:     true,
				MaxIdleConns:          32,
				IdleConnTimeout:       90 * time.Second,
				TLSHandshakeTimeout:   15 * time.Second,
				ExpectContinueTimeout: time.Second,
				ResponseHeaderTimeout: 120 * time.Second,
			},
		},
	}

	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           g,
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	log.Printf("openai-stream-bridge %s listening on %s -> %s", version, cfg.Listen, cfg.Upstream)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("server error: %v", err)
	}
}

func parseUpstream(raw string) (*url.URL, error) {
	up, err := url.Parse(raw)
	if err != nil || (up.Scheme != "http" && up.Scheme != "https") || up.Host == "" {
		return nil, fmt.Errorf("invalid upstream URL %q", raw)
	}
	return up, nil
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true,"version":"`+version+`"}`)
		return
	}
	if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/chat/completions") {
		g.handleChat(w, r)
		return
	}
	g.passThrough(w, r)
}

// upstreamURL joins the configured base URL with the incoming request path.
func (g *gateway) upstreamURL(reqPath, rawQuery string) string {
	base := *g.upstream
	basePath := strings.TrimRight(base.Path, "/")
	p := reqPath
	if basePath != "" && p != basePath && !strings.HasPrefix(p, basePath+"/") {
		p = basePath + "/" + strings.TrimLeft(p, "/")
	}
	base.Path = p
	base.RawQuery = rawQuery
	return base.String()
}

func (g *gateway) newUpstreamRequest(ctx context.Context, method, path, rawQuery string, in http.Header, body []byte) (*http.Request, error) {
	var rd io.Reader
	if body != nil {
		rd = strings.NewReader(string(body))
	}
	req, err := http.NewRequestWithContext(ctx, method, g.upstreamURL(path, rawQuery), rd)
	if err != nil {
		return nil, err
	}
	for k, vv := range in {
		lk := strings.ToLower(k)
		if hopByHop[lk] || lk == "host" || lk == "content-length" || lk == "accept-encoding" {
			continue
		}
		for _, v := range vv {
			req.Header.Add(k, v)
		}
	}
	req.Host = g.upstream.Host
	return req, nil
}

func writeErrorJSON(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"message": message,
			"type":    "bridge_error",
		},
	})
}

func copyResponseHeaders(dst, src http.Header) {
	for k, vv := range src {
		if hopByHop[strings.ToLower(k)] || strings.EqualFold(k, "content-length") {
			continue
		}
		for _, v := range vv {
			dst.Add(k, v)
		}
	}
}

// handleChat handles /chat/completions: requests with stream=true are passed
// through untouched; everything else is sent upstream as a stream, assembled
// and returned as one chat.completion JSON object.
func (g *gateway) handleChat(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	raw, err := io.ReadAll(io.LimitReader(r.Body, 32<<20))
	if err != nil {
		writeErrorJSON(w, http.StatusBadRequest, "cannot read request body: "+err.Error())
		return
	}
	_ = r.Body.Close()

	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, "request body is not valid JSON: "+err.Error())
		return
	}
	if stream, _ := body["stream"].(bool); stream {
		g.proxyRaw(w, r, raw)
		return
	}

	// Force streaming upstream.
	body["stream"] = true
	if !g.cfg.NoUsageOpt {
		opts, _ := body["stream_options"].(map[string]any)
		if opts == nil {
			opts = map[string]any{}
		}
		opts["include_usage"] = true
		body["stream_options"] = opts
	}
	payload, err := json.Marshal(body)
	if err != nil {
		writeErrorJSON(w, http.StatusInternalServerError, "cannot encode upstream request: "+err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), g.cfg.Timeout)
	defer cancel()
	upReq, err := g.newUpstreamRequest(ctx, http.MethodPost, r.URL.Path, r.URL.RawQuery, r.Header, payload)
	if err != nil {
		writeErrorJSON(w, http.StatusBadGateway, "cannot build upstream request: "+err.Error())
		return
	}
	upReq.Header.Set("Content-Type", "application/json")
	upReq.Header.Set("Accept", "text/event-stream")

	resp, err := g.client.Do(upReq)
	if err != nil {
		writeErrorJSON(w, http.StatusBadGateway, "upstream request failed: "+err.Error())
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// Upstream error: pass the body/status as-is (bounded).
		copyResponseHeaders(w.Header(), resp.Header)
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, io.LimitReader(resp.Body, 4<<20))
		log.Printf("chat error passthrough status=%d elapsed=%s", resp.StatusCode, time.Since(start))
		return
	}

	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if !strings.Contains(ct, "text/event-stream") && !strings.Contains(ct, "octet-stream") {
		// Upstream ignored stream=true and returned a plain JSON response.
		copyResponseHeaders(w.Header(), resp.Header)
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, io.LimitReader(resp.Body, 32<<20))
		if g.cfg.Verbose {
			log.Printf("chat upstream returned non-SSE passthrough content-type=%q", ct)
		}
		return
	}

	acc := newStreamAccumulator()
	if err := acc.Consume(resp.Body); err != nil {
		var se *upstreamStreamError
		if errors.As(err, &se) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadGateway)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": se.Raw})
			log.Printf("chat upstream stream error: %s", se.Error())
			return
		}
		writeErrorJSON(w, http.StatusBadGateway, "reading upstream stream failed: "+err.Error())
		log.Printf("chat stream read error: %v", err)
		return
	}

	result := acc.Result()
	out, err := json.Marshal(result)
	if err != nil {
		writeErrorJSON(w, http.StatusInternalServerError, "cannot encode response: "+err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out)

	finish := ""
	if choices, ok := result["choices"].([]any); ok && len(choices) > 0 {
		if c0, ok := choices[0].(map[string]any); ok {
			finish, _ = c0["finish_reason"].(string)
		}
	}
	log.Printf("chat aggregated chunks=%d finish=%s prompt_tokens=%v completion_tokens=%v elapsed=%s bytes=%d",
		acc.Chunks(), finish, acc.PromptTokens(), acc.CompletionTokens(), time.Since(start), len(out))
}

// proxyRaw forwards the request body untouched and streams the response back
// (used for stream=true pass-through).
func (g *gateway) proxyRaw(w http.ResponseWriter, r *http.Request, raw []byte) {
	g.forward(w, r, raw)
}

// passThrough forwards any non-chat request untouched.
func (g *gateway) passThrough(w http.ResponseWriter, r *http.Request) {
	var raw []byte
	if r.Body != nil {
		raw, _ = io.ReadAll(io.LimitReader(r.Body, 32<<20))
		_ = r.Body.Close()
	}
	g.forward(w, r, raw)
}

func (g *gateway) forward(w http.ResponseWriter, r *http.Request, raw []byte) {
	ctx, cancel := context.WithTimeout(r.Context(), g.cfg.Timeout)
	defer cancel()
	var body []byte
	if len(raw) > 0 {
		body = raw
	}
	upReq, err := g.newUpstreamRequest(ctx, r.Method, r.URL.Path, r.URL.RawQuery, r.Header, body)
	if err != nil {
		writeErrorJSON(w, http.StatusBadGateway, "cannot build upstream request: "+err.Error())
		return
	}
	if len(body) > 0 {
		upReq.Header.Set("Content-Length", strconv.Itoa(len(body)))
	}
	resp, err := g.client.Do(upReq)
	if err != nil {
		writeErrorJSON(w, http.StatusBadGateway, "upstream request failed: "+err.Error())
		return
	}
	defer resp.Body.Close()
	copyResponseHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 32*1024)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if rerr != nil {
			return
		}
	}
}
