package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"trae2api-web/internal/auth"
	"trae2api-web/internal/pool"
	"trae2api-web/internal/upstream"
)

func TestAgentV3FallbackOn403Code4011AndHold(t *testing.T) {
	var chatHits, v3Hits int32
	var gotV3Model string
	chatSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&chatHits, 1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"code":4011,"message":"access_rejected [U002]"}`))
	}))
	defer chatSrv.Close()

	v3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&v3Hits, 1)
		raw, _ := io.ReadAll(r.Body)
		plain, err := upstream.UnsealV3(string(raw), r.Header.Get("X-Request-Pin"), r.Header.Get("X-Requested-At"))
		if err != nil {
			t.Errorf("failed to unseal v3 body: %v", err)
			w.WriteHeader(400)
			return
		}
		var m map[string]any
		_ = json.Unmarshal(plain, &m)
		gotV3Model, _ = m["config_name"].(string)

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "event: output\ndata: {\"response\":\"ok from v3\"}\n\n")
		fmt.Fprint(w, "event: token_usage\ndata: {\"prompt_tokens\":12,\"completion_tokens\":4,\"total_tokens\":16}\n\n")
		fmt.Fprint(w, "event: turn_completion\ndata: {\"finish_reason\":\"end_turn\"}\n\n")
		w.(http.Flusher).Flush()
	}))
	defer v3Srv.Close()

	up := upstream.New()
	up.AgentHost = chatSrv.URL
	up.V3Host = v3Srv.URL
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at1", DeviceID: "123456789012345", ExpiresAt: 9999999999})
	p.SetCredits("u1", 100)
	h := NewHandler(Config{Pool: p, Upstream: up, AgentV3Mode: "auto"})

	// 1st request: hits llm_utils_chat -> 403/4011 -> falls back to create_agent_task.
	// qwen3.8-max has no base "qwen3.8" in catalog, so its -max suffix must be preserved.
	req1 := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"qwen3.8-max","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, req1)
	if !strings.Contains(rec1.Body.String(), `"content":"ok from v3"`) {
		t.Fatalf("expected v3 fallback reply, got: %s", rec1.Body.String())
	}
	if gotV3Model != "qwen3.8-max" {
		t.Fatalf("expected standalone qwen3.8-max preserved, got %q", gotV3Model)
	}
	if st, _ := p.Status("u1"); st.Cooling {
		t.Fatalf("account must NOT be cooled when v3 fallback succeeds: %+v", st)
	}
	if chatHits != 1 || v3Hits != 1 {
		t.Fatalf("1st req hits chat=%d v3=%d want 1/1", chatHits, v3Hits)
	}

	// 2nd request: non-streaming within 1h v3Hold goes directly to create_agent_task.
	req2 := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":false,"messages":[{"role":"user","content":"hi again"}]}`))
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), "ok from v3") {
		t.Fatalf("2nd req failed code=%d body=%s", rec2.Code, rec2.Body.String())
	}
	if chatHits != 1 || v3Hits != 2 {
		t.Fatalf("2nd req should bypass llm_utils_chat via v3Hold: chat=%d v3=%d want 1/2", chatHits, v3Hits)
	}
}

func TestAgentV3AlwaysAndOffModes(t *testing.T) {
	var chatHits, v3Hits int32
	chatSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&chatHits, 1)
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"code":4011,"message":"access_rejected [U002]"}`))
	}))
	defer chatSrv.Close()
	v3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&v3Hits, 1)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: output\ndata: {\"response\":\"always v3\"}\n\n")
		fmt.Fprint(w, "event: turn_completion\ndata: {\"finish_reason\":\"stop\"}\n\n")
	}))
	defer v3Srv.Close()

	// always mode
	up := upstream.New()
	up.AgentHost = chatSrv.URL
	up.V3Host = v3Srv.URL
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	p.SetCredits("u1", 100)
	h := NewHandler(Config{Pool: p, Upstream: up, AgentV3Mode: "always"})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":false,"messages":[{"role":"user","content":"hi"}]}`)))
	if rec.Code != 200 || chatHits != 0 || v3Hits != 1 {
		t.Fatalf("always mode code=%d chat=%d v3=%d body=%s", rec.Code, chatHits, v3Hits, rec.Body.String())
	}

	// off mode: cools account on 403/4011 and never calls v3
	p2 := pool.New("")
	p2.Add(&auth.Auth{UID: "u2", AccessToken: "at2", ExpiresAt: 9999999999})
	p2.SetCredits("u2", 100)
	hOff := NewHandler(Config{Pool: p2, Upstream: up, AgentV3Mode: "off"})
	recOff := httptest.NewRecorder()
	hOff.ServeHTTP(recOff, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":false,"messages":[{"role":"user","content":"hi"}]}`)))
	if st, _ := p2.Status("u2"); !st.Cooling {
		t.Fatalf("off mode should cool account on 4011, got %+v", st)
	}
	if v3Hits != 1 {
		t.Fatalf("off mode must not call v3, v3Hits=%d", v3Hits)
	}
}

func TestVersionReturnedInSessionAndStatus(t *testing.T) {
	h := NewHandler(Config{Pool: pool.New(""), Upstream: upstream.New()})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/admin/session", nil))
	if !strings.Contains(rec.Body.String(), `"version":"`+Version+`"`) {
		t.Fatalf("/admin/session missing version: %s", rec.Body.String())
	}
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest("GET", "/status", nil))
	if !strings.Contains(rec2.Body.String(), `"version":"`+Version+`"`) {
		t.Fatalf("/status missing version: %s", rec2.Body.String())
	}
}
