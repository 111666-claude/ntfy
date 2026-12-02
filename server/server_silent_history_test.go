//go:build !nofirebase && !nowebpush

package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SherClockHolmes/webpush-go"
	"github.com/stretchr/testify/require"

	"heckel.io/ntfy/v2/model"
	"heckel.io/ntfy/v2/user"
	"heckel.io/ntfy/v2/util"
)

// This file verifies the explicit silent priority (util.PrioritySilent == -1, selected via
// X-Priority: silent / ?priority=silent / JSON "priority": -1|"silent", plus the
// X-Silent / ?silent / JSON "silent": true aliases). The contract under test:
//
//   - silent messages pass normal authentication/authorization, are persisted and count in
//     history, and are returned by active polling/history reads (including priority=silent
//     filters);
//   - they never reach the live subscription stream (neither direct fan-out nor the cache
//     tail/cluster replay) and never fire Firebase, Web Push, upstream wake-up, e-mail or
//     phone calls — even when the request explicitly names email/call targets;
//   - an omitted priority keeps the historical default (internal zero PriorityUnset, default
//     behavior); explicit priority=3/"default" is unchanged;
//   - header, query, JSON (number/token/bool), inline/file template and delayed publishing all
//     share the same semantics;
//   - ordinary (default priority) messages keep every existing delivery behavior, proved against
//     the same local subscriber endpoint and push-provider doubles.

// shStreamCollector collects NDJSON messages from a real HTTP subscription stream.
type shStreamCollector struct {
	mu       sync.Mutex
	messages []*model.Message
	done     chan struct{}
}

func newSHStreamCollector() *shStreamCollector {
	return &shStreamCollector{done: make(chan struct{})}
}

func (c *shStreamCollector) scan(body io.ReadCloser) {
	defer close(c.done)
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var m model.Message
		if err := json.Unmarshal(line, &m); err != nil {
			continue
		}
		c.mu.Lock()
		c.messages = append(c.messages, &m)
		c.mu.Unlock()
	}
}

func (c *shStreamCollector) snapshot() []*model.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append(make([]*model.Message, 0), c.messages...)
}

func (c *shStreamCollector) hasBody(body string) bool {
	for _, m := range c.snapshot() {
		if m.Message == body {
			return true
		}
	}
	return false
}

func (c *shStreamCollector) hasPriority(priority int) bool {
	for _, m := range c.snapshot() {
		if m.Priority == priority {
			return true
		}
	}
	return false
}

func (c *shStreamCollector) hasEvent(event string) bool {
	for _, m := range c.snapshot() {
		if m.Event == event {
			return true
		}
	}
	return false
}

// shOpenStream opens a real NDJSON subscription against the in-process server via an
// httptest server — a genuine local subscription endpoint. The stream uses the default
// non-poll marker (SinceNoMessages), so only the open event and live messages arrive.
func shOpenStream(t *testing.T, s *Server, topic string) (*shStreamCollector, context.CancelFunc) {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(s.handle))
	t.Cleanup(ts.Close)
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/"+topic+"/json", nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	coll := newSHStreamCollector()
	go coll.scan(resp.Body)
	t.Cleanup(func() {
		cancel()
		<-coll.done
		_ = resp.Body.Close()
	})
	return coll, cancel
}

// shPollTopic reads the full published history of a topic via the active polling endpoint.
func shPollTopic(t *testing.T, s *Server, topic string) []*model.Message {
	t.Helper()
	response := request(t, s, "GET", "/"+topic+"/json?poll=1&since=all", "", nil)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	return toMessages(t, response.Body.String())
}

// TestSilentHistory_PublishStyles verifies every publish entry point accepts the explicit
// silent level and yields a persisted, poll-readable PrioritySilent message, while an omitted
// priority keeps the unset zero value with default semantics.
func TestSilentHistory_PublishStyles(t *testing.T) {
	t.Parallel()
	s := newTestServer(t, newTestConfig(t, ""))

	// File-based template needs a template file in the configured template directory.
	templateDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(templateDir, "sh-silent.yml"), []byte("priority: silent\n"), 0o644))
	s.config.TemplateDir = templateDir

	styles := []struct {
		name     string
		method   string
		url      string
		body     string
		headers  map[string]string
		topic    string
		wantBody string
	}{
		{
			name:     "header token silent",
			method:   http.MethodPut,
			url:      "/sh-styles-header-token",
			body:     "silent via header token",
			headers:  map[string]string{"X-Priority": "silent"},
			topic:    "sh-styles-header-token",
			wantBody: "silent via header token",
		},
		{
			name:     "query token silent",
			method:   http.MethodPut,
			url:      "/sh-styles-query-token?priority=silent",
			body:     "silent via query token",
			topic:    "sh-styles-query-token",
			wantBody: "silent via query token",
		},
		{
			name:     "header numeric minus one",
			method:   http.MethodPost,
			url:      "/sh-styles-header-num",
			body:     "silent via numeric header",
			headers:  map[string]string{"X-Priority": "-1"},
			topic:    "sh-styles-header-num",
			wantBody: "silent via numeric header",
		},
		{
			name:     "query numeric minus one",
			method:   http.MethodPut,
			url:      "/sh-styles-query-num?priority=-1",
			body:     "silent via numeric query",
			topic:    "sh-styles-query-num",
			wantBody: "silent via numeric query",
		},
		{
			name:     "header bool alias",
			method:   http.MethodPut,
			url:      "/sh-styles-header-bool",
			body:     "silent via X-Silent yes",
			headers:  map[string]string{"X-Silent": "yes"},
			topic:    "sh-styles-header-bool",
			wantBody: "silent via X-Silent yes",
		},
		{
			name:     "query bool alias",
			method:   http.MethodPut,
			url:      "/sh-styles-query-bool?silent=1",
			body:     "silent via silent query flag",
			topic:    "sh-styles-query-bool",
			wantBody: "silent via silent query flag",
		},
		{
			name:     "json root numeric minus one",
			method:   http.MethodPost,
			url:      "/",
			body:     `{"topic":"sh-styles-json-num","message":"silent via json numeric","priority":-1}`,
			headers:  map[string]string{"Content-Type": "application/json"},
			topic:    "sh-styles-json-num",
			wantBody: "silent via json numeric",
		},
		{
			name:     "json root string silent",
			method:   http.MethodPost,
			url:      "/",
			body:     `{"topic":"sh-styles-json-str","message":"silent via json string","priority":"silent"}`,
			headers:  map[string]string{"Content-Type": "application/json"},
			topic:    "sh-styles-json-str",
			wantBody: "silent via json string",
		},
		{
			name:     "json root bool alias",
			method:   http.MethodPost,
			url:      "/",
			body:     `{"topic":"sh-styles-json-bool","message":"silent via json bool","silent":true}`,
			headers:  map[string]string{"Content-Type": "application/json"},
			topic:    "sh-styles-json-bool",
			wantBody: "silent via json bool",
		},
		{
			name:   "inline template renders silent",
			method: http.MethodPut,
			url:    "/sh-styles-inline-tpl",
			body:   `{"level":"quiet"}`,
			headers: map[string]string{
				"X-Template": "yes",
				"X-Message":  "silent via inline template",
				"X-Priority": `{{if eq .level "quiet"}}silent{{else}}3{{end}}`,
			},
			topic:    "sh-styles-inline-tpl",
			wantBody: "silent via inline template",
		},
		{
			name:     "template file priority silent",
			method:   http.MethodPost,
			url:      "/sh-styles-file-tpl?template=sh-silent",
			body:     `{}`,
			topic:    "sh-styles-file-tpl",
			wantBody: emptyMessageBody, // Template file only sets priority; empty body gets the default placeholder
		},
	}

	for _, style := range styles {
		style := style
		t.Run(style.name, func(t *testing.T) {
			t.Parallel()
			resp := request(t, s, style.method, style.url, style.body, style.headers)
			require.Equal(t, http.StatusOK, resp.Code, "body: %s", resp.Body.String())
			published := toMessage(t, resp.Body.String())
			require.Equal(t, style.topic, published.Topic)
			require.Equal(t, util.PrioritySilent, published.Priority, "style %s must persist the silent sentinel", style.name)

			// Active polling reads the silent message from history.
			messages := shPollTopic(t, s, style.topic)
			require.Len(t, messages, 1)
			require.Equal(t, util.PrioritySilent, messages[0].Priority)
			require.Equal(t, style.wantBody, messages[0].Message)

			// Explicit priority=silent query filter selects it (token and numeric form).
			filtered := request(t, s, "GET", "/"+style.topic+"/json?poll=1&priority=silent", "", nil)
			require.Equal(t, http.StatusOK, filtered.Code)
			require.Len(t, toMessages(t, filtered.Body.String()), 1)

			filteredNum := request(t, s, "GET", "/"+style.topic+"/json?poll=1&priority=-1", "", nil)
			require.Equal(t, http.StatusOK, filteredNum.Code)
			require.Len(t, toMessages(t, filteredNum.Body.String()), 1)

			// A priority=3 filter must NOT match the silent message.
			defaultFiltered := request(t, s, "GET", "/"+style.topic+"/json?poll=1&priority=3", "", nil)
			require.Equal(t, http.StatusOK, defaultFiltered.Code)
			require.Empty(t, toMessages(t, defaultFiltered.Body.String()))
		})
	}

	// Unspecified priority keeps the internal zero/default: response and history carry 0
	// (omitted from JSON output), and ordinary filtering treats it as the default level (3).
	resp := request(t, s, http.MethodPut, "/sh-styles-default", "ordinary message", nil)
	require.Equal(t, http.StatusOK, resp.Code)
	published := toMessage(t, resp.Body.String())
	require.Equal(t, util.PriorityUnset, published.Priority)
	require.NotContains(t, resp.Body.String(), `"priority"`) // omitempty: zero is not serialized

	messages := shPollTopic(t, s, "sh-styles-default")
	require.Len(t, messages, 1)
	require.Equal(t, util.PriorityUnset, messages[0].Priority)

	filtered := request(t, s, "GET", "/sh-styles-default/json?poll=1&priority=3", "", nil)
	require.Equal(t, http.StatusOK, filtered.Code)
	require.Len(t, toMessages(t, filtered.Body.String()), 1, "unset priority must match the default (3) filter")

	// Explicit default token still maps to 3 and behaves exactly as before.
	resp = request(t, s, http.MethodPut, "/sh-styles-explicit-default", "explicit default", map[string]string{
		"X-Priority": "default",
	})
	require.Equal(t, http.StatusOK, resp.Code)
	require.Equal(t, util.PriorityDefault, toMessage(t, resp.Body.String()).Priority)
}

// TestSilentHistory_LiveSubscriber_ZeroDelivery proves with a real local subscription
// endpoint that a silent message is queryable in history but never pushed to a connected live
// subscriber (including via the cache tail cycle), while a normal message on the same topic
// is delivered in real time.
func TestSilentHistory_LiveSubscriber_ZeroDelivery(t *testing.T) {
	t.Parallel()
	s := newTestServer(t, newTestConfig(t, ""))
	topic := "sh-live-subscriber"

	coll, cancel := shOpenStream(t, s, topic)
	defer cancel()
	waitFor(t, func() bool { return coll.hasEvent(model.OpenEvent) }) // Stream is fully attached.

	// Publish the silent message while the subscriber is live.
	resp := request(t, s, http.MethodPost, "/"+topic, "silent note must not stream", map[string]string{
		"X-Priority": "silent",
	})
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	require.Equal(t, util.PrioritySilent, toMessage(t, resp.Body.String()).Priority)

	// Wait long enough for the cache tail cycle (tailInterval = 1s) to potentially replay it.
	time.Sleep(2200 * time.Millisecond)
	require.False(t, coll.hasBody("silent note must not stream"), "silent message reached the live subscription stream")
	require.False(t, coll.hasPriority(util.PrioritySilent), "no silent-priority message may be streamed live")

	// A normal message on the same topic must still be delivered in real time.
	resp = request(t, s, http.MethodPost, "/"+topic, "normal note streams live", nil)
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	require.Equal(t, util.PriorityUnset, toMessage(t, resp.Body.String()).Priority)
	waitFor(t, func() bool { return coll.hasBody("normal note streams live") })
	require.True(t, coll.hasPriority(util.PriorityUnset), "normal priority message must reach the live stream")

	// Give any late tail replay of the silent row a chance to arrive, then re-check.
	time.Sleep(1500 * time.Millisecond)
	require.False(t, coll.hasBody("silent note must not stream"), "silent message reached the live stream via tail replay")

	cancel()
	<-coll.done

	// Active polling/history still returns both messages, with the silent one intact.
	messages := shPollTopic(t, s, topic)
	require.Len(t, messages, 2)
	byBody := make(map[string]*model.Message, len(messages))
	for _, m := range messages {
		byBody[m.Message] = m
	}
	silent, ok := byBody["silent note must not stream"]
	require.True(t, ok, "silent message must remain in topic history")
	require.Equal(t, util.PrioritySilent, silent.Priority)
	normal, ok := byBody["normal note streams live"]
	require.True(t, ok)
	require.Equal(t, util.PriorityUnset, normal.Priority)
}

// TestSilentHistory_PushDoubles_NoSideEffects wires doubles for every push channel (Firebase
// sender, Web Push endpoint, SMTP mailer, upstream wake-up server, Twilio calls API) and
// verifies silent publishes produce zero calls on all of them even when the publisher explicitly
// requests call/email targets, while ordinary publishes exercise every double.
func TestSilentHistory_PushDoubles_NoSideEffects(t *testing.T) {
	t.Parallel()
	c := newTestConfigWithAuthFile(t, "")

	// Web Push: real VAPID config + a counting push-service double + one subscribed endpoint.
	privateKey, publicKey, err := webpush.GenerateVAPIDKeys()
	require.NoError(t, err)
	c.WebPushFile = filepath.Join(t.TempDir(), "webpush.db")
	c.WebPushEmailAddress = "testing@example.com"
	c.WebPushPrivateKey = privateKey
	c.WebPushPublicKey = publicKey

	// Upstream wake-up double (forwardPollRequest POSTs a poll request to UpstreamBaseURL).
	var upstreamHits atomic.Int64
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer upstreamSrv.Close()
	c.UpstreamBaseURL = upstreamSrv.URL

	// Twilio calls API double.
	var twilioHits atomic.Int64
	twilioSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		twilioHits.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Response></Response>`)
	}))
	defer twilioSrv.Close()
	c.TwilioCallsBaseURL = twilioSrv.URL
	c.TwilioAccount = "AC1234567890"
	c.TwilioAuthToken = "AAEAA1234567890"
	c.TwilioPhoneNumber = "+1234567890"

	s := newTestServer(t, c)

	// Firebase sender double.
	firebaseSender := newTestFirebaseSender(100)
	s.firebaseClient = newFirebaseClient(firebaseSender, &testAuther{Allow: true})

	// SMTP mailer double.
	mailer := &testMailer{}
	s.mailer = mailer

	// Web Push delivery double + subscription for the test topic.
	var webPushHits atomic.Int64
	pushSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webPushHits.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
	}))
	defer pushSrv.Close()
	addSubscription(t, s, pushSrv.URL+"/push-receive", "sh-push-doubles-topic")

	// Authenticated user with a verified phone and a generous tier for the call path.
	require.NoError(t, s.userManager.AddTier(&user.Tier{
		Code:         "pro",
		MessageLimit: 10000,
		EmailLimit:   1000,
		CallLimit:    1000,
	}))
	require.NoError(t, s.userManager.AddUser("phil", "phil", user.RoleUser, false))
	require.NoError(t, s.userManager.ChangeTier("phil", "pro"))
	phil, err := s.userManager.User("phil")
	require.NoError(t, err)
	require.NoError(t, s.userManager.AddPhoneNumber(phil.ID, "+11122233344"))

	const topic = "sh-push-doubles-topic"

	// --- Silent publishes, explicitly asking for the side-effect channels ---------------
	resp := request(t, s, http.MethodPost, "/"+topic, "silent call event", map[string]string{
		"X-Priority":    "silent",
		"X-Call":        "+11122233344",
		"Authorization": util.BasicAuth("phil", "phil"),
	})
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	require.Equal(t, util.PrioritySilent, toMessage(t, resp.Body.String()).Priority)

	resp = request(t, s, http.MethodPost, "/"+topic, "silent mail event", map[string]string{
		"X-Priority": "silent",
		"X-Email":    "silent@example.com",
	})
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	require.Equal(t, util.PrioritySilent, toMessage(t, resp.Body.String()).Priority)

	// Give any erroneously spawned push goroutine time to reach its double. The silent path
	// spawns none at all, so these counters must stay at zero.
	time.Sleep(800 * time.Millisecond)
	require.Equal(t, 0, len(firebaseSender.Messages()), "silent message must not reach Firebase")
	require.Equal(t, int64(0), webPushHits.Load(), "silent message must not reach Web Push endpoints")
	require.Equal(t, 0, mailer.Count(), "silent message must not send e-mail")
	require.Equal(t, int64(0), upstreamHits.Load(), "silent message must not wake the upstream")
	require.Equal(t, int64(0), twilioHits.Load(), "silent message must not trigger a phone call")

	// Silent messages are still persisted and pollable.
	history := shPollTopic(t, s, topic)
	require.Len(t, history, 2)
	for _, m := range history {
		require.Equal(t, util.PrioritySilent, m.Priority)
	}

	// --- Ordinary publishes: every double must fire (control for the wiring) --------------
	resp = request(t, s, http.MethodPost, "/"+topic, "normal call event", map[string]string{
		"X-Call":        "+11122233344",
		"Authorization": util.BasicAuth("phil", "phil"),
	})
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	require.Equal(t, util.PriorityUnset, toMessage(t, resp.Body.String()).Priority)

	resp = request(t, s, http.MethodPost, "/"+topic, "normal mail event", map[string]string{
		"X-Email": "control@example.com",
	})
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())

	waitFor(t, func() bool { return len(firebaseSender.Messages()) >= 2 })
	waitFor(t, func() bool { return webPushHits.Load() >= 2 })
	waitFor(t, func() bool { return upstreamHits.Load() >= 2 })
	waitFor(t, func() bool { return mailer.Count() == 1 })
	waitFor(t, func() bool { return twilioHits.Load() == 1 })

	// The doubles saw only the ordinary control messages, never the silent bodies.
	for _, fbMsg := range firebaseSender.Messages() {
		body := fbMsg.Data["message"] // Data is map[string]string
		require.NotContains(t, body, "silent")
	}
	require.Equal(t, "normal mail event", mailer.LastMessage().Message)
	require.Equal(t, "control@example.com", mailer.LastTo())
	require.Equal(t, int64(1), twilioHits.Load())
	require.GreaterOrEqual(t, webPushHits.Load(), int64(2))
	require.GreaterOrEqual(t, upstreamHits.Load(), int64(2))

	// History now contains the two silent plus the two ordinary messages.
	history = shPollTopic(t, s, topic)
	require.Len(t, history, 4)
	var silentCount, normalCount int
	for _, m := range history {
		switch m.Priority {
		case util.PrioritySilent:
			silentCount++
		case util.PriorityUnset:
			normalCount++
		}
	}
	require.Equal(t, 2, silentCount)
	require.Equal(t, 2, normalCount)
}

// TestSilentHistory_AuthEnforced proves silent publishes traverse the exact same
// authentication/authorization chain as ordinary publishes: a silent publish to a
// deny-all topic is rejected (and never reaches the handler/persistence), while an
// authorized user's silent publish succeeds and is poll-readable.
func TestSilentHistory_AuthEnforced(t *testing.T) {
	t.Parallel()
	c := newTestConfigWithAuthFile(t, "")
	c.AuthDefault = user.PermissionReadWrite // Open by default, like TestServer_Auth_Fail_CannotPublish
	s := newTestServer(t, c)

	require.NoError(t, s.userManager.AllowAccess(user.Everyone, "sh-auth-locked", user.PermissionDenyAll))
	require.NoError(t, s.userManager.AddUser("shuser", "shpass", user.RoleUser, false))
	require.NoError(t, s.userManager.AllowAccess("shuser", "sh-auth-ok", user.PermissionReadWrite))

	// Anonymous silent publish to a deny-all topic is rejected by the shared authz middleware,
	// exactly like an ordinary publish would be.
	resp := request(t, s, http.MethodPut, "/sh-auth-locked", "silent secret", map[string]string{
		"X-Priority": "silent",
	})
	require.Equal(t, http.StatusForbidden, resp.Code, resp.Body.String())

	// Authenticated, authorized user may publish silent; the response carries the sentinel
	// and the message is persisted and readable via polling.
	resp = request(t, s, http.MethodPut, "/sh-auth-ok", "authed silent note", map[string]string{
		"X-Priority":    "silent",
		"Authorization": util.BasicAuth("shuser", "shpass"),
	})
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	require.Equal(t, util.PrioritySilent, toMessage(t, resp.Body.String()).Priority)

	messages := shPollTopic(t, s, "sh-auth-ok")
	require.Len(t, messages, 1)
	require.Equal(t, "authed silent note", messages[0].Message)
	require.Equal(t, util.PrioritySilent, messages[0].Priority)
}

// TestSilentHistory_Delayed verifies consistent semantics for delayed publishing: a silent
// delayed message is stored as a scheduled (unpublished) row, and when the delayed sender
// flushes it it becomes poll-readable but neither reaches a live subscriber nor any push channel.
func TestSilentHistory_Delayed(t *testing.T) {
	t.Parallel()
	s := newTestServer(t, newTestConfig(t, ""))

	firebaseSender := newTestFirebaseSender(100)
	s.firebaseClient = newFirebaseClient(firebaseSender, &testAuther{Allow: true})

	topic := "sh-delayed"
	coll, cancel := shOpenStream(t, s, topic)
	defer cancel()
	waitFor(t, func() bool { return coll.hasEvent(model.OpenEvent) })

	// Publish a silent message scheduled one hour out (the delay path always caches).
	resp := request(t, s, http.MethodPut, "/"+topic, "delayed silent note", map[string]string{
		"X-Priority": "silent",
		"In":         "1h",
	})
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	scheduled := toMessage(t, resp.Body.String())
	require.Equal(t, util.PrioritySilent, scheduled.Priority)
	require.Greater(t, scheduled.Time, time.Now().Unix())

	// Scheduled (unpublished) messages are not returned by the ordinary poll.
	pollResp := request(t, s, "GET", "/"+topic+"/json?poll=1", "", nil)
	require.Equal(t, http.StatusOK, pollResp.Code)
	require.Empty(t, toMessages(t, pollResp.Body.String()))

	// Make it due and run the delayed sender directly (the background loop is started by Run;
	// tests invoke sendDelayedMessages directly, like TestServer_PublishAt).
	require.NoError(t, s.messageCache.UpdateMessageTime(scheduled.ID, time.Now().Add(-10*time.Second).Unix()))
	require.NoError(t, s.sendDelayedMessages())

	// Wait for the tail cycle as well, so any cache-driven replay would have had its chance.
	time.Sleep(2200 * time.Millisecond)
	require.False(t, coll.hasBody("delayed silent note"), "delayed silent message reached the live subscriber")
	require.False(t, coll.hasPriority(util.PrioritySilent), "delayed silent priority reached the live stream")

	cancel()
	<-coll.done

	// After flushing, the message is published and readable via polling with the silent priority.
	messages := shPollTopic(t, s, topic)
	require.Len(t, messages, 1)
	require.Equal(t, "delayed silent note", messages[0].Message)
	require.Equal(t, util.PrioritySilent, messages[0].Priority)

	// The delayed dispatch carries firebase opts, but silence must suppress it.
	time.Sleep(300 * time.Millisecond)
	require.Empty(t, firebaseSender.Messages(), "delayed silent message must not reach Firebase")
}
