//go:build !nowebpush

package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/model"
)

// webPushTestPushService stands in for a browser push service. It counts how many requests it
// receives (so duplicate/missing deliveries can be detected) and tracks its own in-flight and
// peak counts. When block is non-nil, every handler invocation waits on it until it is closed.
type webPushTestPushService struct {
	server   *httptest.Server
	requests atomic.Int32
	inflight atomic.Int32
	peak     atomic.Int32
	block    chan struct{}
	status   int32 // HTTP status returned once unblocked
}

func newWebPushTestPushService(t *testing.T, block chan struct{}, status int) *webPushTestPushService {
	svc := &webPushTestPushService{block: block, status: int32(status)}
	svc.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		svc.requests.Add(1)
		inflight := svc.inflight.Add(1)
		for { // Record the highest in-flight count ever observed
			peak := svc.peak.Load()
			if inflight <= peak || svc.peak.CompareAndSwap(peak, inflight) {
				break
			}
		}
		defer svc.inflight.Add(-1)
		if block != nil {
			<-block
		}
		code := svc.status
		if code == 0 {
			code = http.StatusCreated
		}
		w.WriteHeader(int(code))
	}))
	t.Cleanup(svc.server.Close)
	return svc
}

func (svc *webPushTestPushService) endpoint(path string) string {
	return svc.server.URL + path
}

// waitForInflight polls until the service observes the wanted number of in-flight requests. It
// avoids sleeping for a fixed delay, which would make the tests flaky.
func (svc *webPushTestPushService) waitForInflight(t *testing.T, want int32) {
	t.Helper()
	waitForWithMaxWait(t, 5*time.Second, func() bool {
		return svc.inflight.Load() == want
	})
}

func newWebPushTestMessage(topic string) *model.Message {
	return &model.Message{
		Topic:   topic,
		Message: "web push concurrency test",
		Time:    time.Now().Unix(),
	}
}

// addSubscriptionWithIP inserts a subscription from a distinct subscriber IP. The store caps the
// number of subscriptions per masked subscriber IP (10), so fan-out tests that need more
// subscriptions rotate the source address instead of tripping that unrelated limit.
func addSubscriptionWithIP(t *testing.T, s *Server, ip string, endpoint string, topics ...string) {
	t.Helper()
	require.Nil(t, s.webPush.UpsertSubscription(
		endpoint,
		"kSC3T8aN1JCQxxPdrFLrZg",
		"BMKKbxdUU_xLS7G1Wh5AN8PvWOjCzkCuKZYb8apcqYrDxjOF_2piggBnoJLQYx9IeSD70fNuwawI3e9Y8m3S3PE",
		"u_123",
		netip.MustParseAddr(ip),
		topics,
	))
}

// TestServer_WebPush_FanOut_HealthyNotBlockedBySlow proves the headline fix: with one push
// service stalling at a blockable local HTTP endpoint, healthy endpoints are still delivered to
// immediately instead of waiting behind the slow one.
func TestServer_WebPush_FanOut_HealthyNotBlockedBySlow(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		conf := newTestConfigWithWebPush(t, databaseURL)
		conf.WebPushFanoutConcurrency = 4
		s := newTestServer(t, conf)

		const slowDelay = 1500 * time.Millisecond
		slowBlock := make(chan struct{})
		slow := newWebPushTestPushService(t, slowBlock, http.StatusCreated)
		healthy := newWebPushTestPushService(t, nil, http.StatusCreated)

		const topic = "test-topic"
		addSubscriptionWithIP(t, s, "10.0.0.1", slow.endpoint("/slow"), topic)
		for i := 0; i < 3; i++ {
			addSubscriptionWithIP(t, s, fmt.Sprintf("10.0.0.%d", i+2), healthy.endpoint(fmt.Sprintf("/healthy-%d", i)), topic)
		}

		start := time.Now()
		done := make(chan struct{})
		go func() {
			s.publishToWebPushEndpoints(newVisitor(s.visitors, netip.MustParseAddr("9.9.9.9"), nil), newWebPushTestMessage(topic))
			close(done)
		}()

		// Wait until the slow request is actually stuck in the blocking handler
		slow.waitForInflight(t, 1)

		// The healthy endpoints must all be delivered while the slow one is still blocked,
		// and far sooner than the slow endpoint's delay (which a serial fan-out would force)
		waitForWithMaxWait(t, 5*time.Second, func() bool { return healthy.requests.Load() == 3 })
		healthyElapsed := time.Since(start)
		t.Logf("slow endpoint blocked for %s; all %d healthy endpoints delivered after %s", slowDelay, healthy.requests.Load(), healthyElapsed)
		require.Less(t, healthyElapsed, slowDelay/2,
			"healthy endpoints waited %s for the slow endpoint; fan-out is still serial", healthyElapsed)

		close(slowBlock)
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("fan-out did not finish after unblocking the slow endpoint")
		}

		// Every subscription was attempted exactly once, including the slow one
		require.Equal(t, int32(1), slow.requests.Load())
		require.Equal(t, int32(3), healthy.requests.Load())
		requireSubscriptionCount(t, s, topic, 4) // All kept: success and timeouts never remove subscriptions
	})
}

// TestServer_WebPush_FanOut_ConcurrencyCap_SingleMessage verifies the actual peak in-flight
// count never exceeds the configured cap for a single message with many subscriptions.
func TestServer_WebPush_FanOut_ConcurrencyCap_SingleMessage(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		const fanoutCap = 3
		conf := newTestConfigWithWebPush(t, databaseURL)
		conf.WebPushFanoutConcurrency = fanoutCap
		s := newTestServer(t, conf)
		require.Equal(t, fanoutCap, capServerSemaphore(s))

		block := make(chan struct{})
		svc := newWebPushTestPushService(t, block, http.StatusCreated)

		const topic = "test-topic"
		const numSubs = 10
		for i := 0; i < numSubs; i++ {
			addSubscriptionWithIP(t, s, fmt.Sprintf("10.1.0.%d", i+1), svc.endpoint(fmt.Sprintf("/sub-%d", i)), topic)
		}

		done := make(chan struct{})
		go func() {
			s.publishToWebPushEndpoints(newVisitor(s.visitors, netip.MustParseAddr("9.9.9.9"), nil), newWebPushTestMessage(topic))
			close(done)
		}()

		svc.waitForInflight(t, fanoutCap)
		// Give queued goroutines a chance to (wrongly) over-acquire
		time.Sleep(150 * time.Millisecond)
		require.Equal(t, int32(fanoutCap), svc.inflight.Load())
		require.LessOrEqual(t, svc.peak.Load(), int32(fanoutCap))

		close(block)
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("fan-out did not finish after unblocking")
		}
		require.Equal(t, int32(numSubs), svc.requests.Load()) // Exactly one delivery per subscription
		require.LessOrEqual(t, svc.peak.Load(), int32(fanoutCap))
		t.Logf("single message: %d subscriptions, configured cap=%d, observed peak in-flight=%d", numSubs, fanoutCap, svc.peak.Load())
	})
}

// TestServer_WebPush_FanOut_ConcurrencyCap_AcrossMessages is the "many messages at once" case:
// the semaphore is shared, so the combined in-flight count across concurrent fan-outs stays at
// the cap instead of growing with the number of messages. Requests wait on the semaphore rather
// than being launched without bound.
func TestServer_WebPush_FanOut_ConcurrencyCap_AcrossMessages(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		const fanoutCap = 4
		conf := newTestConfigWithWebPush(t, databaseURL)
		conf.WebPushFanoutConcurrency = fanoutCap
		s := newTestServer(t, conf)
		require.Equal(t, fanoutCap, capServerSemaphore(s))

		block := make(chan struct{})
		svc := newWebPushTestPushService(t, block, http.StatusCreated)

		// 5 topics with 4 subscriptions each = 20 deliveries spread over 5 concurrent messages
		const numMessages, perMessage = 5, 4
		subIndex := 0
		for m := 0; m < numMessages; m++ {
			topic := fmt.Sprintf("topic-%d", m)
			for i := 0; i < perMessage; i++ {
				addSubscriptionWithIP(t, s, fmt.Sprintf("10.2.%d.%d", m, i+1), svc.endpoint(fmt.Sprintf("/t%d-s%d", m, i)), topic)
				subIndex++
			}
		}
		require.Equal(t, numMessages*perMessage, subIndex)

		var wg sync.WaitGroup
		for m := 0; m < numMessages; m++ {
			wg.Add(1)
			go func(topic string) {
				defer wg.Done()
				s.publishToWebPushEndpoints(newVisitor(s.visitors, netip.MustParseAddr("9.9.9.9"), nil), newWebPushTestMessage(topic))
			}(fmt.Sprintf("topic-%d", m))
		}

		svc.waitForInflight(t, fanoutCap)
		time.Sleep(150 * time.Millisecond) // Queued requests must not over-acquire
		require.Equal(t, int32(fanoutCap), svc.inflight.Load())
		require.LessOrEqual(t, svc.peak.Load(), int32(fanoutCap))

		close(block)
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("concurrent fan-outs did not finish")
		}
		require.Equal(t, int32(numMessages*perMessage), svc.requests.Load())
		require.LessOrEqual(t, svc.peak.Load(), int32(fanoutCap))
		t.Logf("%d concurrent messages (%d deliveries total), shared cap=%d, observed peak in-flight=%d",
			numMessages, numMessages*perMessage, fanoutCap, svc.peak.Load())
	})
}

// TestServer_WebPush_FanOut_PreservesCleanupAndIndependence checks that concurrency changes none
// of the per-endpoint semantics: 410 Gone removes *all* subscriptions on that endpoint, 429 and
// blocked/slow endpoints keep their subscriptions, and healthy endpoints are still delivered.
// Each endpoint is contacted exactly once: failures neither skip nor duplicate other endpoints.
func TestServer_WebPush_FanOut_PreservesCleanupAndIndependence(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		conf := newTestConfigWithWebPush(t, databaseURL)
		conf.WebPushFanoutConcurrency = 2 // Deliberately tight: force queueing and interleaving
		s := newTestServer(t, conf)

		block := make(chan struct{})
		gone := newWebPushTestPushService(t, nil, http.StatusGone)
		rateLimited := newWebPushTestPushService(t, nil, http.StatusTooManyRequests)
		healthy := newWebPushTestPushService(t, nil, http.StatusCreated)
		slow := newWebPushTestPushService(t, block, http.StatusCreated)

		const topic = "test-topic"
		// The Gone endpoint is subscribed to two topics, like the existing cleanup test.
		// Distinct subscriber IPs stay below the unrelated per-IP subscription cap.
		addSubscriptionWithIP(t, s, "10.3.0.1", gone.endpoint("/gone"), topic, "other-topic")
		addSubscriptionWithIP(t, s, "10.3.0.2", rateLimited.endpoint("/429"), topic)
		addSubscriptionWithIP(t, s, "10.3.0.3", healthy.endpoint("/ok"), topic)
		addSubscriptionWithIP(t, s, "10.3.0.4", slow.endpoint("/slow"), topic)

		done := make(chan struct{})
		go func() {
			s.publishToWebPushEndpoints(newVisitor(s.visitors, netip.MustParseAddr("9.9.9.9"), nil), newWebPushTestMessage(topic))
			close(done)
		}()

		slow.waitForInflight(t, 1)
		close(block)
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("fan-out did not finish")
		}

		// Each endpoint was contacted exactly once; no duplicate or skipped deliveries
		require.Equal(t, int32(1), gone.requests.Load())
		require.Equal(t, int32(1), rateLimited.requests.Load())
		require.Equal(t, int32(1), healthy.requests.Load())
		require.Equal(t, int32(1), slow.requests.Load())

		// 410 Gone: every subscription on that endpoint is removed, including on the second topic
		otherSubs, err := s.webPush.SubscriptionsForTopic("other-topic")
		require.Nil(t, err)
		require.Empty(t, otherSubs)

		// 429 rate limit, success and the blocked endpoint: subscriptions kept, gone one removed
		subs, err := s.webPush.SubscriptionsForTopic(topic)
		require.Nil(t, err)
		endpoints := make(map[string]bool, len(subs))
		for _, sub := range subs {
			endpoints[sub.Endpoint] = true
		}
		require.Len(t, endpoints, 3)
		require.False(t, endpoints[gone.endpoint("/gone")], "410 Gone endpoint should have been removed")
		require.True(t, endpoints[rateLimited.endpoint("/429")])
		require.True(t, endpoints[healthy.endpoint("/ok")])
		require.True(t, endpoints[slow.endpoint("/slow")])
	})
}

// TestConfig_WebPushConcurrency_Normalize verifies the safe clamp on the configured value.
func TestConfig_WebPushConcurrency_Normalize(t *testing.T) {
	require.Equal(t, DefaultWebPushFanoutConcurrency, NormalizeWebPushFanoutConcurrency(0))  // Unset -> default
	require.Equal(t, DefaultWebPushFanoutConcurrency, NormalizeWebPushFanoutConcurrency(-5)) // Negative -> default
	require.Equal(t, MinWebPushFanoutConcurrency, NormalizeWebPushFanoutConcurrency(1))
	require.Equal(t, 16, NormalizeWebPushFanoutConcurrency(16))
	require.Equal(t, MaxWebPushFanoutConcurrency, NormalizeWebPushFanoutConcurrency(MaxWebPushFanoutConcurrency+1000))
}

// TestServer_WebPush_FanOut_SemaphoreDisabledWithoutWebPush ensures no semaphore is allocated
// when Web Push is turned off.
func TestServer_WebPush_FanOut_SemaphoreDisabledWithoutWebPush(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		s := newTestServer(t, newTestConfig(t, databaseURL))
		require.Nil(t, s.webPushFanoutSem)
		require.Nil(t, s.webPush)
	})
}

func capServerSemaphore(s *Server) int {
	if s.webPushFanoutSem == nil {
		return 0
	}
	return cap(s.webPushFanoutSem)
}
