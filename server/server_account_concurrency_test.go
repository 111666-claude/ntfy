package server

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"heckel.io/ntfy/v2/user"
	"heckel.io/ntfy/v2/util"
)

// This file covers the account preferences read-modify-write chain under
// concurrency. The lost-update bug it guards against: every handler used to
// read the request's user prefs snapshot, mutate that full document and write
// it back with a blind UPDATE, so two nearly simultaneous changes (two clients
// adding different topics, or a settings change racing a subscription change)
// could each return success while the last write silently discarded the other.
//
// The deterministic tests below drive the real HTTP handlers with a test hook
// inside user.Manager.UpdatePrefs that parks each update at the "preferences
// loaded" phase while holding the per-user chain lock. That lets the test order
// the interleaving exactly (first request fully through its read; second request
// only allowed to load after the first committed), instead of relying on
// scheduler luck. The plain stress tests at the end exercise real parallel
// requests without any hook.

// loadBarrier is a controllable rendezvous point for UpdatePrefs's
// PrefsUpdatePhaseLoaded hook. Every Loaded phase is assigned a 1-based call
// number, announces itself on arrived, and blocks until release(n) closes its
// gate channel. The gate channel is stored before the arrival is signaled, so
// waitArrived(n) followed by release(n) can never race the gate lookup.
type loadBarrier struct {
	t       *testing.T
	arrived chan int
	gates   sync.Map // call number (int) -> chan struct{}
	count   atomic.Int32
}

func newLoadBarrier(t *testing.T) *loadBarrier {
	return &loadBarrier{
		t:       t,
		arrived: make(chan int, 64),
	}
}

// hook is the user.PrefsUpdateHook to install via
// Manager.SetPrefsUpdateHookForTest.
func (b *loadBarrier) hook(phase user.PrefsUpdatePhase, _ string) error {
	if phase != user.PrefsUpdatePhaseLoaded {
		return nil
	}
	n := int(b.count.Add(1))
	release := make(chan struct{})
	b.gates.Store(n, release)
	select {
	case b.arrived <- n:
	case <-time.After(10 * time.Second):
		return errors.New("load barrier: arrival channel full/timeout")
	}
	// The timeout keeps a misbehaving/abandoned test from wedging the whole
	// package forever; returning an error rolls the parked update back.
	select {
	case <-release:
		return nil
	case <-time.After(30 * time.Second):
		return errors.New("load barrier: release timeout")
	}
}

// waitArrived blocks until the n-th Loaded phase is reached and asserts the
// call number matches.
func (b *loadBarrier) waitArrived(n int) {
	b.t.Helper()
	select {
	case got := <-b.arrived:
		require.Equal(b.t, n, got, "unexpected Loaded call order")
	case <-time.After(10 * time.Second):
		b.t.Fatalf("timed out waiting for Loaded phase call %d", n)
	}
}

// release opens the gate for the n-th Loaded call.
func (b *loadBarrier) release(n int) {
	b.t.Helper()
	v, ok := b.gates.Load(n)
	if !ok {
		b.t.Fatalf("cannot release Loaded call %d: it has not arrived", n)
	}
	close(v.(chan struct{}))
}

// asyncRequest runs the full server request chain in a goroutine and returns a
// channel that receives the response recorder once the handler has returned.
func asyncRequest(t *testing.T, s *Server, method, path, body string, headers map[string]string) <-chan *httptest.ResponseRecorder {
	t.Helper()
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		done <- request(t, s, method, path, body, headers)
	}()
	return done
}

func waitResponse(t *testing.T, done <-chan *httptest.ResponseRecorder) *httptest.ResponseRecorder {
	t.Helper()
	select {
	case rr := <-done:
		return rr
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for concurrent request response")
		return nil
	}
}

func accountAuthHeaders() map[string]string {
	return map[string]string{"Authorization": util.BasicAuth("phil", "phil")}
}

func getAccountSubscriptions(t *testing.T, s *Server) []*user.Subscription {
	t.Helper()
	rr := request(t, s, "GET", "/v1/account", "", accountAuthHeaders())
	require.Equal(t, 200, rr.Code, rr.Body.String())
	account, err := util.UnmarshalJSON[apiAccountResponse](io.NopCloser(rr.Body))
	require.NoError(t, err)
	return account.Subscriptions
}

func seedSubscription(t *testing.T, s *Server, baseURL, topic, displayName string) {
	t.Helper()
	body := fmt.Sprintf(`{"base_url":%q,"topic":%q}`, baseURL, topic)
	if displayName != "" {
		body = fmt.Sprintf(`{"base_url":%q,"topic":%q,"display_name":%q}`, baseURL, topic, displayName)
	}
	rr := request(t, s, "POST", "/v1/account/subscription", body, accountAuthHeaders())
	require.Equal(t, 200, rr.Code, rr.Body.String())
}

func subscriptionIdentities(subs []*user.Subscription) map[string]string {
	idents := make(map[string]string, len(subs))
	for _, sub := range subs {
		displayName := ""
		if sub.DisplayName != nil {
			displayName = *sub.DisplayName
		}
		idents[sub.BaseURL+"/"+sub.Topic] = displayName
	}
	return idents
}

// TestAccount_ConcurrentAdd_DifferentTopics_Interleaved forces the classic
// lost-update interleaving: request A has loaded the empty preferences and is
// parked inside the chain; request B is started and can only load after A has
// committed. Both adds must survive.
func TestAccount_ConcurrentAdd_DifferentTopics_Interleaved(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		s := newTestServer(t, newTestConfigWithAuthFile(t, databaseURL))
		defer s.closeDatabases()
		require.NoError(t, s.userManager.AddUser("phil", "phil", user.RoleUser, false))

		gate := newLoadBarrier(t)
		restoreHook := s.userManager.SetPrefsUpdateHookForTest(gate.hook)
		t.Cleanup(restoreHook)

		doneA := asyncRequest(t, s, "POST", "/v1/account/subscription",
			`{"base_url":"http://a.example","topic":"topic-a"}`, accountAuthHeaders())
		gate.waitArrived(1) // A holds the chain lock with the pre-add snapshot

		doneB := asyncRequest(t, s, "POST", "/v1/account/subscription",
			`{"base_url":"http://b.example","topic":"topic-b"}`, accountAuthHeaders())

		gate.release(1) // Let A append + commit + release the lock
		rrA := waitResponse(t, doneA)
		require.Equal(t, 200, rrA.Code, rrA.Body.String())
		subA, err := util.UnmarshalJSON[user.Subscription](io.NopCloser(rrA.Body))
		require.NoError(t, err)
		require.Equal(t, "topic-a", subA.Topic)

		gate.waitArrived(2) // B loaded the post-A committed state
		gate.release(2)
		rrB := waitResponse(t, doneB)
		require.Equal(t, 200, rrB.Code, rrB.Body.String())
		subB, err := util.UnmarshalJSON[user.Subscription](io.NopCloser(rrB.Body))
		require.NoError(t, err)
		require.Equal(t, "topic-b", subB.Topic)

		subs := getAccountSubscriptions(t, s)
		require.Len(t, subs, 2)
		idents := subscriptionIdentities(subs)
		require.Contains(t, idents, "http://a.example/topic-a")
		require.Contains(t, idents, "http://b.example/topic-b")

		// A fresh read from the manager (the same path a re-login takes) sees both.
		u, err := s.userManager.User("phil")
		require.NoError(t, err)
		require.Len(t, u.Prefs.Subscriptions, 2)
	})
}

// TestAccount_ConcurrentSettings_DifferentFields_Interleaved verifies that two
// PATCH /v1/account/settings requests touching disjoint fields merge on the
// latest state instead of the second full-document write wiping the first's
// fields.
func TestAccount_ConcurrentSettings_DifferentFields_Interleaved(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		s := newTestServer(t, newTestConfigWithAuthFile(t, databaseURL))
		defer s.closeDatabases()
		require.NoError(t, s.userManager.AddUser("phil", "phil", user.RoleUser, false))

		gate := newLoadBarrier(t)
		restoreHook := s.userManager.SetPrefsUpdateHookForTest(gate.hook)
		t.Cleanup(restoreHook)

		doneA := asyncRequest(t, s, "PATCH", "/v1/account/settings",
			`{"language":"de","date_format":"iso8601"}`, accountAuthHeaders())
		gate.waitArrived(1)

		doneB := asyncRequest(t, s, "PATCH", "/v1/account/settings",
			`{"time_format":"24h","notification":{"sound":"ding","min_priority":2}}`, accountAuthHeaders())

		gate.release(1)
		require.Equal(t, 200, waitResponse(t, doneA).Code)

		gate.waitArrived(2)
		gate.release(2)
		require.Equal(t, 200, waitResponse(t, doneB).Code)

		rr := request(t, s, "GET", "/v1/account", "", accountAuthHeaders())
		require.Equal(t, 200, rr.Code)
		account, err := util.UnmarshalJSON[apiAccountResponse](io.NopCloser(rr.Body))
		require.NoError(t, err)
		require.Equal(t, "de", account.Language)
		require.Equal(t, "iso8601", account.DateFormat)
		require.Equal(t, "24h", account.TimeFormat)
		require.NotNil(t, account.Notification)
		require.Equal(t, "ding", *account.Notification.Sound)
		require.Equal(t, 2, *account.Notification.MinPriority)
	})
}

// TestAccount_ConcurrentAdd_SameTopic_Conflict_Interleaved ensures two
// simultaneous adds of the same (BaseURL, Topic) still collapse to a single
// subscription with the existing 409/40903 conflict response for the loser,
// even when the second request's body was decoded long before the first
// committed.
func TestAccount_ConcurrentAdd_SameTopic_Conflict_Interleaved(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		s := newTestServer(t, newTestConfigWithAuthFile(t, databaseURL))
		defer s.closeDatabases()
		require.NoError(t, s.userManager.AddUser("phil", "phil", user.RoleUser, false))

		body := `{"base_url":"http://same.example","topic":"dup"}`
		gate := newLoadBarrier(t)
		restoreHook := s.userManager.SetPrefsUpdateHookForTest(gate.hook)
		t.Cleanup(restoreHook)

		doneA := asyncRequest(t, s, "POST", "/v1/account/subscription", body, accountAuthHeaders())
		gate.waitArrived(1)

		doneB := asyncRequest(t, s, "POST", "/v1/account/subscription", body, accountAuthHeaders())

		gate.release(1)
		rrA := waitResponse(t, doneA)
		require.Equal(t, 200, rrA.Code, rrA.Body.String())

		gate.waitArrived(2) // B's duplicate check runs against A's committed row
		gate.release(2)
		rrB := waitResponse(t, doneB)
		require.Equal(t, 409, rrB.Code)
		httpErr := toHTTPError(t, rrB.Body.String())
		require.Equal(t, errHTTPConflictSubscriptionExists.Code, httpErr.Code)
		require.Equal(t, http.StatusConflict, httpErr.HTTPCode)

		subs := getAccountSubscriptions(t, s)
		require.Len(t, subs, 1)
		require.Equal(t, "http://same.example", subs[0].BaseURL)
		require.Equal(t, "dup", subs[0].Topic)
	})
}

// TestAccount_ConcurrentModifyDelete_DeleteFirst_Interleaved linearizes a
// display-name change after a delete of the same subscription: the delete
// commits first, so the modify must observe the absence and return 404 rather
// than writing the stale subscription back.
func TestAccount_ConcurrentModifyDelete_DeleteFirst_Interleaved(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		runModifyDeleteSameSubscriptionInterleaving(t, databaseURL, false)
	})
}

// TestAccount_ConcurrentModifyDelete_ModifyFirst_Interleaved linearizes the
// modify before the delete: the rename succeeds, and the subsequent delete
// removes the (renamed) subscription; the final state must be empty.
func TestAccount_ConcurrentModifyDelete_ModifyFirst_Interleaved(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		runModifyDeleteSameSubscriptionInterleaving(t, databaseURL, true)
	})
}

// runModifyDeleteSameSubscriptionInterleaving drives a PATCH (display name) and
// a DELETE for the same subscription in the order selected by modifyFirst, using
// the load barrier for deterministic interleaving.
func runModifyDeleteSameSubscriptionInterleaving(t *testing.T, databaseURL string, modifyFirst bool) {
	t.Helper()
	s := newTestServer(t, newTestConfigWithAuthFile(t, databaseURL))
	defer s.closeDatabases()
	require.NoError(t, s.userManager.AddUser("phil", "phil", user.RoleUser, false))
	seedSubscription(t, s, "http://x.example", "t1", "")

	gate := newLoadBarrier(t)
	restoreHook := s.userManager.SetPrefsUpdateHookForTest(gate.hook)
	t.Cleanup(restoreHook)

	deleteHeaders := accountAuthHeaders()
	deleteHeaders["X-BaseURL"] = "http://x.example"
	deleteHeaders["X-Topic"] = "t1"

	if !modifyFirst {
		doneDelete := asyncRequest(t, s, "DELETE", "/v1/account/subscription", "", deleteHeaders)
		gate.waitArrived(1) // Delete holds the chain with the seeded subscription

		doneModify := asyncRequest(t, s, "PATCH", "/v1/account/subscription",
			`{"base_url":"http://x.example","topic":"t1","display_name":"renamed"}`, accountAuthHeaders())

		gate.release(1)
		require.Equal(t, 200, waitResponse(t, doneDelete).Code)

		gate.waitArrived(2) // Modify loads after the delete committed
		gate.release(2)
		rrModify := waitResponse(t, doneModify)
		require.Equal(t, 404, rrModify.Code)
		httpErr := toHTTPError(t, rrModify.Body.String())
		require.Equal(t, errHTTPNotFound.Code, httpErr.Code)

		require.Empty(t, getAccountSubscriptions(t, s))
		return
	}

	doneModify := asyncRequest(t, s, "PATCH", "/v1/account/subscription",
		`{"base_url":"http://x.example","topic":"t1","display_name":"renamed"}`, accountAuthHeaders())
	gate.waitArrived(1)

	doneDelete := asyncRequest(t, s, "DELETE", "/v1/account/subscription", "", deleteHeaders)

	gate.release(1)
	rrModify := waitResponse(t, doneModify)
	require.Equal(t, 200, rrModify.Code, rrModify.Body.String())
	modified, err := util.UnmarshalJSON[user.Subscription](io.NopCloser(rrModify.Body))
	require.NoError(t, err)
	require.Equal(t, "renamed", *modified.DisplayName)

	gate.waitArrived(2) // Delete loads the modified state and removes t1
	gate.release(2)
	require.Equal(t, 200, waitResponse(t, doneDelete).Code)

	require.Empty(t, getAccountSubscriptions(t, s))
}

// TestAccount_ConcurrentModifyOneDeleteAnother_Interleaved verifies that a
// modification of subscription A and a deletion of a different subscription B
// both take effect: A keeps its new display name, B is gone.
func TestAccount_ConcurrentModifyOneDeleteAnother_Interleaved(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		s := newTestServer(t, newTestConfigWithAuthFile(t, databaseURL))
		defer s.closeDatabases()
		require.NoError(t, s.userManager.AddUser("phil", "phil", user.RoleUser, false))
		seedSubscription(t, s, "http://x.example", "a", "old-name")
		seedSubscription(t, s, "http://x.example", "b", "doomed")

		gate := newLoadBarrier(t)
		restoreHook := s.userManager.SetPrefsUpdateHookForTest(gate.hook)
		t.Cleanup(restoreHook)

		doneModify := asyncRequest(t, s, "PATCH", "/v1/account/subscription",
			`{"base_url":"http://x.example","topic":"a","display_name":"new-name"}`, accountAuthHeaders())
		gate.waitArrived(1)

		deleteHeaders := accountAuthHeaders()
		deleteHeaders["X-BaseURL"] = "http://x.example"
		deleteHeaders["X-Topic"] = "b"
		doneDelete := asyncRequest(t, s, "DELETE", "/v1/account/subscription", "", deleteHeaders)

		gate.release(1)
		rrModify := waitResponse(t, doneModify)
		require.Equal(t, 200, rrModify.Code, rrModify.Body.String())

		gate.waitArrived(2)
		gate.release(2)
		require.Equal(t, 200, waitResponse(t, doneDelete).Code)

		subs := getAccountSubscriptions(t, s)
		require.Len(t, subs, 1)
		require.Equal(t, "a", subs[0].Topic)
		require.Equal(t, "new-name", *subs[0].DisplayName)
	})
}

// TestAccount_ConcurrentPrefs_PersistenceFailureState injects a failure in the
// persistence phase of the chain and verifies the request fails with a server
// error, the last committed state is untouched, and the chain works again once
// the fault is removed. The manager-level test
// TestManager_UpdatePrefs_PersistenceFailureKeepsPreviousState covers a real
// database outage and reopen.
func TestAccount_ConcurrentPrefs_PersistenceFailureState(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		s := newTestServer(t, newTestConfigWithAuthFile(t, databaseURL))
		defer s.closeDatabases()
		require.NoError(t, s.userManager.AddUser("phil", "phil", user.RoleUser, false))

		injected := errors.New("injected preferences persistence failure")
		var failFirstWrite atomic.Bool
		restoreHook := s.userManager.SetPrefsUpdateHookForTest(func(phase user.PrefsUpdatePhase, _ string) error {
			if phase == user.PrefsUpdatePhaseBeforeWrite && failFirstWrite.CompareAndSwap(false, true) {
				return injected
			}
			return nil
		})

		rr := request(t, s, "POST", "/v1/account/subscription",
			`{"base_url":"http://x.example","topic":"must-not-persist"}`, accountAuthHeaders())
		require.Equal(t, 500, rr.Code)
		httpErr := toHTTPError(t, rr.Body.String())
		require.Equal(t, errHTTPInternalError.Code, httpErr.Code)

		// The rolled-back update must not be visible through the API or the manager.
		require.Empty(t, getAccountSubscriptions(t, s))
		u, err := s.userManager.User("phil")
		require.NoError(t, err)
		require.Empty(t, u.Prefs.Subscriptions)

		restoreHook() // Fault cleared.

		rr = request(t, s, "POST", "/v1/account/subscription",
			`{"base_url":"http://x.example","topic":"must-persist"}`, accountAuthHeaders())
		require.Equal(t, 200, rr.Code, rr.Body.String())
		subs := getAccountSubscriptions(t, s)
		require.Len(t, subs, 1)
		require.Equal(t, "must-persist", subs[0].Topic)

		// Other preference fields still update and the subscription survives it.
		rr = request(t, s, "PATCH", "/v1/account/settings", `{"language":"fr"}`, accountAuthHeaders())
		require.Equal(t, 200, rr.Code, rr.Body.String())
		account, err := util.UnmarshalJSON[apiAccountResponse](io.NopCloser(
			request(t, s, "GET", "/v1/account", "", accountAuthHeaders()).Body))
		require.NoError(t, err)
		require.Equal(t, "fr", account.Language)
		require.Len(t, account.Subscriptions, 1)
		require.Equal(t, "must-persist", account.Subscriptions[0].Topic)
	})
}

// TestAccount_Subscription_ConcurrentDistinctTopics_Stress fires many parallel
// adds of distinct topics through the real HTTP stack without any injected
// ordering. Every add must succeed and every subscription must survive. This is
// the regression test for the original last-writer-wins overwrite.
func TestAccount_Subscription_ConcurrentDistinctTopics_Stress(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		s := newTestServer(t, newTestConfigWithAuthFile(t, databaseURL))
		defer s.closeDatabases()
		require.NoError(t, s.userManager.AddUser("phil", "phil", user.RoleUser, false))

		const n = 32
		start := make(chan struct{})
		var wg sync.WaitGroup
		codes := make(chan int, n)
		for i := 0; i < n; i++ {
			wg.Add(1)
			topic := fmt.Sprintf("topic-%02d", i)
			go func(topic string) {
				defer wg.Done()
				<-start
				rr := request(t, s, "POST", "/v1/account/subscription",
					fmt.Sprintf(`{"base_url":"http://concurrent.example","topic":%q}`, topic), accountAuthHeaders())
				codes <- rr.Code
			}(topic)
		}
		close(start)
		wg.Wait()
		close(codes)
		for code := range codes {
			require.Equal(t, 200, code)
		}

		subs := getAccountSubscriptions(t, s)
		require.Len(t, subs, n)
		seen := make(map[string]bool, n)
		for _, sub := range subs {
			require.Equal(t, "http://concurrent.example", sub.BaseURL)
			require.False(t, seen[sub.Topic], "duplicate topic %s", sub.Topic)
			seen[sub.Topic] = true
		}
	})
}

// TestAccount_Subscription_ConcurrentSameTopic_Stress hammers one identity with
// many parallel adds: exactly one request wins with 200, all others receive the
// existing 409 conflict response, and the account ends with a single
// subscription.
func TestAccount_Subscription_ConcurrentSameTopic_Stress(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		s := newTestServer(t, newTestConfigWithAuthFile(t, databaseURL))
		defer s.closeDatabases()
		require.NoError(t, s.userManager.AddUser("phil", "phil", user.RoleUser, false))

		const n = 32
		start := make(chan struct{})
		var wg sync.WaitGroup
		codes := make(chan int, n)
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				rr := request(t, s, "POST", "/v1/account/subscription",
					`{"base_url":"http://same.example","topic":"dup"}`, accountAuthHeaders())
				codes <- rr.Code
			}()
		}
		close(start)
		wg.Wait()
		close(codes)

		success, conflicts, other := 0, 0, 0
		for code := range codes {
			switch code {
			case 200:
				success++
			case 409:
				conflicts++
			default:
				other++
				t.Errorf("unexpected status code %d", code)
			}
		}
		require.Equal(t, 1, success)
		require.Equal(t, n-1, conflicts)
		require.Equal(t, 0, other)

		subs := getAccountSubscriptions(t, s)
		require.Len(t, subs, 1)
		require.Equal(t, "http://same.example", subs[0].BaseURL)
		require.Equal(t, "dup", subs[0].Topic)
	})
}
