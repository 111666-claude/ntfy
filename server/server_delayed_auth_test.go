package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	dbtest "heckel.io/ntfy/v2/db/test"
	"heckel.io/ntfy/v2/metrics"
	"heckel.io/ntfy/v2/model"
	"heckel.io/ntfy/v2/user"
	"heckel.io/ntfy/v2/util"
)

// safeRecorder is an httptest.ResponseRecorder whose body access is mutex-serialized. The stream
// handler and the topic fan-out goroutines write to it while the test polls the captured body, so
// plain bytes.Buffer access would race under -race.
type safeRecorder struct {
	*httptest.ResponseRecorder
	mu sync.Mutex
}

func newSafeRecorder() *safeRecorder {
	return &safeRecorder{ResponseRecorder: httptest.NewRecorder()}
}

func (r *safeRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ResponseRecorder.Write(p)
}

func (r *safeRecorder) bodyString() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ResponseRecorder.Body.String()
}

// fixedDelayedDueUnix is the deterministic clock used by every permission-change sample: each
// scheduled row is stamped with this same fixed due time (one minute before the fixed instant
// 2026-11-24 12:00:00 UTC). The due query compares against the wall clock and the stamp is always
// in the past, so a run is deterministic and never sleeps for a real delay. This mirrors the
// established TestServer_PublishAt pattern of backdating via Cache.UpdateMessageTime (test-only).
var fixedDelayedDueUnix = time.Date(2026, time.November, 24, 12, 0, 0, 0, time.UTC).
	Add(-time.Minute).Unix()

func init() {
	// Guard the fixed clock against an environment whose wall clock predates the fixture.
	if fixedDelayedDueUnix >= time.Now().Unix() {
		panic("fixedDelayedDueUnix must be in the past relative to the test clock")
	}
}

// newDelayedAuthServer creates a test server with the user manager (SQLite auth file for the
// sqlite backend, a fresh isolated Postgres schema per scenario for the postgres backend) and the
// given default access policy for topics without an ACL entry.
func newDelayedAuthServer(t *testing.T, databaseURL string, defaultAccess user.Permission) *Server {
	t.Helper()
	if databaseURL != "" {
		// The matrix runs many scenarios inside one forEachBackend closure, while forEachBackend
		// hands out a single schema for the whole backend subtest. Give every scenario its own
		// schema so fixed usernames (phil/alice/bob) and ACL rows cannot collide across scenarios.
		databaseURL = dbtest.CreateTestPostgresSchema(t)
	}
	conf := newTestConfigWithAuthFile(t, databaseURL)
	conf.AuthDefault = defaultAccess
	return newTestServer(t, conf)
}

// scheduleFixedDelayed publishes a message with a one-hour delay through the real HTTP chain
// (including the publish-time write authorization) and then pins its due time to the fixed clock.
// It returns the stored message.
func scheduleFixedDelayed(t *testing.T, s *Server, topic, body string, headers map[string]string) *model.Message {
	t.Helper()
	h := map[string]string{"In": "1h"}
	for k, v := range headers {
		h[k] = v
	}
	rr := request(t, s, http.MethodPut, "/"+topic, body, h)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	m := toMessage(t, rr.Body.String())
	require.Equal(t, body, m.Message)
	// m.User is json:"-", so the JSON response does not carry the publisher identity; the stored
	// row does (the publish handler sets Message.User from the authenticated visitor).
	require.NoError(t, s.messageCache.UpdateMessageTime(m.ID, fixedDelayedDueUnix))
	return m
}

// openStream opens a JSON event stream on topic with the given request headers and returns the
// recorder plus a stop function that cancels the stream and returns every live message event the
// recorder captured.
func openStream(t *testing.T, s *Server, topic string, headers map[string]string) (*safeRecorder, func() []*model.Message) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	rr := newSafeRecorder()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/"+topic+"/json", nil)
	require.NoError(t, err)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	done := make(chan struct{})
	go func() {
		s.handle(rr, req)
		close(done)
	}()
	time.Sleep(250 * time.Millisecond) // Subscription registration + initial open event flush

	stop := func() []*model.Message {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("stream handler did not return after cancellation")
		}
		return recordedMessageEvents(t, rr)
	}
	return rr, stop
}

// openAdminStream opens a JSON event stream authenticated as the admin user. The admin always has
// read access, so the stream stays registered across every permission change and acts as a neutral
// push detector for the delayed sender's fan-out.
func openAdminStream(t *testing.T, s *Server, topic, adminName, adminPass string) (*safeRecorder, func() []*model.Message) {
	t.Helper()
	return openStream(t, s, topic, map[string]string{
		"Authorization": util.BasicAuth(adminName, adminPass),
	})
}

func recordedMessageEvents(t *testing.T, rr *safeRecorder) []*model.Message {
	t.Helper()
	var events []*model.Message
	for _, line := range strings.Split(rr.bodyString(), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var m model.Message
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			continue // Non-JSON line (should not happen for /json); ignore
		}
		if m.Event == model.MessageEvent {
			events = append(events, &m)
		}
	}
	return events
}

// waitForStreamBody polls the recorder until the given marker appears in a streamed message.
func waitForStreamBody(t *testing.T, rr *safeRecorder, marker string) {
	t.Helper()
	waitFor(t, func() bool {
		return strings.Contains(rr.bodyString(), marker)
	})
}

// assertNoStreamPush settles any asynchronous fan-out and asserts the marker never reached the
// observer stream. The settle window is only a regression net: with the gate in place no dispatch
// is started for a denied message, so there is nothing to wait for.
func assertNoStreamPush(t *testing.T, rr *safeRecorder, marker string) {
	t.Helper()
	time.Sleep(500 * time.Millisecond)
	require.NotContains(t, rr.bodyString(), marker,
		"a scheduled message whose publisher lost access was pushed to a live subscriber")
}

func cancelledMetricValue(reason string) float64 {
	return testutil.ToFloat64(metrics.DelayedMessagesCancelled.WithLabelValues(reason))
}

// assertScheduledRowCancelled asserts the due row was removed (the plan was stopped) and that a
// second sender run does not resurrect or redeliver it.
func assertScheduledRowCancelled(t *testing.T, s *Server, m *model.Message, reason string, metricBefore float64) {
	t.Helper()
	_, err := s.messageCache.Message(m.ID)
	require.ErrorIs(t, err, model.ErrMessageNotFound, "cancelled scheduled row must be deleted")
	require.Equal(t, metricBefore+1, cancelledMetricValue(reason), "cancellation metric must increment once")

	// A further run must not find the row and must not deliver anything.
	require.NoError(t, s.sendDelayedMessages())
	_, err = s.messageCache.Message(m.ID)
	require.ErrorIs(t, err, model.ErrMessageNotFound)
}

// TestServer_DelayedMessage_AuthorizationRecheck is the core guarantee: for every permission-change
// sample, a due scheduled message is re-authorized against current state before delivery. Revoked
// write, a locked-down default, a topic transferred to another account, and deleted accounts all
// stop the plan with zero pushes; unchanged authorization and the new owner keep delivering.
func TestServer_DelayedMessage_AuthorizationRecheck(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		const topic = "secret-topic"
		const admin = "phil"

		// Sample 1: write access downgraded to read-only after scheduling.
		t.Run("write_downgraded_to_readonly", func(t *testing.T) {
			s := newDelayedAuthServer(t, databaseURL, user.PermissionDenyAll)
			require.NoError(t, s.userManager.AddUser(admin, "phil", user.RoleAdmin, false))
			require.NoError(t, s.userManager.AddUser("alice", "alice", user.RoleUser, false))
			require.NoError(t, s.userManager.AllowAccess("alice", topic, user.PermissionReadWrite))

			rr, stop := openAdminStream(t, s, topic, admin, "phil")
			m := scheduleFixedDelayed(t, s, topic, "alice downgraded marker", map[string]string{
				"Authorization": util.BasicAuth("alice", "alice"),
			})
			before := cancelledMetricValue(delayedCancelReasonWriteDenied)

			// Admin downgrades alice's grant to read-only (upsert overwrites the RW entry).
			require.NoError(t, s.userManager.AllowAccess("alice", topic, user.PermissionRead))

			require.NoError(t, s.sendDelayedMessages())
			assertNoStreamPush(t, rr, "alice downgraded marker")
			events := stop()
			for _, ev := range events {
				require.NotEqual(t, "alice downgraded marker", ev.Message)
			}
			assertScheduledRowCancelled(t, s, m, delayedCancelReasonWriteDenied, before)
		})

		// Sample 2: all ACL entries for the publisher removed under deny-all default.
		t.Run("access_reset_under_deny_all", func(t *testing.T) {
			s := newDelayedAuthServer(t, databaseURL, user.PermissionDenyAll)
			require.NoError(t, s.userManager.AddUser(admin, "phil", user.RoleAdmin, false))
			require.NoError(t, s.userManager.AddUser("alice", "alice", user.RoleUser, false))
			require.NoError(t, s.userManager.AllowAccess("alice", topic, user.PermissionReadWrite))

			rr, stop := openAdminStream(t, s, topic, admin, "phil")
			m := scheduleFixedDelayed(t, s, topic, "alice reset marker", map[string]string{
				"Authorization": util.BasicAuth("alice", "alice"),
			})
			before := cancelledMetricValue(delayedCancelReasonWriteDenied)

			require.NoError(t, s.userManager.ResetAccess("alice", topic))

			require.NoError(t, s.sendDelayedMessages())
			assertNoStreamPush(t, rr, "alice reset marker")
			events := stop()
			require.Empty(t, events) // Admin observer received no live message at all
			assertScheduledRowCancelled(t, s, m, delayedCancelReasonWriteDenied, before)
		})

		// Sample 3: admin transfers the topic to bob (reservation + Everyone deny) and removes
		// alice's access. Alice's stale schedule is blocked; bob's own scheduled message to the
		// now-owned topic still delivers (normal scheduling for the current owner is preserved).
		t.Run("topic_transferred_to_another_user", func(t *testing.T) {
			s := newDelayedAuthServer(t, databaseURL, user.PermissionDenyAll)
			require.NoError(t, s.userManager.AddUser(admin, "phil", user.RoleAdmin, false))
			require.NoError(t, s.userManager.AddUser("alice", "alice", user.RoleUser, false))
			require.NoError(t, s.userManager.AddUser("bob", "bob", user.RoleUser, false))
			require.NoError(t, s.userManager.AllowAccess("alice", topic, user.PermissionReadWrite))

			rr, stop := openAdminStream(t, s, topic, admin, "phil")
			aliceMsg := scheduleFixedDelayed(t, s, topic, "alice transferred marker", map[string]string{
				"Authorization": util.BasicAuth("alice", "alice"),
			})
			deniedBefore := cancelledMetricValue(delayedCancelReasonWriteDenied)

			// Transfer: reserve the topic for bob with everyone denied, and revoke alice.
			require.NoError(t, s.userManager.AddReservation("bob", topic, user.PermissionDenyAll, 0))
			require.NoError(t, s.userManager.ResetAccess("alice", topic))

			// The new owner schedules a fresh delayed message after the transfer.
			bobMsg := scheduleFixedDelayed(t, s, topic, "bob new owner marker", map[string]string{
				"Authorization": util.BasicAuth("bob", "bob"),
			})

			require.NoError(t, s.sendDelayedMessages())

			// Bob's message is delivered live; alice's never is.
			waitForStreamBody(t, rr, "bob new owner marker")
			assertNoStreamPush(t, rr, "alice transferred marker")
			events := stop()
			var bodies []string
			for _, ev := range events {
				bodies = append(bodies, ev.Message)
			}
			require.Contains(t, bodies, "bob new owner marker")
			require.NotContains(t, bodies, "alice transferred marker")

			// Alice's row is cancelled with the denied reason; bob's row is published.
			assertScheduledRowCancelled(t, s, aliceMsg, delayedCancelReasonWriteDenied, deniedBefore)
			_, err := s.messageCache.Message(bobMsg.ID)
			require.NoError(t, err) // Bob's message row remains (now marked published)
			poll := request(t, s, http.MethodGet, "/"+topic+"/json?poll=1", "", map[string]string{
				"Authorization": util.BasicAuth(admin, "phil"),
			})
			require.Equal(t, http.StatusOK, poll.Code)
			pollMessages := toMessages(t, poll.Body.String())
			var pollBodies []string
			for _, pm := range pollMessages {
				pollBodies = append(pollBodies, pm.Message)
			}
			require.Contains(t, pollBodies, "bob new owner marker")
			require.NotContains(t, pollBodies, "alice transferred marker")
		})

		// Sample 4: the publisher's account is soft-deleted (self-service deletion marks the row
		// deleted and wipes access tokens/ACLs; the row is hard-removed later by the reaper).
		t.Run("account_soft_deleted", func(t *testing.T) {
			s := newDelayedAuthServer(t, databaseURL, user.PermissionReadWrite) // Open default must not rescue a deleted account
			require.NoError(t, s.userManager.AddUser(admin, "phil", user.RoleAdmin, false))
			require.NoError(t, s.userManager.AddUser("alice", "alice", user.RoleUser, false))
			require.NoError(t, s.userManager.AllowAccess("alice", topic, user.PermissionReadWrite))

			rr, stop := openAdminStream(t, s, topic, admin, "phil")
			m := scheduleFixedDelayed(t, s, topic, "alice soft-deleted marker", map[string]string{
				"Authorization": util.BasicAuth("alice", "alice"),
			})
			deletedBefore := cancelledMetricValue(delayedCancelReasonUserDeleted)

			alice, err := s.userManager.User("alice")
			require.NoError(t, err)
			require.NoError(t, s.userManager.MarkUserRemoved(alice))

			require.NoError(t, s.sendDelayedMessages())
			assertNoStreamPush(t, rr, "alice soft-deleted marker")
			events := stop()
			require.Empty(t, events)
			assertScheduledRowCancelled(t, s, m, delayedCancelReasonUserDeleted, deletedBefore)
		})

		// Sample 5: the publisher's account is hard-deleted (admin RemoveUser); UserByID returns
		// ErrUserNotFound, which is a definitive account-gone state, not a store failure.
		t.Run("account_hard_deleted", func(t *testing.T) {
			s := newDelayedAuthServer(t, databaseURL, user.PermissionDenyAll)
			require.NoError(t, s.userManager.AddUser(admin, "phil", user.RoleAdmin, false))
			require.NoError(t, s.userManager.AddUser("alice", "alice", user.RoleUser, false))
			require.NoError(t, s.userManager.AllowAccess("alice", topic, user.PermissionReadWrite))

			rr, stop := openAdminStream(t, s, topic, admin, "phil")
			m := scheduleFixedDelayed(t, s, topic, "alice hard-deleted marker", map[string]string{
				"Authorization": util.BasicAuth("alice", "alice"),
			})
			deletedBefore := cancelledMetricValue(delayedCancelReasonUserDeleted)

			require.NoError(t, s.userManager.RemoveUser("alice"))

			require.NoError(t, s.sendDelayedMessages())
			assertNoStreamPush(t, rr, "alice hard-deleted marker")
			events := stop()
			require.Empty(t, events)
			assertScheduledRowCancelled(t, s, m, delayedCancelReasonUserDeleted, deletedBefore)
		})

		// Sample 6: an anonymous publisher scheduled while the default was open; the topic is
		// later locked to read-only for Everyone. The stale anonymous schedule is cancelled.
		t.Run("anonymous_write_lockdown", func(t *testing.T) {
			s := newDelayedAuthServer(t, databaseURL, user.PermissionReadWrite)
			require.NoError(t, s.userManager.AddUser(admin, "phil", user.RoleAdmin, false))

			rr, stop := openAdminStream(t, s, topic, admin, "phil")
			m := scheduleFixedDelayed(t, s, topic, "anonymous lockdown marker", nil) // No auth: anonymous publisher
			stored, err := s.messageCache.Message(m.ID)
			require.NoError(t, err)
			require.Equal(t, "", stored.User, "anonymous schedule must be stored without a publisher user")
			before := cancelledMetricValue(delayedCancelReasonWriteDenied)

			require.NoError(t, s.userManager.AllowAccess(user.Everyone, topic, user.PermissionRead))

			require.NoError(t, s.sendDelayedMessages())
			assertNoStreamPush(t, rr, "anonymous lockdown marker")
			events := stop()
			require.Empty(t, events)
			assertScheduledRowCancelled(t, s, m, delayedCancelReasonWriteDenied, before)
		})

		// Control A: unchanged authorization delivers exactly once, and a second run is a no-op.
		t.Run("authorized_user_delivers_once", func(t *testing.T) {
			s := newDelayedAuthServer(t, databaseURL, user.PermissionDenyAll)
			require.NoError(t, s.userManager.AddUser(admin, "phil", user.RoleAdmin, false))
			require.NoError(t, s.userManager.AddUser("alice", "alice", user.RoleUser, false))
			require.NoError(t, s.userManager.AllowAccess("alice", topic, user.PermissionReadWrite))

			rr, stop := openAdminStream(t, s, topic, admin, "phil")
			m := scheduleFixedDelayed(t, s, topic, "alice still allowed marker", map[string]string{
				"Authorization": util.BasicAuth("alice", "alice"),
			})
			require.NoError(t, s.sendDelayedMessages())
			waitForStreamBody(t, rr, "alice still allowed marker")
			// Second tick must not deliver or duplicate.
			require.NoError(t, s.sendDelayedMessages())
			time.Sleep(300 * time.Millisecond)
			events := stop()
			var matching int
			for _, ev := range events {
				if ev.Message == "alice still allowed marker" {
					matching++
				}
			}
			require.Equal(t, 1, matching, "delayed message must be pushed exactly once")
			_ = m
		})

		// Control B: anonymous publisher on a public topic with an explicit Everyone RW entry.
		t.Run("anonymous_public_topic_delivers", func(t *testing.T) {
			s := newDelayedAuthServer(t, databaseURL, user.PermissionDenyAll)
			require.NoError(t, s.userManager.AddUser(admin, "phil", user.RoleAdmin, false))
			require.NoError(t, s.userManager.AllowAccess(user.Everyone, topic, user.PermissionReadWrite))

			rr, stop := openAdminStream(t, s, topic, admin, "phil")
			scheduleFixedDelayed(t, s, topic, "anonymous public marker", nil)
			require.NoError(t, s.sendDelayedMessages())
			waitForStreamBody(t, rr, "anonymous public marker")
			events := stop()
			var found bool
			for _, ev := range events {
				if ev.Message == "anonymous public marker" {
					found = true
				}
			}
			require.True(t, found)
		})

		// Control C: an admin publisher is always authorized, even without any ACL entry.
		t.Run("admin_publisher_delivers", func(t *testing.T) {
			s := newDelayedAuthServer(t, databaseURL, user.PermissionDenyAll)
			require.NoError(t, s.userManager.AddUser(admin, "phil", user.RoleAdmin, false))

			rr, stop := openAdminStream(t, s, topic, admin, "phil")
			scheduleFixedDelayed(t, s, topic, "admin publisher marker", map[string]string{
				"Authorization": util.BasicAuth("phil", "phil"),
			})
			require.NoError(t, s.sendDelayedMessages())
			waitForStreamBody(t, rr, "admin publisher marker")
			events := stop()
			var found bool
			for _, ev := range events {
				if ev.Message == "admin publisher marker" {
					found = true
				}
			}
			require.True(t, found)
		})
	})
}

// TestServer_DelayedMessage_NoAuthManager_StillDelivers covers deployments without access control
// at all (no auth-file and no database): the gate short-circuits to allowed, preserving the
// historical delayed-sender behavior (see TestServer_PublishAt).
func TestServer_DelayedMessage_NoAuthManager_StillDelivers(t *testing.T) {
	s := newTestServer(t, newTestConfig(t, ""))
	require.Nil(t, s.userManager)

	rr, stop := openStream(t, s, "open-topic", nil)

	m := scheduleFixedDelayed(t, s, "open-topic", "no-auth marker", nil)
	_ = m
	require.NoError(t, s.sendDelayedMessages())
	waitForStreamBody(t, rr, "no-auth marker")
	events := stop()
	var found bool
	for _, ev := range events {
		if ev.Message == "no-auth marker" {
			found = true
		}
	}
	require.True(t, found)
}

// TestServer_DelayedMessage_Cancelled_AuditRecord verifies the auditable status of a terminal
// cancellation: a log event at info/warn level carries the stable reason and message/topic ids.
// The package TestMain runs at Error level, so captureLog temporarily raises the level (and
// restores it afterwards, like the other log-capture tests).
func TestServer_DelayedMessage_Cancelled_AuditRecord(t *testing.T) {
	s := newDelayedAuthServer(t, "", user.PermissionDenyAll)
	require.NoError(t, s.userManager.AddUser("alice", "alice", user.RoleUser, false))
	require.NoError(t, s.userManager.AllowAccess("alice", "audit-topic", user.PermissionReadWrite))

	m := scheduleFixedDelayed(t, s, "audit-topic", "audit marker", map[string]string{
		"Authorization": util.BasicAuth("alice", "alice"),
	})

	audit := captureLog(t, func() {
		require.NoError(t, s.userManager.ResetAccess("alice", "audit-topic"))
		require.NoError(t, s.sendDelayedMessages())
	})

	require.Contains(t, audit, "delayed_cancelled=true")
	require.Contains(t, audit, "delayed_cancel_reason=write_permission_denied")
	require.Contains(t, audit, "message_id="+m.ID)
	require.Contains(t, audit, "topic=audit-topic")
	require.Contains(t, audit, "tag=publish")

	_, err := s.messageCache.Message(m.ID)
	require.ErrorIs(t, err, model.ErrMessageNotFound)
}

// TestServer_DelayedMessage_PermissionStoreOutage_FailClosedAndRecover proves the tri-state
// handling of a permission-store failure: while the user database is unavailable the message is
// neither denied (no cancellation, row retained) nor delivered; once the store is reopened the
// next run re-evaluates the still-valid grant and delivers.
func TestServer_DelayedMessage_PermissionStoreOutage_FailClosedAndRecover(t *testing.T) {
	conf := newTestConfigWithAuthFile(t, "")
	conf.AuthDefault = user.PermissionDenyAll
	s := newTestServer(t, conf)
	require.NoError(t, s.userManager.AddUser("alice", "alice", user.RoleUser, false))
	require.NoError(t, s.userManager.AllowAccess("alice", "outage-topic", user.PermissionReadWrite))

	// The cancellation metric is process-global; snapshot before this test's flow and assert
	// this test never cancels anything (outage -> retry -> authorized delivery).
	deniedMetricBefore := cancelledMetricValue(delayedCancelReasonWriteDenied)
	deletedMetricBefore := cancelledMetricValue(delayedCancelReasonUserDeleted)

	// Alice's own read stream is the push detector for the outage/recovery sequence.
	rr, stop := openStream(t, s, "outage-topic", map[string]string{
		"Authorization": util.BasicAuth("alice", "alice"),
	})

	m := scheduleFixedDelayed(t, s, "outage-topic", "outage recovery marker", map[string]string{
		"Authorization": util.BasicAuth("alice", "alice"),
	})

	// Simulate a permission/account store outage by closing the user database handle.
	require.NoError(t, s.userManager.Close())

	// Two ticks while the store is down: the gate must error per message, skip delivery and
	// skip cancellation. sendDelayedMessages itself keeps returning nil (per-message errors are
	// logged, matching the existing dispatch-error handling). Capture the WARN log at the
	// package's Error-level TestMain baseline by using captureLog (it raises and restores level).
	logs := captureLog(t, func() {
		require.NoError(t, s.sendDelayedMessages())
		require.NoError(t, s.sendDelayedMessages())
	})
	time.Sleep(500 * time.Millisecond)
	require.NotContains(t, rr.bodyString(), "outage recovery marker",
		"must not deliver while the permission store is unavailable")
	require.Contains(t, logs, "Error re-checking permissions for delayed message")

	// The scheduled row is still present and unpublished (not cancelled, not published).
	got, err := s.messageCache.Message(m.ID)
	require.NoError(t, err)
	require.Equal(t, m.ID, got.ID)

	// Recover the store by opening the same auth database with a fresh manager.
	userDB, err := user.OpenSQLite(conf.AuthFile)
	require.NoError(t, err)
	recovered, err := user.NewSQLiteManager(userDB, conf.AuthStartupQueries, &user.Config{
		Filename:       conf.AuthFile,
		StartupQueries: conf.AuthStartupQueries,
		DefaultAccess:  conf.AuthDefault,
		BcryptCost:     conf.AuthBcryptCost,
	})
	require.NoError(t, err)
	s.userManager = recovered // The server's delayed path uses s.userManager; Stop closes this one

	// The grant persisted; the next run authorizes and delivers exactly once.
	require.NoError(t, s.sendDelayedMessages())
	waitForStreamBody(t, rr, "outage recovery marker")
	events := stop()
	var matching int
	for _, ev := range events {
		if ev.Message == "outage recovery marker" {
			matching++
		}
	}
	require.Equal(t, 1, matching)

	// The outage period and the successful recovery must not have produced any cancellation.
	require.Equal(t, deniedMetricBefore, cancelledMetricValue(delayedCancelReasonWriteDenied))
	require.Equal(t, deletedMetricBefore, cancelledMetricValue(delayedCancelReasonUserDeleted))
}
