package server

import (
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"heckel.io/ntfy/v2/model"
)

// fixedAtomicReplaceClock is a pinned instant in the past relative to the wall clock the
// delayed sender uses (MessagesDue cutoff). Pinning a replaced plan's time to it makes due
// delivery deterministic instead of relying on "now + small offset".
var fixedAtomicReplaceClock = time.Date(2025, time.January, 2, 3, 4, 5, 0, time.UTC).Unix()

// atomicReplacePayload returns a >4096-byte UTF-8 body carrying a recognizable marker, so the
// publish path stores it as an attachment keyed by the message ID and the bytes can be read
// back from disk or the /file endpoint.
func atomicReplacePayload(marker string) string {
	return strings.Repeat(marker+"-0123456789ABCDEF ", 220) // ~8 KB
}

func atomicReplaceScheduledPoll(t *testing.T, s *Server, topic string) []*model.Message {
	t.Helper()
	rr := request(t, s, "GET", "/"+topic+"/json?poll=1&scheduled=1", "", nil)
	require.Equal(t, 200, rr.Code, rr.Body.String())
	return toMessages(t, rr.Body.String())
}

func atomicReplaceReadFile(t *testing.T, s *Server, id string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(s.config.AttachmentCacheDir, id))
	require.NoError(t, err)
	return string(b)
}

// TestServer_AtomicScheduledReplace_FailureRollsBackAndDeliversOldPlan drives the real HTTP
// publish chain with a fault injected inside the replacement transaction. The failed
// replacement must return 500, leave the old scheduled plan (and its attachment bytes) exactly
// as published, and after the fixed clock brings it due the delayed sender must deliver the old
// message and its attachment must still be downloadable.
func TestServer_AtomicScheduledReplace_FailureRollsBackAndDeliversOldPlan(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		s := newTestServer(t, newTestConfig(t, databaseURL))
		topic, seq := "heartbeat-rollback", "beat-seq"

		// 1. The heartbeat's first postponed alert, WITH an uploaded attachment.
		oldMarker := "OLD-PLAN-ATTACHMENT-MARKER"
		oldBody := atomicReplacePayload(oldMarker)
		rr := request(t, s, "PUT", "/"+topic+"/"+seq+"?delay=1h", oldBody, nil)
		require.Equal(t, 200, rr.Code, rr.Body.String())
		oldMsg := toMessage(t, rr.Body.String())
		require.Equal(t, seq, oldMsg.SequenceID)
		require.NotNil(t, oldMsg.Attachment)
		oldFile := filepath.Join(s.config.AttachmentCacheDir, oldMsg.ID)
		require.FileExists(t, oldFile)
		require.Contains(t, atomicReplaceReadFile(t, s, oldMsg.ID), oldMarker)

		// Capture the delayed delivery through a real topic subscriber.
		topics, err := s.topicsFromIDs(nil, topic)
		require.NoError(t, err)
		delivered := make(chan *model.Message, 1)
		subID := topics[0].Subscribe(func(_ *visitor, m *model.Message) error {
			delivered <- m
			return nil
		}, nil, func() {})
		t.Cleanup(func() { topics[0].Unsubscribe(subID) })

		// 2. Fault injection: the replacement transaction fails (as a cache write failure would).
		faultErr := errors.New("injected replacement cache failure")
		s.messageCache.SetReplaceHookForTest(func() error { return faultErr })

		newMarker := "FAILED-NEW-PLAN-MARKER"
		failedBody := atomicReplacePayload(newMarker)
		failedRR := request(t, s, "PUT", "/"+topic+"/"+seq+"?delay=2h", failedBody, nil)
		require.Equal(t, 500, failedRR.Code)
		s.messageCache.SetReplaceHookForTest(nil)

		// 3. Rollback: exactly the old plan remains, with its identity and attachment.
		msgs := atomicReplaceScheduledPoll(t, s, topic)
		require.Len(t, msgs, 1)
		require.Equal(t, oldMsg.ID, msgs[0].ID)
		require.Equal(t, seq, msgs[0].SequenceID)
		require.NotNil(t, msgs[0].Attachment)
		require.Equal(t, oldMsg.Attachment.URL, msgs[0].Attachment.URL)

		// The old attachment file was never removed (cleanup happens only after commit).
		require.FileExists(t, oldFile)
		require.Contains(t, atomicReplaceReadFile(t, s, oldMsg.ID), oldMarker)

		// 4. Fixed clock: pin the old plan to the deterministic due instant and run the sender.
		require.NoError(t, s.messageCache.UpdateMessageTime(oldMsg.ID, fixedAtomicReplaceClock))
		require.NoError(t, s.sendDelayedMessages())

		select {
		case got := <-delivered:
			require.Equal(t, oldMsg.ID, got.ID, "the rolled-back old plan must be the one delivered")
			require.Equal(t, seq, got.SequenceID)
			require.NotNil(t, got.Attachment)
			require.Equal(t, oldMsg.Attachment.URL, got.Attachment.URL)
		case <-time.After(10 * time.Second):
			t.Fatal("old scheduled plan was not delivered after the failed replacement")
		}

		// 5. The old attachment is still served end-to-end over HTTP after delivery.
		fileRR := request(t, s, "GET", "/file/"+oldMsg.ID, "", nil)
		require.Equal(t, 200, fileRR.Code)
		require.Contains(t, fileRR.Body.String(), oldMarker)

		// The old plan is now marked published and appears in the normal (non-scheduled) replay.
		pollRR := request(t, s, "GET", "/"+topic+"/json?poll=1", "", nil)
		require.Equal(t, 200, pollRR.Code)
		polled := toMessages(t, pollRR.Body.String())
		require.Len(t, polled, 1)
		require.Equal(t, oldMsg.ID, polled[0].ID)
	})
}

// TestServer_AtomicScheduledReplace_AttachmentCleanupAfterCommit uses a barrier inside the
// replacement transaction (after delete+insert, before commit) to prove the superseded plan's
// attachment is removed only after the new plan committed: while the transaction is held open
// the old file still exists and the scheduled poll still shows the old plan; once released and
// the request succeeds, exactly the new plan remains and the old attachment is gone while the
// new one is present.
func TestServer_AtomicScheduledReplace_AttachmentCleanupAfterCommit(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		s := newTestServer(t, newTestConfig(t, databaseURL))
		topic, seq := "heartbeat-timing", "timing-seq"

		oldMarker := "TIMING-OLD-ATTACHMENT"
		oldRR := request(t, s, "PUT", "/"+topic+"/"+seq+"?delay=1h", atomicReplacePayload(oldMarker), nil)
		require.Equal(t, 200, oldRR.Code, oldRR.Body.String())
		oldMsg := toMessage(t, oldRR.Body.String())
		oldFile := filepath.Join(s.config.AttachmentCacheDir, oldMsg.ID)
		require.FileExists(t, oldFile)

		inside := make(chan struct{})
		release := make(chan struct{})
		var barrierOnce sync.Once
		s.messageCache.SetReplaceHookForTest(func() error {
			barrierOnce.Do(func() { close(inside) })
			select {
			case <-release:
				return nil
			case <-time.After(30 * time.Second):
				return errors.New("attachment timing barrier timeout")
			}
		})
		t.Cleanup(func() {
			select {
			case <-release:
			default:
				close(release)
			}
			s.messageCache.SetReplaceHookForTest(nil)
		})

		newMarker := "TIMING-NEW-ATTACHMENT"
		newBody := atomicReplacePayload(newMarker)
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			done <- request(t, s, "PUT", "/"+topic+"/"+seq+"?delay=2h", newBody, nil)
		}()

		select {
		case <-inside:
		case <-time.After(10 * time.Second):
			t.Fatal("replacement transaction never reached the pre-commit barrier")
		}

		// The transaction is uncommitted: the old plan is still the visible pending plan and its
		// attachment file has not been removed yet (cleanup runs only after Replace returns).
		msgs := atomicReplaceScheduledPoll(t, s, topic)
		require.Len(t, msgs, 1)
		require.Equal(t, oldMsg.ID, msgs[0].ID)
		require.FileExists(t, oldFile)
		require.Contains(t, atomicReplaceReadFile(t, s, oldMsg.ID), oldMarker)

		// Let the transaction commit and the handler proceed to attachment cleanup.
		close(release)
		var newRR *httptest.ResponseRecorder
		select {
		case newRR = <-done:
		case <-time.After(15 * time.Second):
			t.Fatal("replacement request did not complete after releasing the barrier")
		}
		require.Equal(t, 200, newRR.Code, newRR.Body.String())
		newMsg := toMessage(t, newRR.Body.String())
		require.NotEqual(t, oldMsg.ID, newMsg.ID)
		s.messageCache.SetReplaceHookForTest(nil)

		// Success: only the new plan remains...
		msgs = atomicReplaceScheduledPoll(t, s, topic)
		require.Len(t, msgs, 1)
		require.Equal(t, newMsg.ID, msgs[0].ID)
		// ...the old attachment was cleaned up after commit...
		require.Eventually(t, func() bool {
			_, err := os.Stat(oldFile)
			return os.IsNotExist(err)
		}, 5*time.Second, 20*time.Millisecond, "old attachment was not removed after committed replacement")
		// ...and the new attachment is in place and readable.
		newFile := filepath.Join(s.config.AttachmentCacheDir, newMsg.ID)
		require.FileExists(t, newFile)
		require.Contains(t, atomicReplaceReadFile(t, s, newMsg.ID), newMarker)
	})
}

// TestServer_AtomicScheduledReplace_ConcurrentHTTP fires many simultaneous replacement requests
// for one topic + Sequence-ID through the real HTTP stack. Every request must succeed and the
// scheduled set must converge on exactly one pending plan (the last serialized replacement).
func TestServer_AtomicScheduledReplace_ConcurrentHTTP(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		conf := newTestConfig(t, databaseURL)
		conf.VisitorRequestLimitBurst = 10000 // The test fires one burst of same-IP requests
		s := newTestServer(t, conf)
		topic, seq := "heartbeat-concurrent", "shared-seq"

		const n = 24
		start := make(chan struct{})
		var wg sync.WaitGroup
		codes := make(chan int, n)
		bodySet := make(map[string]struct{}, n)
		var bodiesMu sync.Mutex
		for i := 0; i < n; i++ {
			body := fmt.Sprintf("concurrent heartbeat postponement %02d", i)
			bodiesMu.Lock()
			bodySet[body] = struct{}{}
			bodiesMu.Unlock()
			wg.Add(1)
			go func(i int, body string) {
				defer wg.Done()
				<-start
				rr := request(t, s, "PUT", "/"+topic+"/"+seq+"?delay=1h", body, nil)
				codes <- rr.Code
			}(i, body)
		}
		close(start)
		wg.Wait()
		close(codes)
		for code := range codes {
			require.Equal(t, 200, code, "a concurrent replacement request failed")
		}

		msgs := atomicReplaceScheduledPoll(t, s, topic)
		require.Len(t, msgs, 1, "concurrent HTTP replacements left multiple pending plans")
		survivor := msgs[0]
		require.Equal(t, seq, survivor.SequenceID)
		bodiesMu.Lock()
		_, known := bodySet[survivor.Message]
		bodiesMu.Unlock()
		require.True(t, known, "surviving body %q is not one of the competing replacements", survivor.Message)

		// The cache itself agrees: exactly one unpublished row for the key.
		all, err := s.messageCache.Messages(topic, model.SinceAllMessages, true)
		require.NoError(t, err)
		require.Len(t, all, 1)
		require.Equal(t, survivor.ID, all[0].ID)
	})
}
