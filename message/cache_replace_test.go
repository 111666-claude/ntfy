package message_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/message"
	"heckel.io/ntfy/v2/model"
)

// scheduledReplaceMessage builds a scheduled (unpublished) message with an explicit Sequence-ID.
// A future Time keeps published=0 through insertMessageArgs.
func scheduledReplaceMessage(t *testing.T, topic, sequenceID, body string, delay time.Duration) *model.Message {
	t.Helper()
	m := model.NewDefaultMessage(topic, body)
	m.SequenceID = sequenceID
	m.Time = time.Now().Add(delay).Unix()
	return m
}

func replaceAttachment(id, name, url string) *model.Attachment {
	return &model.Attachment{
		Name:    name,
		Type:    "text/plain",
		Size:    1234,
		Expires: time.Now().Add(2 * time.Hour).Unix(),
		URL:     url,
	}
}

// TestCache_ReplaceScheduledBySequenceID_AtomicSuccess covers the happy path of the atomic
// replacement: the old pending plan is returned (so its attachments can be cleaned up after
// commit), the new plan is the only scheduled row, and published history with the same Sequence-ID
// is left untouched.
func TestCache_ReplaceScheduledBySequenceID_AtomicSuccess(t *testing.T) {
	forEachBackend(t, func(t *testing.T, s *message.Cache) {
		old := scheduledReplaceMessage(t, "heartbeat", "beat-seq", "old postponement", time.Hour)
		old.ID = "oldplan000001"
		old.Attachment = replaceAttachment(old.ID, "old.txt", "http://127.0.0.1:12345/file/oldplan000001.txt")
		require.NoError(t, s.AddMessage(old))

		// An already delivered (published) message sharing the Sequence-ID is history, not a plan.
		delivered := model.NewDefaultMessage("heartbeat", "already delivered")
		delivered.SequenceID = "beat-seq"
		delivered.Time = time.Now().Add(-time.Minute).Unix()
		require.NoError(t, s.AddMessage(delivered))

		next := scheduledReplaceMessage(t, "heartbeat", "beat-seq", "new postponement", 2*time.Hour)
		next.Attachment = replaceAttachment(next.ID, "new.txt", "http://127.0.0.1:12345/file/"+next.ID+".txt")
		replacedIDs, err := s.ReplaceScheduledBySequenceID(next)
		require.NoError(t, err)
		require.Equal(t, []string{old.ID}, replacedIDs)

		// Exactly two rows for the key: the published history and the new pending plan.
		all, err := s.Messages("heartbeat", model.SinceAllMessages, true)
		require.NoError(t, err)
		require.Len(t, all, 2)

		pending, err := s.Messages("heartbeat", model.SinceAllMessages, true)
		require.NoError(t, err)
		var plans []*model.Message
		for _, m := range pending {
			if m.ID == next.ID {
				plans = append(plans, m)
			}
		}
		require.Len(t, plans, 1)
		got := plans[0]
		require.Equal(t, next.ID, got.ID)
		require.Equal(t, "new postponement", got.Message)
		require.Equal(t, "beat-seq", got.SequenceID)
		require.NotNil(t, got.Attachment)
		require.Equal(t, "new.txt", got.Attachment.Name)
		require.Equal(t, next.Attachment.URL, got.Attachment.URL)

		// The old plan row is gone.
		_, err = s.Message(old.ID)
		require.ErrorIs(t, err, model.ErrMessageNotFound)

		// The published immediate message is still replayable without scheduled rows.
		published, err := s.Messages("heartbeat", model.SinceAllMessages, false)
		require.NoError(t, err)
		require.Len(t, published, 1)
		require.Equal(t, delivered.ID, published[0].ID)
	})
}

// TestCache_ReplaceScheduledBySequenceID_RollbackOnFailure injects a failure inside the
// replacement transaction (after the delete and insert statements, before commit). The
// transaction must roll the old-plan deletion back: the old row, its fields and attachment
// metadata survive, the new row is absent, and a later replacement after clearing the fault
// succeeds.
func TestCache_ReplaceScheduledBySequenceID_RollbackOnFailure(t *testing.T) {
	forEachBackend(t, func(t *testing.T, s *message.Cache) {
		old := scheduledReplaceMessage(t, "heartbeat", "rollback-seq", "old plan body", time.Hour)
		old.ID = "rollbackold01"
		old.Attachment = replaceAttachment(old.ID, "old-binary.bin", "http://127.0.0.1:12345/file/rollbackold01.bin")
		require.NoError(t, s.AddMessage(old))

		s.SetReplaceHookForTest(func() error { return errors.New("injected cache write failure") })
		failed := scheduledReplaceMessage(t, "heartbeat", "rollback-seq", "failed new plan", 2*time.Hour)
		ids, err := s.ReplaceScheduledBySequenceID(failed)
		require.Error(t, err)
		require.Empty(t, ids)
		s.SetReplaceHookForTest(nil)

		// The old plan is exactly as it was.
		got, err := s.Message(old.ID)
		require.NoError(t, err)
		require.Equal(t, old.Message, got.Message)
		require.Equal(t, old.SequenceID, got.SequenceID)
		require.Equal(t, old.Time, got.Time)
		require.NotNil(t, got.Attachment)
		require.Equal(t, old.Attachment.Name, got.Attachment.Name)
		require.Equal(t, old.Attachment.URL, got.Attachment.URL)

		// The failed new plan never became a row.
		_, err = s.Message(failed.ID)
		require.ErrorIs(t, err, model.ErrMessageNotFound)

		// The scheduled listing contains only the old plan.
		scheduled, err := s.Messages("heartbeat", model.SinceAllMessages, true)
		require.NoError(t, err)
		require.Len(t, scheduled, 1)
		require.Equal(t, old.ID, scheduled[0].ID)

		// The fault is gone: the retry replaces atomically and reports the old ID for cleanup.
		retry := scheduledReplaceMessage(t, "heartbeat", "rollback-seq", "retried new plan", 3*time.Hour)
		replacedIDs, err := s.ReplaceScheduledBySequenceID(retry)
		require.NoError(t, err)
		require.Equal(t, []string{old.ID}, replacedIDs)
		scheduled, err = s.Messages("heartbeat", model.SinceAllMessages, true)
		require.NoError(t, err)
		require.Len(t, scheduled, 1)
		require.Equal(t, retry.ID, scheduled[0].ID)
		require.Equal(t, "retried new plan", scheduled[0].Message)
	})
}

// TestCache_ReplaceScheduledBySequenceID_Concurrent hammers one (topic, Sequence-ID) key with
// concurrent replacements. The process-local serialization plus the partial unique index must
// leave exactly one pending plan; every call succeeds (the heartbeat clients all get 200 at the
// HTTP layer) and the survivor is one of the competing plans.
func TestCache_ReplaceScheduledBySequenceID_Concurrent(t *testing.T) {
	forEachBackend(t, func(t *testing.T, s *message.Cache) {
		const n = 32
		start := make(chan struct{})
		var wg sync.WaitGroup
		errs := make(chan error, n)
		ids := make(map[string]struct{}, n)
		var idsMu sync.Mutex
		for i := 0; i < n; i++ {
			m := scheduledReplaceMessage(t, "concurrent-topic", "concurrent-seq", fmt.Sprintf("concurrent body %03d", i), time.Hour)
			idsMu.Lock()
			ids[m.ID] = struct{}{}
			idsMu.Unlock()
			wg.Add(1)
			go func(m *model.Message) {
				defer wg.Done()
				<-start
				_, err := s.ReplaceScheduledBySequenceID(m)
				errs <- err
			}(m)
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}

		scheduled, err := s.Messages("concurrent-topic", model.SinceAllMessages, true)
		require.NoError(t, err)
		require.Len(t, scheduled, 1, "concurrent replacements left more than one pending plan")
		survivor := scheduled[0]
		require.Equal(t, "concurrent-seq", survivor.SequenceID)
		_, ok := ids[survivor.ID]
		require.True(t, ok, "surviving plan %s is not one of the competing replacements", survivor.ID)
	})
}

// TestCache_ReplaceFailure_OldPlanDeliversAtFixedClock pins the old plan's due time to a fixed
// timestamp (the codebase's deterministic clock control: UpdateMessageTime) after a failed
// replacement. MessagesDue must return the old plan with its attachment metadata, and marking it
// published removes it from the due set: the rollback path preserves actual到期投递.
func TestCache_ReplaceFailure_OldPlanDeliversAtFixedClock(t *testing.T) {
	// A fixed wall-clock instant well before the real clock used by MessagesDue's cutoff.
	fixedDue := time.Date(2025, time.January, 2, 3, 4, 5, 0, time.UTC).Unix()
	forEachBackend(t, func(t *testing.T, s *message.Cache) {
		old := scheduledReplaceMessage(t, "clock-topic", "clock-seq", "the alert that must still fire", time.Hour)
		old.ID = "clockold000001"
		old.Attachment = replaceAttachment(old.ID, "report.pdf", "http://127.0.0.1:12345/file/clockold000001.pdf")
		require.NoError(t, s.AddMessage(old))

		s.SetReplaceHookForTest(func() error { return errors.New("disk on fire") })
		_, err := s.ReplaceScheduledBySequenceID(scheduledReplaceMessage(t, "clock-topic", "clock-seq", "never written", 2*time.Hour))
		require.Error(t, err)
		s.SetReplaceHookForTest(nil)

		// Advance the fixed clock: the old plan is now due at the pinned instant.
		require.NoError(t, s.UpdateMessageTime(old.ID, fixedDue))

		due, err := s.MessagesDue()
		require.NoError(t, err)
		require.Len(t, due, 1)
		require.Equal(t, old.ID, due[0].ID)
		require.Equal(t, fixedDue, due[0].Time)
		require.Equal(t, "the alert that must still fire", due[0].Message)
		require.NotNil(t, due[0].Attachment)
		require.Equal(t, old.Attachment.URL, due[0].Attachment.URL)

		require.NoError(t, s.MarkPublished(due[0]))
		dueAfter, err := s.MessagesDue()
		require.NoError(t, err)
		require.Empty(t, dueAfter)
	})
}
