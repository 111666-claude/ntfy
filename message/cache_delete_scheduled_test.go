package message_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"heckel.io/ntfy/v2/message"
	"heckel.io/ntfy/v2/model"
)

// TestCache_DeleteScheduledMessage covers the terminal cancellation primitive used by the delayed
// sender's permission re-check: only an unpublished row with the given mid is removed, the
// deleted id is returned, a second removal is a no-op, and an already published row is preserved.
func TestCache_DeleteScheduledMessage(t *testing.T) {
	forEachBackend(t, func(t *testing.T, c *message.Cache) {
		// A future time makes the insert store the row as published = 0 (see insertMessageArgs),
		// exactly like a real scheduled message created with an In/X-Delay delay.
		scheduled := model.NewDefaultMessage("secret", "scheduled body")
		scheduled.Time = time.Now().Add(time.Hour).Unix()
		require.NoError(t, c.AddMessage(scheduled))

		published := model.NewDefaultMessage("secret", "published body")
		published.Time = 1_700_000_001
		require.NoError(t, c.AddMessage(published))
		require.NoError(t, c.MarkPublished(published))

		// Unknown id: no deletion, empty result, no error.
		deleted, err := c.DeleteScheduledMessage("does-not-exist")
		require.NoError(t, err)
		require.Equal(t, "", deleted)

		// The published row must not be removed by the scheduled-only delete.
		deleted, err = c.DeleteScheduledMessage(published.ID)
		require.NoError(t, err)
		require.Equal(t, "", deleted)
		got, err := c.Message(published.ID)
		require.NoError(t, err)
		require.Equal(t, "published body", got.Message)

		// The unpublished row is removed and its id returned.
		deleted, err = c.DeleteScheduledMessage(scheduled.ID)
		require.NoError(t, err)
		require.Equal(t, scheduled.ID, deleted)
		_, err = c.Message(scheduled.ID)
		require.ErrorIs(t, err, model.ErrMessageNotFound)

		// Idempotent: a second cancellation finds nothing.
		deleted, err = c.DeleteScheduledMessage(scheduled.ID)
		require.NoError(t, err)
		require.Equal(t, "", deleted)

		// The published message is still the only readable history for the topic.
		msgs, err := c.Messages("secret", model.SinceAllMessages, false)
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		require.Equal(t, "published body", msgs[0].Message)
	})
}
