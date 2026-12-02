package message

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/db"
	"heckel.io/ntfy/v2/db/pg"
	dbtest "heckel.io/ntfy/v2/db/test"
	"heckel.io/ntfy/v2/model"
)

// TestReplaceScheduledBySequenceID_InsertFailureRollsBack injects a failure into the
// backend INSERT used by the replacement transaction itself ("cache write failed"). The
// transaction has already deleted the old pending row; rollback must restore it. This is the
// exact failure mode the old delete-then-write flow could not survive.
func TestReplaceScheduledBySequenceID_InsertFailureRollsBack(t *testing.T) {
	stores := map[string]*Cache{}

	sqliteFile, err := NewSQLiteStore(filepath.Join(t.TempDir(), "cache.db"), "", time.Hour, 0, 0, false)
	require.NoError(t, err)
	t.Cleanup(func() { sqliteFile.Close() })
	stores["sqlite-file"] = sqliteFile

	mem, err := NewMemStore()
	require.NoError(t, err)
	t.Cleanup(func() { mem.Close() })
	stores["mem"] = mem

	if dsn := os.Getenv("NTFY_TEST_DATABASE_URL"); dsn != "" {
		testDB := dbtest.CreateTestPostgres(t)
		pg, err := NewPostgresStore(testDB, 0, 0)
		require.NoError(t, err)
		stores["postgres"] = pg
	}

	for name, c := range stores {
		t.Run(name, func(t *testing.T) {
			old := model.NewDefaultMessage("fault-topic", "old scheduled alert")
			old.ID = "faultold00001"
			old.SequenceID = "fault-seq"
			old.Time = time.Now().Add(time.Hour).Unix()
			old.Attachment = &model.Attachment{
				Name: "old.bin", Type: "application/octet-stream", Size: 42,
				Expires: time.Now().Add(2 * time.Hour).Unix(),
				URL:     "http://example/file/faultold00001.bin",
			}
			require.NoError(t, c.AddMessage(old))

			// Replace the insert step with a failing one, but keep every other statement real.
			originalInsert := c.queries.insertMessages
			c.queries.insertMessages = func(_ *sql.Tx, _ []*model.Message) error {
				return errors.New("injected INSERT failure")
			}

			next := model.NewDefaultMessage("fault-topic", "new scheduled alert")
			next.SequenceID = "fault-seq"
			next.Time = time.Now().Add(2 * time.Hour).Unix()
			_, err := c.ReplaceScheduledBySequenceID(next)
			require.Error(t, err)
			require.Contains(t, err.Error(), "injected INSERT failure")

			c.queries.insertMessages = originalInsert

			// The old plan survived the rolled-back transaction, attachment metadata included.
			got, err := c.Message(old.ID)
			require.NoError(t, err)
			require.Equal(t, old.Message, got.Message)
			require.Equal(t, old.SequenceID, got.SequenceID)
			require.Equal(t, old.Time, got.Time)
			require.NotNil(t, got.Attachment)
			require.Equal(t, old.Attachment.URL, got.Attachment.URL)

			// The failed new row is not present.
			_, err = c.Message(next.ID)
			require.ErrorIs(t, err, model.ErrMessageNotFound)

			// And the old plan is still due once its time arrives.
			require.NoError(t, c.UpdateMessageTime(old.ID, time.Now().Add(-time.Second).Unix()))
			due, err := c.MessagesDue()
			require.NoError(t, err)
			require.Len(t, due, 1)
			require.Equal(t, old.ID, due[0].ID)
		})
	}
}

// TestPostgresReplace_ConcurrentSeparateNodes leaves exactly one pending plan when two Cache
// instances backed by independent pools (simulating two ntfy nodes sharing one Postgres) replace
// the same topic + Sequence-ID concurrently. The process-local replaceMu does not span caches;
// the partial unique index is what makes the invariant hold. A loser may receive a unique
// violation and roll its transaction back; that is the intended conflict outcome, and the
// client can retry. Any other error is a failure.
func TestPostgresReplace_ConcurrentSeparateNodes(t *testing.T) {
	dsn := os.Getenv("NTFY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("NTFY_TEST_DATABASE_URL not set")
	}
	schemaDSN := dbtest.CreateTestPostgresSchema(t)

	openCache := func() *Cache {
		host, err := pg.Open(schemaDSN)
		require.NoError(t, err)
		c, err := NewPostgresStore(db.New(host, nil), 0, 0)
		require.NoError(t, err)
		t.Cleanup(func() { c.Close() })
		return c
	}
	c1 := openCache()
	c2 := openCache()

	const n = 16
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var conflictErrors, otherErrors int
	survivorIDs := make(map[string]struct{}, n)
	for i := 0; i < n; i++ {
		m := model.NewDefaultMessage("multi-node-topic", fmt.Sprintf("multi-node body %02d", i))
		m.SequenceID = "multi-node-seq"
		m.Time = time.Now().Add(time.Hour).Unix()
		c := c1
		if i%2 == 0 {
			c = c2
		}
		mu.Lock()
		survivorIDs[m.ID] = struct{}{}
		mu.Unlock()
		wg.Add(1)
		go func(c *Cache, m *model.Message) {
			defer wg.Done()
			<-start
			_, err := c.ReplaceScheduledBySequenceID(m)
			if err == nil {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if strings.Contains(err.Error(), "idx_message_topic_sequence_pending") ||
				strings.Contains(err.Error(), "duplicate key value violates unique constraint") {
				conflictErrors++
			} else {
				otherErrors++
				t.Errorf("unexpected replacement error: %v", err)
			}
		}(c, m)
	}
	close(start)
	wg.Wait()

	require.Zero(t, otherErrors)

	rows, err := c1.Messages("multi-node-topic", model.SinceAllMessages, true)
	require.NoError(t, err)
	require.Len(t, rows, 1, "concurrent replacements across nodes left multiple pending plans (conflict errors=%d)", conflictErrors)
	require.Equal(t, "multi-node-seq", rows[0].SequenceID)
	_, ok := survivorIDs[rows[0].ID]
	require.True(t, ok, "survivor %s is not a competing replacement", rows[0].ID)
}
