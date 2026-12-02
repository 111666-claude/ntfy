package message

import (
	"database/sql"

	"heckel.io/ntfy/v2/db/schema"
)

// Initial PostgreSQL schema
const (
	postgresCreateTablesQuery = `
		CREATE TABLE IF NOT EXISTS message (
			id BIGSERIAL PRIMARY KEY,
			mid TEXT NOT NULL,
			sequence_id TEXT NOT NULL,
			time BIGINT NOT NULL,
			event TEXT NOT NULL,
			expires BIGINT NOT NULL,
			topic TEXT NOT NULL,
			message TEXT NOT NULL,
			title TEXT NOT NULL,
			priority INT NOT NULL,
			tags TEXT NOT NULL,
			click TEXT NOT NULL,
			icon TEXT NOT NULL,
			actions TEXT NOT NULL,
			attachment_name TEXT NOT NULL,
			attachment_type TEXT NOT NULL,
			attachment_size BIGINT NOT NULL,
			attachment_expires BIGINT NOT NULL,
			attachment_url TEXT NOT NULL,
			attachment_deleted BOOLEAN NOT NULL DEFAULT FALSE,
			sender TEXT NOT NULL,
			user_id TEXT NOT NULL,
			content_type TEXT NOT NULL,
			encoding TEXT NOT NULL,
			published BOOLEAN NOT NULL DEFAULT FALSE,
			claimed_at BIGINT NOT NULL DEFAULT 0
		);
		CREATE INDEX IF NOT EXISTS idx_message_mid ON message (mid);
		CREATE INDEX IF NOT EXISTS idx_message_sequence_id ON message (sequence_id);
		-- At most one pending (unpublished) plan per topic + Sequence-ID (see
		-- Cache.ReplaceScheduledBySequenceID): the atomic delete+insert replacement plus this
		-- partial unique index make concurrent replacements across nodes leave exactly one plan.
		-- Empty sequence IDs (direct cache writes; the HTTP layer always assigns one) and published
		-- rows (immediate updates and message_delete/clear events) are excluded, so repeated
		-- immediate messages with the same Sequence-ID keep their history.
		CREATE UNIQUE INDEX IF NOT EXISTS idx_message_topic_sequence_pending ON message (topic, sequence_id) WHERE published = FALSE AND sequence_id <> '';
		CREATE INDEX IF NOT EXISTS idx_message_topic_published_time ON message (topic, published, time, id);
		CREATE INDEX IF NOT EXISTS idx_message_topic_published_id ON message (topic, published, id);
		CREATE INDEX IF NOT EXISTS idx_message_published_expires ON message (published, expires);
		CREATE INDEX IF NOT EXISTS idx_message_attachment_expires ON message (attachment_expires) WHERE attachment_deleted = FALSE;
		CREATE INDEX IF NOT EXISTS idx_message_sender_attachment_expires ON message (sender, attachment_expires) WHERE user_id = '';
		CREATE INDEX IF NOT EXISTS idx_message_user_id_attachment_expires ON message (user_id, attachment_expires);
		CREATE TABLE IF NOT EXISTS message_stats (
			key TEXT PRIMARY KEY,
			value BIGINT
		);
		INSERT INTO message_stats (key, value) VALUES ('messages', 0);
	`
)

// PostgreSQL schema migrations
const (
	// 14 -> 15
	postgresMigrate14To15CreateIndexQuery = `
		CREATE INDEX IF NOT EXISTS idx_message_attachment_expires ON message (attachment_expires) WHERE attachment_deleted = FALSE;
	`

	// 15 -> 16
	postgresMigrate15To16AddClaimedAtQuery = `
		ALTER TABLE message ADD COLUMN IF NOT EXISTS claimed_at BIGINT NOT NULL DEFAULT 0;
	`

	// 16 -> 17: serves the rows after a since=<id> marker; ntfy.sh got it by hand on 2026-10-16, which IF NOT EXISTS keeps
	postgresMigrate16To17CreateIndexQuery = `
		CREATE INDEX IF NOT EXISTS idx_message_topic_published_id ON message (topic, published, id);
	`

	// 17 -> 18: one pending scheduled plan per topic + sequence ID (see ReplaceScheduledBySequenceID).
	// Collapse duplicate unpublished rows left by the old non-atomic delete-then-insert flow
	// (keeping the newest row per key) before creating the partial unique index. Orphaned attachment
	// files of the removed rows are reclaimed by the attachment sync loop.
	postgresMigrate17To18DedupePendingQuery = `
		DELETE FROM message
		WHERE published = FALSE AND sequence_id <> ''
		  AND id NOT IN (
			SELECT MAX(id) FROM message WHERE published = FALSE AND sequence_id <> '' GROUP BY topic, sequence_id
		  );
	`
	postgresMigrate17To18CreateUniquePendingIndexQuery = `
		CREATE UNIQUE INDEX IF NOT EXISTS idx_message_topic_sequence_pending ON message (topic, sequence_id) WHERE published = FALSE AND sequence_id <> '';
	`
)

var (
	postgresCreateTables = schema.AsMigrateFunc(postgresCreateTablesQuery)

	// postgresMigrations maps a schema version to the migration upgrading it to the next
	// version. Always append migrations at the end, never insert in the middle.
	postgresMigrations = schema.Migrations{
		{From: 14, To: 15}: schema.Query(postgresMigrate14To15CreateIndexQuery),
		{From: 15, To: 16}: schema.Query(postgresMigrate15To16AddClaimedAtQuery),
		{From: 16, To: 17}: schema.Query(postgresMigrate16To17CreateIndexQuery),
		{From: 17, To: 18}: schema.Func(func(tx *sql.Tx) error {
			if _, err := tx.Exec(postgresMigrate17To18DedupePendingQuery); err != nil {
				return err
			}
			_, err := tx.Exec(postgresMigrate17To18CreateUniquePendingIndexQuery)
			return err
		}),
	}
)
