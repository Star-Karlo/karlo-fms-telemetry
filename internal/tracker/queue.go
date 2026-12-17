package tracker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	housekeepEvery = 30 * time.Second
	// The GPS server gives a tracker 30 s to answer and then reports. Silence
	// for longer than this means it restarted with the command in hand.
	sendingStale = "3 minutes"
	maxWaiting   = 5000
)

// Queue holds setting requests until the GPS server collects them.
type Queue struct{ pool *pgxpool.Pool }

// NewQueue returns the queue on pool. The tables come from migration 0029
// (`telmigrate trackersettings` on RDS).
func NewQueue(pool *pgxpool.Pool) *Queue { return &Queue{pool: pool} }

// Run tidies the queue until ctx ends.
func (q *Queue) Run(ctx context.Context) {
	t := time.NewTicker(housekeepEvery)
	defer t.Stop()
	for {
		if err := q.housekeep(ctx); err != nil && !missingTable(err) && ctx.Err() == nil {
			log.Printf("tracker settings: housekeeping: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// housekeep puts back commands the GPS server never reported on, and gives up
// on trackers whose job ran out.
func (q *Queue) housekeep(ctx context.Context) error {
	// A write that may have reached the tracker is read back, not sent again.
	if _, err := q.pool.Exec(ctx, `
UPDATE tracker_setting_targets
SET status = 'pending', step = CASE step WHEN 'write' THEN 'verify' ELSE step END, claim = NULL,
    last_error = 'the GPS server did not report back', updated_at = now()
WHERE status = 'sending' AND updated_at < now() - interval '`+sendingStale+`'`); err != nil {
		return err
	}
	_, err := q.pool.Exec(ctx, `
UPDATE tracker_setting_targets t
SET status = 'expired', updated_at = now(),
    last_error = CASE t.step WHEN 'verify' THEN 'the change was sent, but the tracker did not come back to confirm it'
                 ELSE COALESCE(t.last_error, 'the tracker did not connect in time') END
FROM tracker_setting_jobs j
WHERE j.id = t.job_id AND t.status = 'pending' AND j.expires_at <= now()`)
	return err
}

// newTarget is one tracker of a job being created.
type newTarget struct {
	imei, model string
	want        map[int]int // nil for a read
	params      []int
}

func (q *Queue) createJob(ctx context.Context, kind string, values map[string]any, actor string, targets []newTarget, ttl time.Duration) (string, error) {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	id := "ts_" + hex.EncodeToString(b)
	return id, pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
INSERT INTO tracker_setting_jobs (id, kind, settings, actor, expires_at) VALUES ($1, $2, $3, $4, $5)`,
			id, kind, jsonOrNil(values), actor, time.Now().Add(ttl)); err != nil {
			return err
		}
		batch := &pgx.Batch{}
		for _, t := range targets {
			batch.Queue(`
INSERT INTO tracker_setting_targets (job_id, imei, model, params, want) VALUES ($1, $2, $3, $4, $5)`,
				id, t.imei, t.model, t.params, jsonOrNil(t.want))
		}
		return tx.SendBatch(ctx, batch).Close()
	})
}

// waiting lists the trackers that have a command waiting.
func (q *Queue) waiting(ctx context.Context) ([]string, error) {
	rows, err := q.pool.Query(ctx, `
SELECT t.imei
FROM tracker_setting_targets t JOIN tracker_setting_jobs j ON j.id = t.job_id
WHERE t.status = 'pending' AND j.expires_at > now()
GROUP BY t.imei ORDER BY min(t.id) LIMIT $1`, maxWaiting)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// Command is one command for the GPS server to send.
type Command struct {
	// ID goes back with the result. It changes with every command.
	ID      string `json:"id"`
	IMEI    string `json:"imei" example:"350000000000001"`
	Command string `json:"command" example:"getparam 10050;10150;10250"`
}

// targetColumns and scanTarget go together.
const targetColumns = `t.id, t.imei, t.status, t.step, j.kind, t.want, t.params, t.before, t.after, t.attempts, COALESCE(t.last_error, '')`

func scanTarget(row pgx.CollectableRow) (*target, error) {
	var t target
	err := row.Scan(&t.id, &t.imei, &t.status, &t.step, &t.kind, &t.want, &t.params, &t.before, &t.after, &t.attempts, &t.lastErr)
	return &t, err
}

// claim hands out the next command for each given tracker. A tracker's requests
// run one at a time, oldest first, so the newest request has the last word.
// SKIP LOCKED keeps two callers from getting the same command.
func (q *Queue) claim(ctx context.Context, imeis []string) ([]Command, error) {
	rows, err := q.pool.Query(ctx, `
WITH c AS (
  SELECT t.id, gen_random_uuid()::text AS claim
  FROM tracker_setting_targets t JOIN tracker_setting_jobs j ON j.id = t.job_id
  WHERE t.status = 'pending' AND j.expires_at > now() AND t.imei = ANY($1)
    AND NOT EXISTS (SELECT 1 FROM tracker_setting_targets o
                    WHERE o.imei = t.imei AND o.id < t.id AND o.status IN ('pending', 'sending'))
  FOR UPDATE OF t SKIP LOCKED
), u AS (
  UPDATE tracker_setting_targets t SET status = 'sending', claim = c.claim, updated_at = now()
  FROM c WHERE t.id = c.id
  RETURNING t.*
)
SELECT t.claim, `+targetColumns+` FROM u t JOIN tracker_setting_jobs j ON j.id = t.job_id ORDER BY t.id`, imeis)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Command, error) {
		var t target
		var id string
		err := row.Scan(&id, &t.id, &t.imei, &t.status, &t.step, &t.kind, &t.want, &t.params, &t.before, &t.after, &t.attempts, &t.lastErr)
		if err != nil {
			return Command{}, err
		}
		return Command{ID: id, IMEI: t.imei, Command: t.command()}, nil
	})
}

// errStale: no command with this ID is open. It was reported before, or took so
// long that it was put back in the queue.
var errStale = errors.New("no open command with this id")

// settle records what one command did. It returns the next command when the same
// tracker can take it right away.
func (q *Queue) settle(ctx context.Context, id, result, reply string) (next *Command, err error) {
	err = pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
SELECT `+targetColumns+`
FROM tracker_setting_targets t JOIN tracker_setting_jobs j ON j.id = t.job_id
WHERE t.claim = $1 AND t.status = 'sending' FOR UPDATE OF t`, id)
		if err != nil {
			return err
		}
		t, err := pgx.CollectExactlyOneRow(rows, scanTarget)
		if errors.Is(err, pgx.ErrNoRows) {
			return errStale
		}
		if err != nil {
			return err
		}
		var claim *string
		if t.advance(result, reply) {
			b := make([]byte, 16)
			_, _ = rand.Read(b)
			c := hex.EncodeToString(b)
			claim, t.status = &c, statusSending
			next = &Command{ID: c, IMEI: t.imei, Command: t.command()}
		}
		_, err = tx.Exec(ctx, `
UPDATE tracker_setting_targets
SET status = $2, step = $3, before = $4, after = $5, attempts = $6, last_error = NULLIF($7, ''), claim = $8, updated_at = now()
WHERE id = $1`, t.id, t.status, t.step, jsonOrNil(t.before), jsonOrNil(t.after), t.attempts, t.lastErr, claim)
		return err
	})
	if err != nil {
		return nil, err
	}
	return next, nil
}

// lastRead is a parameter's value the last time the tracker reported it.
type lastRead struct {
	value string
	at    time.Time
}

// known returns the tracker's model as last asked for ("" if never) and every
// parameter it has reported.
func (q *Queue) known(ctx context.Context, imei string) (string, map[string]lastRead, error) {
	var model string
	err := q.pool.QueryRow(ctx, `
SELECT model FROM tracker_setting_targets WHERE imei = $1 ORDER BY id DESC LIMIT 1`, imei).Scan(&model)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil, nil
	}
	if err != nil {
		return "", nil, err
	}
	rows, err := q.pool.Query(ctx, `
SELECT DISTINCT ON (kv.key) kv.key, kv.value, t.updated_at
FROM tracker_setting_targets t, jsonb_each_text(t.after) kv
WHERE t.imei = $1 AND t.after IS NOT NULL
ORDER BY kv.key, t.updated_at DESC`, imei)
	if err != nil {
		return "", nil, err
	}
	out := map[string]lastRead{}
	var id string
	var r lastRead
	_, err = pgx.ForEachRow(rows, []any{&id, &r.value, &r.at}, func() error {
		out[id] = r
		return nil
	})
	return model, out, err
}

// jsonOrNil marshals v for a jsonb column; a nil map stays NULL.
func jsonOrNil[K comparable, V any](m map[K]V) []byte {
	if m == nil {
		return nil
	}
	b, _ := json.Marshal(m)
	return b
}

func missingTable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "42P01"
}
