package p2p

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	ds "github.com/ipfs/go-datastore"
	dsq "github.com/ipfs/go-datastore/query"
	"modernc.org/sqlite"
)

const routingSnapshotRecords = 8192
const sqliteFullCode = 13 // SQLite's primary SQLITE_FULL result code.

func isSQLiteFull(err error) bool {
	var sqliteErr *sqlite.Error
	return errors.As(err, &sqliteErr) && sqliteErr.Code()&0xff == sqliteFullCode
}

func routingDatabasePages(records int) int64 {
	return (int64(records)*2048+4095)/4096 + 512
}

// SQLite rollback journals contain each original page at most once. With
// cache spilling disabled, the only journal header occupies one sector.
func checkRoutingFile(path string, maximum int64) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > maximum {
		return errors.New("routing database file is not a regular file or exceeds its limit")
	}
	return nil
}

func routingTimestamp(value []byte) (int64, bool) {
	nsec, n := binary.Varint(value)
	var canonical [binary.MaxVarintLen64]byte
	return nsec, n > 0 && nsec > 0 && n == len(value) && binary.PutVarint(canonical[:], nsec) == n && string(canonical[:n]) == string(value)
}

// openDiskRoutingStore keeps the SQLite page cache and each query snapshot
// separately bounded. The rollback journal is kept on disk for recovery.
func openDiskRoutingStore(path string, limits routingStoreLimits) (_ *routingStore, err error) {
	s, err := newRoutingStore(limits)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	pages := routingDatabasePages(limits.MaxRecords)
	if err := checkRoutingFile(abs, pages*4096); err != nil {
		return nil, err
	}
	if err := checkRoutingFile(abs+"-journal", pages*(4096+8)+65536); err != nil {
		return nil, err
	}
	if _, err := os.Lstat(abs); errors.Is(err, os.ErrNotExist) {
		if _, journalErr := os.Lstat(abs + "-journal"); journalErr == nil {
			return nil, errors.New("routing journal exists without its database")
		} else if !errors.Is(journalErr, os.ErrNotExist) {
			return nil, journalErr
		}
		file, createErr := os.OpenFile(abs, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if createErr == nil {
			if err := file.Close(); err != nil {
				return nil, err
			}
		} else if errors.Is(createErr, os.ErrExist) {
			if err := checkRoutingFile(abs, pages*4096); err != nil {
				return nil, err
			}
		} else {
			return nil, createErr
		}
	} else if err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(abs), "/")}
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	defer func() {
		if err != nil {
			_ = db.Close()
		}
	}()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = conn.Close()
		}
	}()
	for _, statement := range []string{
		"PRAGMA page_size=4096", "PRAGMA synchronous=FULL",
		"PRAGMA temp_store=MEMORY", "PRAGMA cache_size=-2048", "PRAGMA cache_spill=OFF", "PRAGMA locking_mode=EXCLUSIVE",
	} {
		if _, err = conn.ExecContext(ctx, statement); err != nil {
			return nil, err
		}
	}
	var pageSize, synchronous, tempStore, spill int
	var journalMode, lockingMode string
	if err = conn.QueryRowContext(ctx, "PRAGMA page_size").Scan(&pageSize); err != nil {
		return nil, err
	}
	if pageSize != 4096 {
		return nil, errors.New("routing database has unexpected page size")
	}
	if err = conn.QueryRowContext(ctx, "PRAGMA journal_mode=DELETE").Scan(&journalMode); err != nil {
		return nil, err
	}
	if journalMode != "delete" {
		return nil, errors.New("routing database has unexpected journal mode")
	}
	for _, setting := range []struct {
		name string
		dst  *int
		want int
	}{
		{"synchronous", &synchronous, 2}, {"temp_store", &tempStore, 2}, {"cache_spill", &spill, 0},
	} {
		if err = conn.QueryRowContext(ctx, "PRAGMA "+setting.name).Scan(setting.dst); err != nil {
			return nil, err
		}
		if *setting.dst != setting.want {
			return nil, fmt.Errorf("unexpected routing SQLite %s setting", setting.name)
		}
	}
	if err = conn.QueryRowContext(ctx, "PRAGMA locking_mode").Scan(&lockingMode); err != nil {
		return nil, err
	}
	if lockingMode != "exclusive" {
		return nil, errors.New("routing database is not exclusively locked")
	}
	// Fixed pages cap the database. The journal's separately bounded envelope
	// follows from SQLite's one-copy-per-page rollback format.
	var actual int64
	if err = conn.QueryRowContext(ctx, fmt.Sprintf("PRAGMA max_page_count=%d", pages)).Scan(&actual); err != nil {
		return nil, err
	}
	if actual != pages {
		return nil, errors.New("routing database exceeds configured capacity")
	}
	setup, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer setup.Rollback()
	for _, statement := range []string{
		`CREATE TABLE IF NOT EXISTS records (key TEXT PRIMARY KEY, grp TEXT NOT NULL, provider TEXT NOT NULL, value BLOB NOT NULL, stamp INTEGER NOT NULL, seq INTEGER NOT NULL) WITHOUT ROWID`,
		`CREATE INDEX IF NOT EXISTS routing_group ON records(grp, seq)`,
		`CREATE INDEX IF NOT EXISTS routing_provider ON records(provider, seq)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS routing_sequence ON records(seq)`,
		`CREATE INDEX IF NOT EXISTS routing_expiry ON records(stamp)`,
		`CREATE TABLE IF NOT EXISTS counts (kind INTEGER NOT NULL, name TEXT NOT NULL, n INTEGER NOT NULL, PRIMARY KEY(kind,name)) WITHOUT ROWID`,
		`CREATE TABLE IF NOT EXISTS meta (id INTEGER PRIMARY KEY CHECK(id=1), seq INTEGER NOT NULL)`,
		`INSERT INTO meta SELECT 1,0 WHERE NOT EXISTS(SELECT 1 FROM meta) AND NOT EXISTS(SELECT 1 FROM records)`,
	} {
		if _, err = setup.ExecContext(ctx, statement); err != nil {
			return nil, err
		}
	}
	if err = setup.Commit(); err != nil {
		return nil, err
	}
	if err = conn.QueryRowContext(ctx, `SELECT count(*), coalesce(sum(length(CAST(key AS BLOB))+length(value)),0) FROM records`).Scan(&s.diskRecords, &s.bytes); err != nil {
		return nil, err
	}
	var sequence int64
	if err = conn.QueryRowContext(ctx, `SELECT seq FROM meta WHERE id=1 AND typeof(seq)='integer' AND seq>=0`).Scan(&sequence); err != nil {
		return nil, fmt.Errorf("invalid routing sequence: %w", err)
	}
	var metaRows, uniqueSequence int
	if err = conn.QueryRowContext(ctx, `SELECT count(*) FROM meta`).Scan(&metaRows); err != nil {
		return nil, err
	}
	if metaRows != 1 {
		return nil, errors.New("invalid routing metadata rows")
	}
	if err = conn.QueryRowContext(ctx, `SELECT count(*) FROM pragma_index_list('records') WHERE name='routing_sequence' AND "unique"=1 AND partial=0`).Scan(&uniqueSequence); err != nil {
		return nil, err
	}
	if uniqueSequence != 1 {
		return nil, errors.New("routing sequence index is not unique")
	}
	if err = conn.QueryRowContext(ctx, `SELECT count(*) FROM pragma_index_info('routing_sequence') WHERE seqno=0 AND name='seq'`).Scan(&uniqueSequence); err != nil {
		return nil, err
	}
	if uniqueSequence != 1 {
		return nil, errors.New("invalid routing sequence index")
	}
	var lastSequence int64
	if err = conn.QueryRowContext(ctx, `SELECT coalesce(max(seq),0) FROM records`).Scan(&lastSequence); err != nil || lastSequence > sequence {
		return nil, errors.New("routing sequence disagrees with records")
	}
	var groupTotal, providerTotal int
	if err = conn.QueryRowContext(ctx, `SELECT coalesce(sum(CASE WHEN kind=0 THEN n ELSE 0 END),0), coalesce(sum(CASE WHEN kind=1 THEN n ELSE 0 END),0) FROM counts`).Scan(&groupTotal, &providerTotal); err != nil {
		return nil, err
	}
	if groupTotal != s.diskRecords || providerTotal != s.diskRecords {
		return nil, errors.New("routing database counter mismatch")
	}
	var invalid int
	if err = conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM counts WHERE typeof(kind)<>'integer' OR kind NOT IN (0,1) OR typeof(n)<>'integer' OR n<=0 OR (kind=0 AND n>?) OR (kind=1 AND n>?) OR length(CAST(name AS BLOB))>? LIMIT 1)`, limits.MaxProvidersPerKey, limits.MaxKeysPerProvider, limits.MaxKeyBytes).Scan(&invalid); err != nil {
		return nil, err
	}
	if invalid != 0 {
		return nil, errors.New("routing database has invalid counters or exceeds a configured scope limit")
	}
	if err = conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM records WHERE typeof(key)<>'text' OR typeof(grp)<>'text' OR typeof(provider)<>'text' OR typeof(value)<>'blob' OR length(CAST(key AS BLOB))>? OR length(value)>? OR length(CAST(grp AS BLOB))>? OR length(CAST(provider AS BLOB))>? OR key<>grp||'/'||provider OR typeof(seq)<>'integer' OR seq<=0 OR typeof(stamp)<>'integer' OR stamp<=0 LIMIT 1)`, limits.MaxKeyBytes, limits.MaxValueBytes, limits.MaxKeyBytes, limits.MaxKeyBytes).Scan(&invalid); err != nil {
		return nil, err
	}
	if invalid != 0 {
		return nil, errors.New("routing database contains invalid record metadata")
	}
	if err = conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM counts c WHERE (kind=0 AND n<>(SELECT count(*) FROM records WHERE grp=c.name)) OR (kind=1 AND n<>(SELECT count(*) FROM records WHERE provider=c.name)) LIMIT 1)`).Scan(&invalid); err != nil {
		return nil, err
	}
	if invalid != 0 {
		return nil, errors.New("routing database counter mismatch")
	}
	if s.diskRecords > limits.MaxRecords || s.bytes > limits.MaxBytes {
		return nil, errRoutingLimit
	}
	s.db = db
	s.conn = conn
	return s, nil
}

func (s *routingStore) diskGetLocked(ctx context.Context, key string) ([]byte, error) {
	var value []byte
	var stamp int64
	err := s.conn.QueryRowContext(ctx, `SELECT CASE WHEN typeof(value)='blob' AND length(value)<=? THEN value END,stamp FROM records WHERE key=?`, s.limits.MaxValueBytes, key).Scan(&value, &stamp)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ds.ErrNotFound
	}
	if err == nil {
		if got, ok := routingTimestamp(value); !ok || got != stamp {
			return nil, errors.New("corrupt routing timestamp")
		}
	}
	return value, err
}

func (s *routingStore) diskApplyLocked(ctx context.Context, changes []routingChange) error {
	// A page cap can be reached before the record cap (fragmentation and long
	// keys affect B-tree density). Retry with progressively more oldest victims,
	// all inside the same transaction as the new batch. Failed attempts roll
	// back completely, including their tentative evictions.
	maxVictims := min(s.diskRecords, 2*s.limits.MaxBatchRecords)
	for victims := 0; ; {
		err := s.diskApplyAttemptLocked(ctx, changes, victims)
		if err == nil {
			return nil
		}
		if !isSQLiteFull(err) {
			return err
		}
		s.pageFullEvents++
		if s.fatal != nil || victims == maxVictims {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		victims = min(maxVictims, max(1, victims*2))
	}
}

func (s *routingStore) diskApplyAttemptLocked(ctx context.Context, changes []routingChange, extraVictims int) (resultErr error) {
	// A caller's cancellation aborts work between bounded statements, but
	// must not asynchronously discard the dedicated, configured connection.
	tx, err := s.conn.BeginTx(context.Background(), nil)
	if err != nil {
		return err
	}
	defer func() {
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			// SQLite may already have rolled back the whole transaction on
			// SQLITE_FULL. Verify the connection is back in autocommit mode
			// before allowing a retry; other rollback failures fail closed.
			if isSQLiteFull(resultErr) {
				if _, beginErr := s.conn.ExecContext(context.Background(), "BEGIN IMMEDIATE"); beginErr == nil {
					if _, endErr := s.conn.ExecContext(context.Background(), "ROLLBACK"); endErr == nil {
						return
					}
				}
			}
			s.fatal = fmt.Errorf("routing rollback failed: %w", rollbackErr)
		}
	}()
	count, size, evictions := s.diskRecords, s.bytes, s.evictions
	remove := func(key string, eviction bool) error {
		var n int
		var group, provider string
		err := tx.QueryRowContext(ctx, `SELECT length(CAST(key AS BLOB))+length(value),CASE WHEN length(CAST(grp AS BLOB))<=? THEN grp END,CASE WHEN length(CAST(provider AS BLOB))<=? THEN provider END FROM records WHERE key=?`, s.limits.MaxKeyBytes, s.limits.MaxKeyBytes, key).Scan(&n, &group, &provider)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM records WHERE key=?`, key); err != nil {
			return err
		}
		for kind, name := range []string{group, provider} {
			result, err := tx.ExecContext(ctx, `UPDATE counts SET n=n-1 WHERE kind=? AND name=? AND n>0`, kind, name)
			if err != nil {
				return err
			}
			if affected, err := result.RowsAffected(); err != nil || affected != 1 {
				return errors.New("routing database counter mismatch")
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM counts WHERE kind=? AND name=? AND n=0`, kind, name); err != nil {
				return err
			}
		}
		count--
		size -= n
		if eviction {
			evictions++
		}
		return nil
	}
	oldest := func(clause string, args ...any) error {
		var key string
		query := `SELECT CASE WHEN typeof(key)='text' AND length(CAST(key AS BLOB))<=? THEN key END FROM records ` + clause + ` LIMIT 1`
		args = append([]any{s.limits.MaxKeyBytes}, args...)
		if err := tx.QueryRowContext(ctx, query, args...).Scan(&key); err != nil {
			return err
		}
		if err := s.validate(key, nil); err != nil {
			return err
		}
		return remove(key, true)
	}
	advance := func() error {
		result, err := tx.ExecContext(ctx, `UPDATE meta SET seq=seq+1 WHERE id=1 AND typeof(seq)='integer' AND seq<9223372036854775807`)
		if err != nil {
			return err
		}
		if affected, err := result.RowsAffected(); err != nil || affected != 1 {
			return errors.New("routing sequence exhausted or corrupt")
		}
		return nil
	}
	for range extraVictims {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := oldest(`ORDER BY seq`); err != nil {
			return err
		}
	}
	for _, change := range changes {
		if err := ctx.Err(); err != nil {
			return err
		}
		if change.remove {
			if err := remove(change.key, false); err != nil {
				return err
			}
			continue
		}
		nsec, ok := routingTimestamp(change.value)
		if !ok {
			return errRoutingInvalid
		}
		// Provider timestamps in the future are bounded to avoid immortal hints.
		if nsec > time.Now().Add(time.Minute).UnixNano() {
			return errRoutingInvalid
		}
		i := strings.LastIndexByte(change.key, '/')
		group, provider := change.key[:i], change.key[i+1:]
		var oldSize int
		err := tx.QueryRowContext(ctx, `SELECT length(value) FROM records WHERE key=?`, change.key).Scan(&oldSize)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err == nil {
			if err := advance(); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE records SET value=?,stamp=?,seq=(SELECT seq FROM meta WHERE id=1) WHERE key=?`, change.value, nsec, change.key); err != nil {
				return err
			}
			size += len(change.value) - oldSize
			for size > s.limits.MaxBytes {
				if err := oldest(`ORDER BY seq`); err != nil {
					return err
				}
			}
			continue
		}
		var groupCount, providerCount int
		if err := tx.QueryRowContext(ctx, `SELECT coalesce((SELECT n FROM counts WHERE kind=0 AND name=?),0)`, group).Scan(&groupCount); err != nil {
			return err
		}
		if groupCount >= s.limits.MaxProvidersPerKey {
			if err := oldest(`WHERE grp=? ORDER BY seq`, group); err != nil {
				return err
			}
		}
		if err := tx.QueryRowContext(ctx, `SELECT coalesce((SELECT n FROM counts WHERE kind=1 AND name=?),0)`, provider).Scan(&providerCount); err != nil {
			return err
		}
		if providerCount >= s.limits.MaxKeysPerProvider {
			if err := oldest(`WHERE provider=? ORDER BY seq`, provider); err != nil {
				return err
			}
		}
		for count >= s.limits.MaxRecords || size > s.limits.MaxBytes-len(change.key)-len(change.value) {
			if err := oldest(`ORDER BY seq`); err != nil {
				return err
			}
		}
		if err := advance(); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO records VALUES(?,?,?,?,?,(SELECT seq FROM meta WHERE id=1))`, change.key, group, provider, change.value, nsec); err != nil {
			return err
		}
		for kind, name := range []string{group, provider} {
			if _, err := tx.ExecContext(ctx, `INSERT INTO counts VALUES(?,?,1) ON CONFLICT(kind,name) DO UPDATE SET n=n+1`, kind, name); err != nil {
				return err
			}
		}
		count++
		size += len(change.key) + len(change.value)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.beforeDiskCommit != nil {
		s.beforeDiskCommit()
	}
	if err := tx.Commit(); err != nil {
		s.fatal = fmt.Errorf("routing transaction outcome uncertain: %w", err)
		return err
	}
	s.diskRecords, s.bytes, s.evictions = count, size, evictions
	return nil
}

// diskQueryLocked releases s.mu before returning, like Query's in-memory path.
// It copies a consistent bounded result before releasing SQLite's read lock.
func (s *routingStore) diskQueryLocked(ctx context.Context, q dsq.Query) (dsq.Results, error) {
	prefix := ds.NewKey(q.Prefix).String()
	columns := `SELECT CASE WHEN typeof(key)='text' AND typeof(value)='blob' AND length(CAST(key AS BLOB))<=? AND length(value)<=? THEN key END, CASE WHEN typeof(key)='text' AND typeof(value)='blob' AND length(CAST(key AS BLOB))<=? AND length(value)<=? THEN value END,stamp FROM records `
	query := columns + `WHERE grp=? ORDER BY seq`
	args := []any{s.limits.MaxKeyBytes, s.limits.MaxValueBytes, s.limits.MaxKeyBytes, s.limits.MaxValueBytes, prefix}
	if prefix == "/" || prefix == "/providers" {
		query = columns + `ORDER BY seq`
		args = []any{s.limits.MaxKeyBytes, s.limits.MaxValueBytes, s.limits.MaxKeyBytes, s.limits.MaxValueBytes}
	}
	limit, offset := routingSnapshotRecords+1, 0
	pushWindow := len(q.Filters) == 0 && len(q.Orders) == 0
	if pushWindow {
		offset = q.Offset
		if q.Limit > 0 {
			limit = min(limit, q.Limit)
		}
	}
	query += ` LIMIT ? OFFSET ?`
	args = append(args, limit, offset)
	rows, err := s.conn.QueryContext(ctx, query, args...)
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	var entries []dsq.Entry
	for rows.Next() {
		var entry dsq.Entry
		var stamp int64
		if err = rows.Scan(&entry.Key, &entry.Value, &stamp); err != nil {
			break
		}
		if err = s.validate(entry.Key, entry.Value); err != nil {
			break
		}
		if got, ok := routingTimestamp(entry.Value); !ok || got != stamp {
			err = errors.New("corrupt routing timestamp")
			break
		}
		entry.Size = len(entry.Value)
		entries = append(entries, entry)
	}
	if err == nil {
		err = rows.Err()
	}
	if closeErr := rows.Close(); err == nil {
		err = closeErr
	}
	if err == nil && len(entries) > routingSnapshotRecords {
		err = errRoutingLimit
	}
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	snapshot := &routingSnapshot{store: s, ctx: ctx}
	s.snapshots[snapshot] = struct{}{}
	s.mu.Unlock()
	kept := entries[:0]
	for _, entry := range entries {
		accept := true
		for _, filter := range q.Filters {
			if !filter.Filter(entry) {
				accept = false
				break
			}
		}
		if accept {
			kept = append(kept, entry)
		}
	}
	clear(entries[len(kept):])
	entries = kept
	if len(q.Orders) != 0 {
		dsq.Sort(q.Orders, entries)
	}
	skip := 0
	if !pushWindow {
		skip = min(q.Offset, len(entries))
	}
	clear(entries[:skip])
	entries = entries[skip:]
	if q.Limit > 0 && len(entries) > q.Limit {
		clear(entries[q.Limit:])
		entries = entries[:q.Limit]
	}
	if q.KeysOnly {
		for i := range entries {
			entries[i].Value = nil
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkLocked(ctx); err != nil {
		snapshot.finishLocked()
		return nil, err
	}
	snapshot.entries = entries
	snapshot.stop = context.AfterFunc(ctx, func() { _ = snapshot.close() })
	return dsq.ResultsFromIterator(q, dsq.Iterator{Next: snapshot.next, Close: snapshot.close}), nil
}

// sweepDisk removes only records still expired when the write lock is held.
func (s *routingStore) sweepDisk(ctx context.Context, now time.Time) error {
	cutoff := now.Add(-providerLifetime).UnixNano()
	for {
		s.mu.Lock()
		if err := s.checkLocked(ctx); err != nil {
			s.mu.Unlock()
			return err
		}
		rows, err := s.conn.QueryContext(ctx, `SELECT CASE WHEN typeof(key)='text' AND length(CAST(key AS BLOB))<=? THEN key END,CASE WHEN typeof(value)='blob' AND length(value)<=? THEN value END,stamp FROM records WHERE stamp<? ORDER BY stamp LIMIT ?`, s.limits.MaxKeyBytes, s.limits.MaxValueBytes, cutoff, s.limits.MaxBatchRecords)
		if err != nil {
			s.mu.Unlock()
			return err
		}
		var changes []routingChange
		for rows.Next() {
			var key string
			var value []byte
			var stamp int64
			if err = rows.Scan(&key, &value, &stamp); err != nil {
				break
			}
			if err = s.validate(key, value); err != nil {
				break
			}
			if got, ok := routingTimestamp(value); !ok || got != stamp {
				err = errors.New("corrupt routing timestamp")
				break
			}
			changes = append(changes, routingChange{key: key, remove: true})
		}
		if err == nil {
			err = rows.Err()
		}
		if closeErr := rows.Close(); err == nil {
			err = closeErr
		}
		if err == nil && len(changes) != 0 {
			err = s.diskApplyLocked(ctx, changes)
		}
		s.mu.Unlock()
		if err != nil {
			return err
		}
		if len(changes) < s.limits.MaxBatchRecords {
			return nil
		}
	}
}
