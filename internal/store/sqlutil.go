package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/jmoiron/sqlx"
)

func toUnixMs(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func nowMs() int64 { return time.Now().UnixMilli() }

func tsOrNow(t time.Time) int64 {
	if t.IsZero() {
		return time.Now().UnixMilli()
	}
	return t.UnixMilli()
}

func defaultLimit(n, def int) int {
	if n <= 0 {
		return def
	}
	return n
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func optFilter(cond bool, clause string) string {
	if cond {
		return clause
	}
	return ""
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func withTx(ctx context.Context, db *sqlx.DB, fn func(tx *sqlx.Tx) error) error {
	tx, err := db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) exec(ctx context.Context, query string, args ...any) error {
	_, err := s.writeDB.ExecContext(ctx, query, args...)
	return err
}

func execInsertID(ctx context.Context, e sqlx.ExecerContext, query string, args ...any) (int64, error) {
	res, err := e.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

func execRowsAffected(ctx context.Context, e sqlx.ExecerContext, query string, args ...any) (int64, error) {
	res, err := e.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}

func execAffected(ctx context.Context, e sqlx.ExecerContext, query string, args ...any) (bool, error) {
	n, err := execRowsAffected(ctx, e, query, args...)
	return n > 0, err
}

func queryScalar[T any](ctx context.Context, q sqlx.QueryerContext, query string, args ...any) (T, error) {
	var v T
	return v, sqlx.GetContext(ctx, q, &v, query, args...)
}

func queryScalarOrZero[T any](ctx context.Context, q sqlx.QueryerContext, query string, args ...any) (T, error) {
	v, err := queryScalar[T](ctx, q, query, args...)
	if errors.Is(err, sql.ErrNoRows) {
		return v, nil
	}
	return v, err
}

func queryNullableTime(ctx context.Context, q sqlx.QueryerContext, query string, args ...any) (time.Time, bool, error) {
	ms, err := queryScalar[sql.NullInt64](ctx, q, query, args...)
	if err != nil || !ms.Valid || ms.Int64 <= 0 {
		return time.Time{}, false, err
	}
	return time.UnixMilli(ms.Int64), true, nil
}

func queryCol[T any](ctx context.Context, db *sqlx.DB, query string, args ...any) ([]T, error) {
	var out []T
	return out, db.SelectContext(ctx, &out, query, args...)
}

func queryMap[K comparable, V any](ctx context.Context, q sqlx.QueryerContext, query string, args ...any) (map[K]V, error) {
	out := make(map[K]V)
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var k K
		var v V
		if err := rows.Scan(&k, &v); err != nil {
			return out, err
		}
		out[k] = v
	}
	return out, rows.Err()
}

// --- Reflection-cached struct scanner (unix-ms time.Time, JSON slices, nullable strings) ---

var (
	timeType      = reflect.TypeFor[time.Time]()
	bytesType     = reflect.TypeFor[[]byte]()
	fieldMapCache sync.Map // reflect.Type -> map[string][]int
)

type scanFunc func(any) error

func (f scanFunc) Scan(src any) error { return f(src) }

func structFields(t reflect.Type) map[string][]int {
	if m, ok := fieldMapCache.Load(t); ok {
		return m.(map[string][]int)
	}
	m := make(map[string][]int)
	var walk func(reflect.Type, []int)
	walk = func(rt reflect.Type, prefix []int) {
		for i := range rt.NumField() {
			f := rt.Field(i)
			if !f.IsExported() {
				continue
			}
			idx := append(append([]int(nil), prefix...), i)
			if f.Type.Kind() == reflect.Struct && f.Type != timeType {
				walk(f.Type, idx)
				continue
			}
			name := f.Tag.Get("db")
			if name == "" {
				name, _, _ = strings.Cut(f.Tag.Get("json"), ",")
			}
			if name != "" && name != "-" {
				if _, ok := m[name]; !ok {
					m[name] = idx
				}
			}
		}
	}
	walk(t, nil)
	fieldMapCache.Store(t, m)
	return m
}

func bindDest(fv reflect.Value) any {
	switch {
	case fv.Type() == timeType:
		dst := fv.Addr().Interface().(*time.Time)
		return scanFunc(func(src any) error {
			if v, ok := src.(int64); ok && v > 0 {
				*dst = time.UnixMilli(v)
			}
			return nil
		})
	case fv.Kind() == reflect.String:
		return scanFunc(func(src any) error {
			if s, ok := src.(string); ok {
				fv.SetString(s)
			} else if b, ok := src.([]byte); ok {
				fv.SetString(string(b))
			}
			return nil
		})
	case fv.Kind() == reflect.Slice && fv.Type() != bytesType:
		ptr := fv.Addr().Interface()
		return scanFunc(func(src any) error {
			if s, ok := src.(string); ok && s != "" {
				_ = json.Unmarshal([]byte(s), ptr)
			} else if b, ok := src.([]byte); ok && len(b) > 0 {
				_ = json.Unmarshal(b, ptr)
			}
			return nil
		})
	default:
		return fv.Addr().Interface()
	}
}

func streamRows[T any](ctx context.Context, q sqlx.QueryerContext, fn func(T) bool, query string, args ...any) (int, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return 0, err
	}
	t := reflect.TypeFor[T]()
	fmap := structFields(t)
	var v, zero T
	rv := reflect.ValueOf(&v).Elem()
	dests := make([]any, len(cols))
	for i, c := range cols {
		idx, ok := fmap[c]
		if !ok {
			return 0, fmt.Errorf("store: unmapped column %q for %s", c, t)
		}
		dests[i] = bindDest(rv.FieldByIndex(idx))
	}
	n := 0
	for rows.Next() {
		v = zero
		if err := rows.Scan(dests...); err != nil {
			return n, err
		}
		n++
		if !fn(v) {
			break
		}
	}
	return n, rows.Err()
}

func selectAll[T any](ctx context.Context, q sqlx.QueryerContext, query string, args ...any) ([]T, error) {
	var out []T
	_, err := streamRows(ctx, q, func(v T) bool { out = append(out, v); return true }, query, args...)
	return out, err
}

func selectOne[T any](ctx context.Context, q sqlx.QueryerContext, query string, args ...any) (T, error) {
	var out T
	n, err := streamRows(ctx, q, func(v T) bool { out = v; return false }, query, args...)
	if err == nil && n == 0 {
		return out, sql.ErrNoRows
	}
	return out, err
}

func selectOnePtr[T any](ctx context.Context, q sqlx.QueryerContext, query string, args ...any) (*T, error) {
	v, err := selectOne[T](ctx, q, query, args...)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

func selectIn[T any](ctx context.Context, q sqlx.QueryerContext, query string, args ...any) ([]T, error) {
	expanded, flatArgs, err := sqlx.In(query, args...)
	if err != nil {
		return nil, err
	}
	return selectAll[T](ctx, q, expanded, flatArgs...)
}
