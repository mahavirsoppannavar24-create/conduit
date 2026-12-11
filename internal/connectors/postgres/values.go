package postgres

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/conduitsync/conduit/internal/mapping"
)

// kind is the native representation chosen for a PostgreSQL type.
//
//	kindBool         bool
//	kindNumber       json.Number (integers, numeric, float); NaN and the
//	                 infinities stay strings because JSON cannot carry them
//	kindTimestampTZ  RFC 3339 string in UTC with the source's precision
//	kindTimestamp    ISO 8601 local date-time without offset (no zone is
//	                 known, so claiming UTC would be wrong)
//	kindBytea        standard base64
//	kindJSON         decoded JSON value (json, jsonb)
//	kindText         the type's text output (text, varchar, date, uuid,
//	                 enums, arrays, intervals, ...)
type kind uint8

const (
	kindText kind = iota
	kindBool
	kindNumber
	kindTimestampTZ
	kindTimestamp
	kindBytea
	kindJSON
)

func (k kind) String() string {
	return [...]string{"text", "bool", "number", "timestamptz", "timestamp", "bytea", "json"}[k]
}

func builtinKind(oid uint32) (kind, bool) {
	switch oid {
	case pgtype.BoolOID:
		return kindBool, true
	case pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID, pgtype.OIDOID,
		pgtype.Float4OID, pgtype.Float8OID, pgtype.NumericOID:
		return kindNumber, true
	case pgtype.TimestamptzOID:
		return kindTimestampTZ, true
	case pgtype.TimestampOID:
		return kindTimestamp, true
	case pgtype.ByteaOID:
		return kindBytea, true
	case pgtype.JSONOID, pgtype.JSONBOID:
		return kindJSON, true
	}
	return kindText, false
}

// typeCache maps type OIDs to kinds, following domains to their base type.
// Built-in OIDs never touch the database.
type typeCache struct {
	pool *pgxpool.Pool
	mu   sync.Mutex
	m    map[uint32]kind
}

func newTypeCache(pool *pgxpool.Pool) *typeCache {
	return &typeCache{pool: pool, m: map[uint32]kind{}}
}

func (tc *typeCache) kindOf(ctx context.Context, oid uint32) (kind, error) {
	if k, ok := builtinKind(oid); ok {
		return k, nil
	}
	tc.mu.Lock()
	k, ok := tc.m[oid]
	tc.mu.Unlock()
	if ok {
		return k, nil
	}
	cur := oid
	for depth := 0; ; depth++ {
		if bk, ok := builtinKind(cur); ok {
			k = bk
			break
		}
		if depth > 16 || tc.pool == nil {
			k = kindText
			break
		}
		var typtype string
		var base uint32
		err := tc.pool.QueryRow(ctx, `SELECT typtype::text, typbasetype FROM pg_catalog.pg_type WHERE oid = $1`, cur).Scan(&typtype, &base)
		if err != nil {
			return kindText, fmt.Errorf("resolve type %d: %w", oid, err)
		}
		if typtype != "d" {
			k = kindText
			break
		}
		cur = base
	}
	tc.mu.Lock()
	tc.m[oid] = k
	tc.mu.Unlock()
	return k, nil
}

var tzLayouts = []string{
	"2006-01-02 15:04:05.999999999-07",
	"2006-01-02 15:04:05.999999999-07:00",
	"2006-01-02 15:04:05.999999999-07:00:00",
}

// decodeText converts PostgreSQL text output (with the session parameters
// in sessionParams) to the native representation of k. Values that have no
// faithful native form (infinite timestamps, BC dates, NaN) are kept as their
// text so that nothing is lost or invented.
func decodeText(k kind, s string) (any, error) {
	switch k {
	case kindBool:
		switch s {
		case "t", "true":
			return true, nil
		case "f", "false":
			return false, nil
		}
		return nil, fmt.Errorf("invalid boolean %q", s)
	case kindNumber:
		switch s {
		case "NaN", "Infinity", "-Infinity":
			return s, nil
		}
		if !json.Valid([]byte(s)) {
			return nil, fmt.Errorf("invalid number %q", s)
		}
		return json.Number(s), nil
	case kindTimestampTZ:
		for _, l := range tzLayouts {
			if t, err := time.Parse(l, s); err == nil {
				return t.UTC().Format(time.RFC3339Nano), nil
			}
		}
		return s, nil
	case kindTimestamp:
		if t, err := time.Parse("2006-01-02 15:04:05.999999999", s); err == nil {
			return t.Format("2006-01-02T15:04:05.999999999"), nil
		}
		return s, nil
	case kindBytea:
		if !strings.HasPrefix(s, `\x`) {
			return nil, fmt.Errorf("bytea value is not in hex format")
		}
		b, err := hex.DecodeString(s[2:])
		if err != nil {
			return nil, fmt.Errorf("bytea value: %w", err)
		}
		return base64.StdEncoding.EncodeToString(b), nil
	case kindJSON:
		return mapping.DecodeNative([]byte(s))
	default:
		return s, nil
	}
}

// encodeParam converts a native value to the text bound for a column of kind
// k (nil for SQL NULL). It is the inverse of decodeText for every value
// decodeText produces.
func encodeParam(k kind, v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	switch k {
	case kindJSON:
		b, err := mapping.CanonicalJSON(v)
		if err != nil {
			return nil, err
		}
		return string(b), nil
	case kindBytea:
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("bytea values are base64 strings, got %T", v)
		}
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			if b, err = base64.RawStdEncoding.DecodeString(s); err != nil {
				return nil, fmt.Errorf("bytea value is not base64: %w", err)
			}
		}
		return `\x` + hex.EncodeToString(b), nil
	}
	switch x := v.(type) {
	case string:
		return x, nil
	case json.Number:
		return x.String(), nil
	case bool:
		return strconv.FormatBool(x), nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, fmt.Errorf("non-finite number")
		}
		return strconv.FormatFloat(x, 'g', -1, 64), nil
	case int:
		return strconv.Itoa(x), nil
	case int64:
		return strconv.FormatInt(x, 10), nil
	case int32:
		return strconv.FormatInt(int64(x), 10), nil
	}
	return nil, fmt.Errorf("a %T value cannot be written to a %s column", v, k)
}
