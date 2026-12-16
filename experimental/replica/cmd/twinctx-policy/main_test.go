package main

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

// SPEC:policy/memory/compatibility
func TestMetadataProtocol(t *testing.T) {
	const records = `{"records":[
 {"id":"one","hash":"1","project_id":"P","valid_from":"2026-01-01"},
 {"id":"two","hash":"2","project_id":"P","valid_from":"2026-02-01T01:00:00+03:00","supersedes":"one"},
 {"id":"two","hash":"2","project_id":"P","valid_from":"2026-02-01T01:00:00+03:00","supersedes":"one"}
 ],"as_of":`
	for _, tc := range []struct {
		input, status string
		want          []string
	}{
		{records + `"2025-12-31"}`, "not_found", []string{}},
		{records + `"2026-01-01"}`, "verified", []string{"one"}},
		{records + `"2026-01-31T23:00:00Z"}`, "verified", []string{"two"}},
		{records + `"2026-02-01T02:00:00+03:00"}`, "verified", []string{"two"}},
		{`{"records":[{"id":"a","hash":"one"},{"id":"a","hash":"two"},{"id":"safe","hash":"other"}],"as_of":"2026-02-01"}`, "ambiguous", []string{"safe"}},
		{`{"records":[{"id":"a","hash":"one"},{"id":"a","hash":"two"},{"id":"bad","hash":"other","valid_to":"2026-99-99"}],"as_of":"2026-02-01"}`, "degraded", []string{}},
	} {
		var out bytes.Buffer
		var got response
		if !evaluate(strings.NewReader(tc.input), &out) || json.Unmarshal(out.Bytes(), &got) != nil || got.Status != tc.status || got.Active == nil || !slices.Equal(got.Active, tc.want) {
			t.Errorf("got %s for %s; want %s %v", out.String(), tc.input, tc.status, tc.want)
		}
	}
}

func TestRejectBadBatches(t *testing.T) {
	for _, input := range []string{
		`{"records":[],"as_of":"2026-99-99"}`,
		`{"records":[],"as_of":"2026-01-01"} {}`,
		`{"records":[{"id":"a","hash":"one","text":"unwanted"}],"as_of":"2026-01-01"}`,
		`{"records":[{"id":"a","hash":"one"},{"id":"b","hash":"one"}],"as_of":"2026-01-01"}`,
	} {
		var out bytes.Buffer
		if evaluate(strings.NewReader(input), &out) || out.Len() != 0 {
			t.Errorf("batch should fail without output: %s", input)
		}
	}
}
