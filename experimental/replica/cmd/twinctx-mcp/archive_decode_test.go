//go:build sqlite_fts5

package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// SPEC:unified/context/archive
func checkUnifiedArchive(t *testing.T) {
	t.Helper()
	const metadata = `["tombstones",["old",1,"event",10.0]]
["link",["a","old","P","one",1,10.0,0,0]]
["link",["b","live","Q","two",2,10.0,1,0]]
["link",["b","live","P","two",2,10.0,1,1]]
["link",["b","live","P","two",2,10.0,1,2]]
`
	const stream = metadata + `["text",["a","redacted"]]
["text",["b","linked"]]
`
	manifest := archiveManifest{Metadata: fmt.Sprintf("%x", sha256.Sum256([]byte(metadata))), Counts: map[string]int{"link": 4, "tombstones": 1}}
	links := archiveLinks{}
	var received []string
	accept := func(hash, text string, hot, test bool) error {
		received = append(received, hash+"="+text)
		return nil
	}
	if err := readArchiveStream(strings.NewReader(stream), manifest, links, accept); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(received, []string{"a=redacted", "b=linked"}) || links["a"] == nil || !links["a"].deleted || links["b"] == nil || links["b"].deleted || !slices.Equal(links["b"].projects, []string{"Q", "P"}) {
		t.Fatal("lost tombstone or incorrect project mapping")
	}
	changed := strings.Replace(stream, `"P"`, `"R"`, 1)
	if readArchiveStream(strings.NewReader(changed), manifest, archiveLinks{}, accept) == nil {
		t.Fatal("mutated links accepted")
	}
	dir := t.TempDir()
	emit := func(archiveDocument) error { t.Fatal("unverified archive emitted"); return nil }
	records := map[string]json.RawMessage{}
	if stamp, err := archiveStamp(records); err != nil || stamp != "" {
		t.Fatal("new replica rejected")
	}
	if err := decodeArchive(dir, records, emit); err != nil {
		t.Fatal(err)
	}
	raw := json.RawMessage(`{"batch":"mirror-import-v1-01a273f7","id":"only-part","part":0,"text":"partial"}`)
	records[fmt.Sprintf("%x", sha256.Sum256(raw))] = raw
	if err := decodeArchive(dir, records, emit); err == nil {
		t.Fatal("missing manifest and encrypted blocks accepted")
	}
	if _, err := archiveStamp(records); err == nil {
		t.Fatal("invalid batch accepted by cache")
	}
}

// SPEC:unified/context/archive
func TestArchiveDecoder(t *testing.T) {
	checkUnifiedArchive(t)
	dir := os.Getenv("TWINCTX_VERIFY_ARCHIVE")
	if dir == "" {
		return
	}
	var snapshot struct{ Records map[string]json.RawMessage }
	raw, err := os.ReadFile(filepath.Join(dir, "state.json"))
	if err == nil {
		err = json.Unmarshal(raw, &snapshot)
	}
	records := snapshot.Records
	if err != nil {
		t.Fatal(err)
	}
	var hashes []string
	var hot, blank, examples, deleted, multi int
	err = decodeArchive(dir, records, func(d archiveDocument) error {
		if len(d.Projects) == 0 || !slices.IsSorted(d.Projects) || d.Hash != fmt.Sprintf("%x", sha256.Sum256([]byte(d.Text))) {
			t.Fatal("invalid archive entry")
		}
		hashes = append(hashes, d.Hash)
		if d.Blank {
			blank++
		}
		if d.Hot {
			hot++
		}
		if d.Test {
			examples++
		}
		if d.Deleted {
			deleted++
		}
		if len(d.Projects) > 1 && !d.Test {
			multi++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(hashes)
	root := fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(hashes, ""))))
	t.Logf("texts=%d hot=%d examples=%d deleted=%d blank=%d multi=%d", len(hashes), hot, examples, deleted, blank, multi)
	if len(hashes) != 9538 || hot != 1725 || examples != 13 || blank != 1 || multi != 2540 || deleted != 14 || root != "d717c23abc258f40ae43a5a35038de7b4a1569a182abf6e93585f7299da12d17" {
		t.Fatal("independent inventory mismatch")
	}
}
