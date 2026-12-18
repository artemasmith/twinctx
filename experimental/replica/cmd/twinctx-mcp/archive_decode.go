//go:build sqlite_fts5

package main

import (
	"bufio"
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/ulikunitz/xz"
)

// The independent receipt covers all 5509 records, including the separate
// examples attachment. Only this immutable import is eligible for decoding.
const archiveBatch = "mirror-import-v1-01a273f7"
const archiveReceipt = "244c3121a40f39cea32de7085f202819a297f28822bffc07e18e07c22091becd"

var errArchive = errors.New("incomplete or invalid import archive")

type archiveDocument struct {
	Hash, Text                string
	Projects                  []string
	Blank, Deleted, Test, Hot bool
}

func archiveDigest(b []byte) string { return fmt.Sprintf("%x", sha256.Sum256(b)) }
func archiveRoot[T any](m map[string]T) string {
	return archiveDigest([]byte(strings.Join(slices.Sorted(maps.Keys(m)), "")))
}

// loadRecords verifies record keys against the raw bytes. Recheck archive
// members here as the stamp also controls reuse of the derived index.
func archiveMembers(records map[string]json.RawMessage) (map[string]json.RawMessage, error) {
	members := make(map[string]json.RawMessage)
	for h, b := range records {
		if !bytes.Contains(b, []byte(archiveBatch)) {
			continue
		}
		var meta struct{ ID, Batch string }
		if json.Unmarshal(b, &meta) != nil {
			return nil, errArchive
		}
		if meta.Batch == archiveBatch || strings.HasPrefix(meta.ID, archiveBatch+"-") {
			if archiveDigest(b) != h {
				return nil, errArchive
			}
			members[h] = b
		}
	}
	if len(members) != 0 && archiveRoot(members) != archiveReceipt {
		return nil, errArchive
	}
	return members, nil
}

func archiveStamp(records map[string]json.RawMessage) (string, error) {
	m, err := archiveMembers(records)
	if err != nil || len(m) == 0 {
		return "", err
	}
	return archiveReceipt, nil
}

type archiveManifest struct {
	IDs, Payload, Metadata, Root string
	Counts                       map[string]int
	Texts                        int
}

type archiveLink struct {
	projects []string
	deleted  bool
}

type archiveLinks map[string]*archiveLink

func (links archiveLinks) add(h, project string, deleted bool) {
	l := links[h]
	if l == nil {
		l = &archiveLink{}
		links[h] = l
	}
	l.deleted = l.deleted || deleted
	if !slices.Contains(l.projects, project) {
		l.projects = append(l.projects, project)
	}
}

// emit must target a transaction. Commit only when the entire stream,
// including the trailing checksum and the example set, has been verified.
func decodeArchive(dir string, records map[string]json.RawMessage, emit func(archiveDocument) error) error {
	members, err := archiveMembers(records)
	if err != nil || len(members) == 0 {
		return err
	}
	key, err := os.ReadFile(filepath.Join(dir, "key"))
	if err != nil || len(key) != 32 {
		return errArchive
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("TwinCtx personal import archive " + archiveBatch))
	block, err := aes.NewCipher(mac.Sum(nil))
	if err != nil {
		return errArchive
	}
	auth, err := cipher.NewGCM(block)
	if err != nil {
		return errArchive
	}
	var receipt archiveManifest
	var examples []byte
	ids := map[string]bool{}
	files := map[string]map[int]string{}
	blocks := map[int][]byte{}
	config := xz.ReaderConfig{DictCap: 32 << 20}
	for _, raw := range members {
		var r struct {
			ID, Text, SHA256 string
			Data             []byte
			Block            *int
			Part             int
			Manifest         *archiveManifest
		}
		if json.Unmarshal(raw, &r) != nil || ids[r.ID] {
			return errArchive
		}
		if r.ID != archiveBatch+"-examples" {
			ids[r.ID] = true
		}
		switch {
		case r.Manifest != nil:
			receipt = *r.Manifest
		case r.Data != nil:
			n := auth.NonceSize()
			if len(r.Data) < n {
				return errArchive
			}
			body := r.Data[n:]
			plain, err := auth.Open(body[:0], r.Data[:n], body, []byte(r.ID))
			if err != nil {
				return errArchive
			}
			if r.Block != nil {
				blocks[*r.Block] = plain
				continue
			}
			z, err := config.NewReader(bytes.NewReader(plain))
			if err != nil {
				return errArchive
			}
			examples, err = io.ReadAll(io.LimitReader(z, 1<<20))
			if err != nil || archiveDigest(examples) != r.SHA256 {
				return errArchive
			}
		default:
			if files[r.SHA256] == nil {
				files[r.SHA256] = map[int]string{}
			}
			files[r.SHA256][r.Part] = r.Text
		}
	}
	if archiveRoot(ids) != receipt.IDs {
		return errArchive
	}
	payload := sha256.New()
	var streams []io.Reader
	for i := 0; i < len(blocks); i++ {
		payload.Write(blocks[i])
		streams = append(streams, bytes.NewReader(blocks[i]))
	}
	if fmt.Sprintf("%x", payload.Sum(nil)) != receipt.Payload {
		return errArchive
	}
	z, err := config.NewReader(io.MultiReader(streams...))
	if err != nil {
		return errArchive
	}
	links := archiveLinks{}
	seen := map[string]bool{}
	send := func(h, text string, hot, test bool) error {
		l := links[h]
		if seen[h] || archiveDigest([]byte(text)) != h || l == nil {
			return errArchive
		}
		seen[h] = true
		slices.Sort(l.projects)
		return emit(archiveDocument{Hash: h, Text: text, Projects: l.projects, Deleted: l.deleted, Blank: strings.TrimSpace(text) == "", Hot: hot, Test: test})
	}
	if err := readArchiveStream(z, receipt, links, send); err != nil {
		return err
	}
	for h, parts := range files {
		var text strings.Builder
		for i := 0; i < len(parts); i++ {
			text.WriteString(parts[i])
		}
		if err := send(h, text.String(), true, false); err != nil {
			return err
		}
	}
	if len(seen) != receipt.Texts || archiveRoot(seen) != receipt.Root {
		return errArchive
	}
	return readArchiveExamples(examples, links, send)
}

type archiveEmitter func(hash, text string, hot, test bool) error

// The signed stream orders tombstones before links, then text. Count
// opaque metadata without retaining or unmarshalling hundreds of thousands
// of fragment and event payloads.
func readArchiveStream(z io.Reader, receipt archiveManifest, links archiveLinks, send archiveEmitter) error {
	scan := bufio.NewScanner(io.LimitReader(z, 384<<20))
	scan.Buffer(make([]byte, 64<<10), 2<<20)
	counts := map[string]int{}
	metadata := sha256.New()
	deleted := map[string]bool{}
	for scan.Scan() {
		line := scan.Bytes()
		if !bytes.HasPrefix(line, []byte(`["`)) {
			return errArchive
		}
		name, data, ok := bytes.Cut(line[2:], []byte(`",`))
		if !ok || len(data) < 2 {
			return errArchive
		}
		data = data[:len(data)-1]
		kind := string(name)
		if kind == "text" {
			var pair [2]string
			if json.Unmarshal(data, &pair) != nil {
				return errArchive
			}
			if err := send(pair[0], pair[1], false, false); err != nil {
				return err
			}
			continue
		}
		metadata.Write(line)
		metadata.Write([]byte{'\n'})
		counts[kind]++
		switch kind {
		case "tombstones":
			var doc string
			if json.Unmarshal(data, &[1]any{&doc}) != nil {
				return errArchive
			}
			deleted[doc] = true
		case "link":
			var hash, doc, project string
			if json.Unmarshal(data, &[3]any{&hash, &doc, &project}) != nil || project == "" {
				return errArchive
			}
			links.add(hash, project, deleted[doc])
		}
	}
	if scan.Err() != nil || fmt.Sprintf("%x", metadata.Sum(nil)) != receipt.Metadata || !maps.Equal(counts, receipt.Counts) {
		return errArchive
	}
	return nil
}

func readArchiveExamples(raw []byte, links archiveLinks, send archiveEmitter) error {
	var e struct {
		Texts map[string]string
		Rows  map[string]struct {
			Doc     string   `json:"doc_id"`
			Hash    string   `json:"content_hash"`
			Deleted *float64 `json:"deleted_at"`
			Project string
		}
	}
	if json.Unmarshal(raw, &e) != nil || len(e.Texts) != 13 {
		return errArchive
	}
	projects := map[string]string{}
	deleted := map[string]bool{}
	for _, r := range e.Rows {
		if r.Project != "" {
			projects[r.Doc] = r.Project
		}
		if r.Deleted != nil {
			deleted[r.Doc] = true
		}
	}
	for _, r := range e.Rows {
		if r.Hash != "" {
			if projects[r.Doc] == "" {
				return errArchive
			}
			links.add(r.Hash, projects[r.Doc], deleted[r.Doc])
		}
	}
	for h, text := range e.Texts {
		if err := send(h, text, false, true); err != nil {
			return err
		}
	}
	return nil
}
