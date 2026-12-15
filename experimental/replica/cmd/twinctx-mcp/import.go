//go:build sqlite_fts5

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

const exportLimit = 16 << 20

type exportOutput struct{ buf bytes.Buffer }

func (out *exportOutput) Write(p []byte) (int, error) {
	if len(p) > exportLimit-out.buf.Len() {
		return 0, io.ErrShortWrite
	}
	return out.buf.Write(p)
}

type memoryExport struct {
	Error             json.RawMessage
	Source, Workspace string
	Card              []string
	Artifacts         []struct {
		ID, Kind, Text string
		Session        string `json:"session_id"`
		Project        string `json:"project_id"`
	}
}

type origin struct {
	Workspace, Kind string
	Session         string `json:"session_id"`
	External        string `json:"source_id"`
}

// Serialize the fetch as well as the write. Two concurrent collectors must
// not let the older response overwrite a newer card.
func collectMemory(dir string) error {
	return withImportLock(dir, func() error {
		cfg := configuredCommand(dir, true)
		if !cfg.Native || len(cfg.Command) == 0 {
			return errors.New("native collector unavailable")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, cfg.Command[0], cfg.Command[1:]...)
		cmd.WaitDelay = 250 * time.Millisecond
		payload, _ := json.Marshal(object{"op": "native_export", "project_id": dialogProject})
		cmd.Stdin = bytes.NewReader(payload)
		var out exportOutput
		cmd.Stdout = &out
		if cmd.Run() != nil || ctx.Err() != nil {
			return errors.New("native export failed")
		}
		return applyExport(dir, out.buf.Bytes(), true)
	})
}

func importMemory(dir string, in io.Reader) error {
	raw, err := io.ReadAll(io.LimitReader(in, exportLimit+1))
	if err != nil {
		return err
	}
	return withImportLock(dir, func() error { return applyExport(dir, raw, false) })
}

func withImportLock(dir string, run func() error) error {
	if !privateDir(dir) {
		return errors.New("unsafe import directory")
	}
	f, err := os.OpenFile(filepath.Join(dir, "memory-import.lock"), os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if !privateImportFile(f) {
		return errors.New("unsafe import lock")
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	return run()
}

func privateImportFile(f *os.File) bool {
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		return false
	}
	st := info.Sys().(*syscall.Stat_t)
	return st.Nlink == 1 && st.Uid == uint32(os.Geteuid())
}

type importHead struct {
	origin
	ID, Text, Source string
	ValidTo          string `json:"valid_to"`
	Project          string `json:"project_id"`
}

// The single writer's journal is also its durable import checkpoint. A
// partial run can be replayed without relying on a second file being current.
func importHeads(dir string) (map[origin]importHead, error) {
	heads := make(map[origin]importHead)
	f, err := os.OpenFile(filepath.Join(dir, "outbox.jsonl"), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if os.IsNotExist(err) {
		return heads, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if !privateImportFile(f) {
		return nil, errors.New("unsafe import journal")
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH); err != nil {
		return nil, err
	}
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 8<<20)
	for sc.Scan() {
		var h importHead
		if err = json.Unmarshal(sc.Bytes(), &h); err != nil {
			return nil, err
		}
		if h.Source == "honcho" && h.External != "" {
			heads[h.origin] = h
		}
	}
	return heads, sc.Err()
}

func applyExport(dir string, raw []byte, live bool) error {
	var data memoryExport
	invalid := errors.New("invalid owner export")
	if len(raw) > exportLimit || !utf8.Valid(raw) || json.Unmarshal(raw, &data) != nil || data.Error != nil || data.Source != "honcho" {
		return invalid
	}
	native := data.Workspace == "native-owner"
	if !native && (live || data.Workspace != "twinctx-owner" || len(data.Card) > 0) {
		return invalid
	}
	if len(data.Card) > 128 || (data.Artifacts == nil && data.Card == nil) {
		return invalid
	}
	heads, err := importHeads(dir)
	if err != nil {
		return err
	}
	input := make(map[origin]importHead)
	stage := func(k origin, text, project string) error {
		if strings.TrimSpace(text) == "" || len(text) > 64<<10 || strings.ContainsRune(text, 0) {
			return invalid
		}
		row := importHead{origin: k, Text: text, Project: project, Source: data.Source}
		if prev, ok := input[k]; ok && prev != row {
			return invalid
		}
		input[k] = row
		return nil
	}
	for _, a := range data.Artifacts {
		if strings.TrimSpace(a.ID) == "" || len(a.ID) > 512 || len(a.Session) > 512 || strings.ContainsRune(a.ID+a.Session, 0) {
			return invalid
		}
		project := "owner-archive-v1"
		if native {
			if (a.Kind != "summary" && a.Kind != "observation") || (a.Session != "" && a.Session != dialogID(dialogProject)) {
				return invalid
			}
		} else {
			if a.Kind != "message" || strings.TrimSpace(a.Session) == "" {
				return invalid
			}
			if strings.TrimSpace(a.Project) != "" && len(a.Project) <= 256 && !strings.ContainsRune(a.Project, 0) && !reservedMemory(a.Project) && dialogID(a.Project) == a.Session {
				project = a.Project
			}
		}
		if err = stage(origin{data.Workspace, a.Kind, a.Session, a.ID}, a.Text, project); err != nil {
			return err
		}
	}
	if native && data.Card != nil {
		for i, text := range data.Card {
			k := origin{data.Workspace, "card", dialogID(dialogProject), strconv.Itoa(i)}
			if err = stage(k, text, "owner-card-v1"); err != nil {
				return err
			}
		}
		// Empty slots are expired replacements. Never delete on a missing
		// or null card, which is not an authoritative empty snapshot.
		for k := range heads {
			if k.Workspace == data.Workspace && k.Kind == "card" {
				if _, ok := input[k]; !ok {
					input[k] = importHead{origin: k, Project: "owner-card-v1"}
				}
			}
		}
	}
	keys := make([]origin, 0, len(input))
	for k := range input {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].External < keys[j].External })
	for _, k := range keys {
		row, prev := input[k], heads[k]
		deleted := row.Text == ""
		if deleted {
			row.Text = "[removed]"
		}
		if prev.ID != "" && row.Text == prev.Text && row.Project == prev.Project && deleted == (prev.ValidTo != "") {
			continue
		}
		// Including the predecessor preserves A -> B -> A as three versions.
		identity, _ := json.Marshal([]any{k, prev.ID, row.Project, row.Text, deleted})
		fields := map[string]string{
			"source": "honcho", "workspace": k.Workspace, "kind": k.Kind,
			"source_id": k.External, "session_id": k.Session,
			"project_id": row.Project, "text": row.Text,
			"id": "honcho-" + dialogID(string(identity)),
		}
		if prev.ID != "" {
			fields["supersedes"] = prev.ID
		}
		if deleted {
			fields["valid_to"] = "1970-01-01T00:00:00Z"
		}
		if _, err = appendRecord(dir, fields); err != nil {
			return err
		}
	}
	return nil
}
