//go:build sqlite_fts5

package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/artemasmith/twinctx/experimental/replica/policy"
)

const factInputLimit = 1 << 20
const explicitSource = "twinctx_remember"

var (
	errFactMissing  = errors.New("not_found")
	errFactInvalid  = errors.New("invalid")
	errFactConflict = errors.New("conflict")
)

type factCommand struct {
	Action   string `json:"action"`
	ID       string `json:"id"`
	Project  string `json:"project_id"`
	Expected string `json:"expected_version"`
	Target   string `json:"target_version"`
	Reason   string `json:"reason"`
	Text     string `json:"text"`
}

type factVersion struct {
	policy.Record
	Origin  string `json:"origin"`
	Action  string `json:"action"`
	Text    string `json:"text"`
	Reason  string `json:"reason"`
	Revoked string `json:"revoked"`
	Target  string `json:"target_version"`
}

// Rebuild one private chain independently of the disposable FTS projection.
// Never filter out untrusted children before checking for a competing branch.
func factChain(records map[string]json.RawMessage, project, id string) ([]factVersion, error) {
	if reservedMemory(project) {
		return nil, errFactMissing
	}
	// Decode private metadata and text only for the requested chain.
	// Other sources can legitimately use a different JSON type for "reason".
	nodes := map[string]policy.Record{}
	next := map[string]string{}
	conflict := map[string]bool{}
	for hash, raw := range records {
		var v policy.Record
		if json.Unmarshal(raw, &v) != nil {
			return nil, errFactConflict
		}
		if v.ProjectID != project {
			continue
		}
		v.Hash = hash
		if _, ok := nodes[v.ID]; ok {
			conflict[v.ID] = true
		}
		nodes[v.ID] = v
		if v.Supersedes != "" {
			if _, ok := next[v.Supersedes]; ok {
				conflict[v.Supersedes] = true
			}
			next[v.Supersedes] = v.ID
		}
	}
	if _, ok := nodes[id]; !ok {
		return nil, errFactMissing
	}
	for i := 0; nodes[id].Supersedes != ""; i++ {
		if i >= len(nodes) {
			return nil, errFactConflict
		}
		id = nodes[id].Supersedes
	}
	var chain []factVersion
	var versions []policy.Record
	for ; id != ""; id = next[id] {
		node, ok := nodes[id]
		if !ok || conflict[id] || len(chain) >= len(nodes) {
			return nil, errFactConflict
		}
		var v factVersion
		if json.Unmarshal(records[node.Hash], &v) != nil {
			return nil, errFactConflict
		}
		v.Record = node
		if v.Origin != explicitSource || !strings.HasPrefix(v.ID, "mcp-") {
			return nil, errFactMissing
		}
		chain = append(chain, v)
		versions = append(versions, v.Record)
	}
	if len(chain) == 0 {
		return nil, errFactConflict
	}
	windows := policy.Compile(versions)
	tail := windows[chain[len(chain)-1].Hash]
	now := time.Now().UnixMicro()
	if tail.Status != "verified" || now < tail.Start || now >= tail.End {
		return nil, errFactConflict
	}
	return chain, nil
}

func (q factCommand) valid() bool {
	if q.ID == "" || len(q.ID) > 256 || len(q.Project) > 256 || len(q.Expected) > 256 || len(q.Target) > 256 {
		return false
	}
	if q.Action == "inspect" {
		return q.Expected == "" && q.Target == "" && q.Text == "" && q.Reason == ""
	}
	if q.Expected == "" || strings.TrimSpace(q.Reason) == "" || len(q.Reason) > 4096 {
		return false
	}
	switch q.Action {
	case "correct":
		return q.Target == "" && strings.TrimSpace(q.Text) != "" && len(q.Text) <= 65536
	case "rollback":
		return q.Text == "" && q.Target != ""
	case "revoke":
		return q.Text == "" && q.Target == ""
	}
	return false
}

func (q factCommand) appendVersion(dir string, chain []factVersion) (factVersion, error) {
	tail := chain[len(chain)-1]
	if tail.ID != q.Expected {
		return factVersion{}, errFactConflict
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	if tail.ValidFrom != "" {
		start, err := policy.Parse(tail.ValidFrom)
		if err != nil || start >= now.UnixMicro() {
			return factVersion{}, errFactConflict
		}
	}
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return factVersion{}, err
	}
	fields := map[string]string{
		"id": "mcp-" + hex.EncodeToString(token[:]), "origin": explicitSource, "action": q.Action,
		"supersedes": tail.ID, "reason": q.Reason, "valid_from": now.Format(time.RFC3339Nano), "text": q.Text,
	}
	if q.Project != "" {
		fields["project_id"] = q.Project
	}
	switch q.Action {
	case "revoke":
		if tail.Revoked == "true" {
			return factVersion{}, errFactConflict
		}
		fields["revoked"] = "true"
		fields["text"] = "—" // a non-empty marker with no FTS tokens
	case "rollback":
		for _, v := range chain[:len(chain)-1] {
			if v.ID == q.Target && v.Revoked != "true" {
				fields["text"] = v.Text
				fields["target_version"] = v.ID
				break
			}
		}
		if fields["text"] == "" {
			return factVersion{}, errFactInvalid
		}
	}
	raw, err := json.Marshal(fields)
	if err != nil {
		return factVersion{}, err
	}
	var version factVersion
	if err = json.Unmarshal(raw, &version); err != nil {
		return factVersion{}, err
	}
	_, err = appendRecord(dir, fields)
	return version, err
}

func factView(chain []factVersion) object {
	history := make([]object, 0, len(chain))
	for _, v := range chain {
		text := v.Text
		if v.Revoked == "true" {
			text = ""
		}
		history = append(history, object{"version": v.ID, "text": text, "reason": v.Reason, "revoked": v.Revoked == "true", "action": v.Action, "valid_from": v.ValidFrom, "valid_to": v.ValidTo, "supersedes": v.Supersedes, "target_version": v.Target})
	}
	tail := history[len(history)-1]
	return object{"id": chain[0].ID, "project_id": chain[0].ProjectID, "source": explicitSource, "version": tail["version"], "text": tail["text"], "reason": tail["reason"], "revoked": tail["revoked"], "history": history}
}

// Domain refusals are structured local JSON. I/O failures propagate to
// executeLocal and are never represented as a successful write.
func manageFacts(dir string, in io.Reader, out io.Writer) error {
	enc := json.NewEncoder(out)
	raw, err := io.ReadAll(io.LimitReader(in, factInputLimit+1))
	if err != nil {
		return err
	}
	var q factCommand
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if len(raw) > factInputLimit || !utf8.Valid(raw) || !json.Valid(raw) || dec.Decode(&q) != nil || !q.valid() {
		return enc.Encode(object{"error": "invalid"})
	}
	defer releaseSnapshot()
	var result object
	err = withFactLock(dir, func(records map[string]json.RawMessage) error {
		chain, e := factChain(records, q.Project, q.ID)
		if e != nil {
			return e
		}
		if chain[0].ID != q.ID {
			return errFactMissing
		}
		if q.Action != "inspect" {
			version, e := q.appendVersion(dir, chain)
			if e != nil {
				return e
			}
			chain = append(chain, version)
		}
		result = factView(chain)
		return nil
	})
	switch err {
	case nil:
		return enc.Encode(result)
	case errFactInvalid, errFactConflict, errFactMissing:
		return enc.Encode(object{"error": err.Error()})
	default:
		return err
	}
}
