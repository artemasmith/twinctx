// Package policy computes visibility intervals from immutable replica metadata.
package policy

import (
	"errors"
	"math"
	"regexp"
	"time"
)

type Record struct {
	ID         string `json:"id"`
	ProjectID  string `json:"project_id"`
	Hash       string `json:"hash"`
	ValidFrom  string `json:"valid_from"`
	ValidTo    string `json:"valid_to"`
	Supersedes string `json:"supersedes"`
}

// A verified record is visible for Start <= at < End, in UTC microseconds.
type Window struct {
	Start, End int64
	Status     string
}

// time.Parse also accepts single-digit hours, comma fractions and offsets
// like +24:60. Restrict it to the formats shared with the Python client.
var timestamp = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)

func Parse(value string) (int64, error) {
	layout := time.DateOnly
	if len(value) != len(time.DateOnly) {
		if !timestamp.MatchString(value) {
			return 0, errors.New("expected date or RFC 3339 timestamp")
		}
		layout = time.RFC3339
	}
	t, err := time.Parse(layout, value)
	// Both the input and its UTC conversion must fit Python datetime.
	if err != nil || t.Year() == 0 || t.UTC().Year() < 1 || t.UTC().Year() > 9999 {
		return 0, errors.New("invalid calendar date or time")
	}
	return t.UnixMicro(), nil
}

func interval(r Record) Window {
	w := Window{Start: math.MinInt64, End: math.MaxInt64, Status: "verified"}
	var a, b error
	if r.ValidFrom != "" {
		w.Start, a = Parse(r.ValidFrom)
	}
	if r.ValidTo != "" {
		w.End, b = Parse(r.ValidTo)
	}
	if a != nil || b != nil || w.End <= w.Start || r.ID == "" {
		w.Status = "degraded"
	}
	return w
}

type node struct {
	hashes            []string
	parents, children []*node
	visited           bool
}

// Compile expects content hashes computed by the caller. Group before
// filtering on search terms, so a non-matching child still retires its parent.
// Each vertex is a project-local ID. Multiple hashes on it denote a conflict.
func Compile(records []Record) map[string]Window {
	type key struct{ project, id string }
	nodes := make(map[key]*node, len(records))
	get := func(project, id string) *node {
		k := key{project, id}
		if nodes[k] == nil {
			nodes[k] = new(node)
		}
		return nodes[k]
	}
	windows := make(map[string]Window, len(records))
	for _, r := range records {
		if _, ok := windows[r.Hash]; ok {
			continue
		}
		windows[r.Hash] = interval(r)
		n := get(r.ProjectID, r.ID)
		n.hashes = append(n.hashes, r.Hash)
		if r.Supersedes != "" {
			p := get(r.ProjectID, r.Supersedes)
			n.parents = append(n.parents, p)
			p.children = append(p.children, n)
		}
	}

	var component []*node
	for _, n := range nodes {
		if n.visited {
			continue
		}
		component = append(component[:0], n)
		n.visited = true
		for i := 0; i < len(component); i++ {
			v := component[i]
			for _, adjacent := range [][]*node{v.parents, v.children} {
				for _, next := range adjacent {
					if !next.visited {
						next.visited = true
						component = append(component, next)
					}
				}
			}
		}
		resolve(component, windows)
	}
	return windows
}

// A connected graph with at most one parent and one child per vertex is
// either a chain or a cycle. A cycle has no tail. Propagate bad metadata
// through the entire component, never resurrecting a stale ancestor.
func resolve(component []*node, windows map[string]Window) {
	var tail *node
	conflict, invalid := false, false
	for _, n := range component {
		if len(n.hashes) != 1 || len(n.children) > 1 {
			conflict = true
		}
		if len(n.children) == 0 {
			tail = n
		}
		for _, hash := range n.hashes {
			if windows[hash].Status == "degraded" {
				invalid = true
			}
		}
	}
	if conflict || invalid || tail == nil {
		status := "ambiguous"
		if invalid {
			status = "degraded"
		}
		for _, n := range component {
			for _, hash := range n.hashes {
				windows[hash] = Window{Status: status}
			}
		}
		return
	}
	// Closing a successor never reopens its predecessor. An undated
	// replacement, including a deletion, supersedes unconditionally.
	cutoff := int64(math.MaxInt64)
	for n := tail; ; n = n.parents[0] {
		hash := n.hashes[0]
		w := windows[hash]
		w.End = min(w.End, cutoff)
		windows[hash] = w
		cutoff = min(cutoff, w.Start)
		if len(n.parents) == 0 {
			break
		}
	}
}
