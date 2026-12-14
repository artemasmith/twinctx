//go:build sqlite_fts5

package main

import (
	"bytes"
	"errors"
	"net/url"
	"path"
	"slices"
	"strings"

	"github.com/dominikbraun/graph"
	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	gmtext "github.com/yuin/goldmark/text"
	"go.abhg.dev/goldmark/wikilink"
	"go.yaml.in/yaml/v3"
)

// Keep unresolved targets, so a newly ambiguous title invalidates old
// edges even if no referring file changed.
type vaultLinks struct {
	Wiki     []string
	Markdown []string
	Aliases  []string
}

var noteMarkdown = goldmark.New(goldmark.WithExtensions(&wikilink.Extender{}))

func noteMetadata(data []byte) (body []byte, project string, aliases []string) {
	data = bytes.TrimPrefix(data, []byte("\xef\xbb\xbf"))
	first, rest, ok := bytes.Cut(data, []byte("\n"))
	if !ok || string(bytes.TrimSpace(first)) != "---" {
		return data, "", nil
	}
	for tail := rest; len(tail) > 0; {
		line, next, _ := bytes.Cut(tail, []byte("\n"))
		if string(bytes.TrimSpace(line)) == "---" {
			var meta map[string]yaml.Node
			if yaml.Unmarshal(rest[:len(rest)-len(tail)], &meta) == nil {
				if id := meta["project_id"]; id.Kind == yaml.ScalarNode && id.Tag != "!!null" {
					project = strings.TrimSpace(id.Value)
				}
				for _, key := range []string{"aliases", "alias"} {
					node := meta[key]
					if node.Kind == yaml.ScalarNode && node.Tag == "!!str" {
						aliases = append(aliases, node.Value)
					}
					if node.Kind == yaml.SequenceNode {
						for _, n := range node.Content {
							if n.Kind == yaml.ScalarNode && n.Tag == "!!str" {
								aliases = append(aliases, n.Value)
							}
						}
					}
				}
			}
			return next, project, aliases
		}
		tail = next
	}
	return data, "", nil
}

func parseNote(rel string, data []byte) (text, project string, links vaultLinks) {
	body, project, aliases := noteMetadata(data)
	links.Aliases = aliases
	doc := noteMarkdown.Parser().Parse(gmtext.NewReader(body))
	_ = ast.Walk(doc, func(node ast.Node, entering bool) (ast.WalkStatus, error) {
		if entering {
			switch n := node.(type) {
			case *wikilink.Node:
				if target := strings.TrimSpace(string(n.Target)); target != "" {
					links.Wiki = append(links.Wiki, target)
				}
			case *ast.Link:
				u, err := url.Parse(string(n.Destination))
				if err == nil && u.Scheme == "" && u.Host == "" && u.Path != "" {
					links.Markdown = append(links.Markdown, u.Path)
				}
			}
		}
		return ast.WalkContinue, nil
	})
	// Index the original Markdown including tags, YAML and the note name.
	return rel + "\n" + string(data), project, links
}

type noteNames map[string]string

func noteKey(s string) string {
	return strings.TrimSuffix(strings.ToLower(strings.TrimSpace(s)), ".md")
}

func (names noteNames) add(name, rel string) {
	key := noteKey(name)
	if key == "" {
		return
	}
	if prev, ok := names[key]; ok && prev != rel {
		names[key] = "" // Ambiguous, independent of map iteration order.
	} else {
		names[key] = rel
	}
}

func relativeNote(source, target string) string {
	if strings.HasPrefix(target, "/") {
		return path.Clean(strings.TrimPrefix(target, "/"))
	}
	return path.Join(path.Dir(source), target)
}

func graphEdges(notes map[string]vaultLinks) ([][2]string, error) {
	g := graph.New(graph.StringHash, graph.Directed())
	files, titles, aliases := noteNames{}, noteNames{}, noteNames{}
	for rel, links := range notes {
		if err := g.AddVertex(rel); err != nil {
			return nil, err
		}
		files.add(rel, rel)
		titles.add(path.Base(rel), rel)
		for _, alias := range links.Aliases {
			aliases.add(alias, rel)
		}
	}
	for source, links := range notes {
		add := func(dest string) error {
			if dest == "" {
				return nil
			}
			err := g.AddEdge(source, dest)
			if errors.Is(err, graph.ErrEdgeAlreadyExists) {
				return nil
			}
			return err
		}
		for _, target := range links.Markdown {
			if err := add(files[noteKey(relativeNote(source, target))]); err != nil {
				return nil, err
			}
		}
		for _, target := range links.Wiki {
			key := noteKey(target)
			var dest string
			if strings.Contains(target, "/") {
				if strings.HasPrefix(target, "./") || strings.HasPrefix(target, "../") {
					dest = files[noteKey(relativeNote(source, target))]
				} else {
					dest = files[noteKey(path.Clean(strings.TrimPrefix(target, "/")))]
				}
			} else if file, exists := titles[key]; exists {
				dest = file
			} else {
				dest = aliases[key]
			}
			if err := add(dest); err != nil {
				return nil, err
			}
		}
	}
	adjacency, err := g.AdjacencyMap()
	if err != nil {
		return nil, err
	}
	var edges [][2]string
	for source, targets := range adjacency {
		for dest := range targets {
			edges = append(edges, [2]string{source, dest})
		}
	}
	slices.SortFunc(edges, func(a, b [2]string) int {
		if a[0] != b[0] {
			return strings.Compare(a[0], b[0])
		}
		return strings.Compare(a[1], b[1])
	})
	return edges, nil
}
