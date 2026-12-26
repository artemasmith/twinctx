//go:build sqlite_fts5

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	searchNetworkBudget = 2 * time.Second
	searchVectorDim     = 384
)

// Neither the server's response nor a query or passage belongs in a log.
var (
	errSearchPermission = errors.New("search permission unavailable")
	errSearchEmbedding  = errors.New("embedding unavailable")
)

type searchConfig struct {
	Version        int      `json:"version"`
	Projects       []string `json:"projects"`
	Socket         string   `json:"socket"`
	file, endpoint os.FileInfo
	digest         [sha256.Size]byte
}

func (c searchConfig) allows(project string) bool {
	return project != "" && !ownerArchiveProject(project) && slices.Contains(c.Projects, project)
}

// Canonical paths only, including the ancestors. On macOS use /private/tmp
// instead of a path through /tmp. Do not follow a symlink at the final open.
func searchPhysical(path string) bool {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return false
	}
	resolved, err := filepath.EvalSymlinks(path)
	return err == nil && resolved == path
}

func loadSearchConfig(dir string) (searchConfig, error) {
	var c searchConfig
	root, err := filepath.Abs(dir)
	if err != nil || !searchPhysical(root) || !privateDir(root) {
		return c, errSearchPermission
	}
	f, err := os.OpenFile(filepath.Join(root, "search.json"), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return c, errSearchPermission
	}
	defer f.Close()
	if !privateImportFile(f) {
		return c, errSearchPermission
	}
	c.file, err = f.Stat()
	if err != nil {
		return c, errSearchPermission
	}
	const maxConfig = 64 << 10
	raw, err := io.ReadAll(io.LimitReader(f, maxConfig+1))
	if err != nil || len(raw) > maxConfig || !utf8.Valid(raw) {
		return c, errSearchPermission
	}
	c.digest = sha256.Sum256(raw)
	// The normal struct decoder accepts duplicate and case-folded keys.
	// For an access grant require each field exactly once.
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return searchConfig{}, errSearchPermission
	}
	fields := map[string]any{"version": &c.Version, "projects": &c.Projects, "socket": &c.Socket}
	for dec.More() {
		key, err := dec.Token()
		name, ok := key.(string)
		if err != nil || !ok || fields[name] == nil || dec.Decode(fields[name]) != nil {
			return searchConfig{}, errSearchPermission
		}
		delete(fields, name)
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') || len(fields) != 0 || dec.Decode(new(any)) != io.EOF || c.Version != 1 || len(c.Projects) == 0 {
		return searchConfig{}, errSearchPermission
	}
	seen := make(map[string]bool)
	for _, p := range c.Projects {
		if p == "" || len(p) > 256 || strings.TrimSpace(p) != p || strings.ContainsAny(p, "*?[]\x00\r\n") || ownerArchiveProject(p) || seen[p] {
			return searchConfig{}, errSearchPermission
		}
		seen[p] = true
	}
	if !searchPhysical(c.Socket) {
		return searchConfig{}, errSearchPermission
	}
	c.endpoint, err = os.Lstat(c.Socket)
	if err != nil || c.endpoint.Mode()&os.ModeSocket == 0 || c.endpoint.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return searchConfig{}, errSearchPermission
	}
	return c, nil
}

func (c searchConfig) unchanged(dir string) bool {
	now, err := loadSearchConfig(dir)
	return err == nil && now.digest == c.digest && os.SameFile(c.file, now.file) && os.SameFile(c.endpoint, now.endpoint)
}

// The caller starts the query deadline before local selection. Neither dialing
// nor receiving a partial body grants the request another time budget.
func (c searchConfig) embed(ctx context.Context, dir, project string, inputs []string) ([][]float32, error) {
	if !c.allows(project) || !c.unchanged(dir) {
		return nil, errSearchPermission
	}
	if len(inputs) == 0 || len(inputs) > 32 {
		return nil, errSearchEmbedding
	}
	for _, input := range inputs {
		if !strings.HasPrefix(input, "query: ") && !strings.HasPrefix(input, "passage: ") {
			return nil, errSearchEmbedding
		}
	}
	raw, err := json.Marshal(map[string]any{"inputs": inputs, "normalize": true, "truncate": true})
	if err != nil {
		return nil, errSearchEmbedding
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost/embed", bytes.NewReader(raw))
	if err != nil {
		return nil, errSearchEmbedding
	}
	req.Header.Set("Content-Type", "application/json")
	// RoundTrip cannot follow redirects. No proxy, TCP fallback, shared
	// connection pool or implicit retry on a stale connection.
	tr := &http.Transport{
		DisableKeepAlives:      true,
		DisableCompression:     true,
		MaxResponseHeaderBytes: 16 << 10,
		DialContext: func(dialCtx context.Context, _, _ string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(dialCtx, "unix", c.Socket)
			if err != nil {
				return nil, errSearchEmbedding
			}
			if ctx.Err() != nil || !c.unchanged(dir) {
				conn.Close()
				return nil, errSearchPermission
			}
			return conn, nil
		},
	}
	resp, err := tr.RoundTrip(req)
	if err != nil {
		return nil, errSearchEmbedding
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, errSearchEmbedding
	}
	limit := int64(len(inputs)) * (32 << 10)
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || int64(len(body)) > limit {
		return nil, errSearchEmbedding
	}
	vectors, err := decodeSearchVectors(body, len(inputs))
	if err != nil || !c.unchanged(dir) || ctx.Err() != nil {
		return nil, errSearchEmbedding
	}
	return vectors, nil
}

func decodeSearchVectors(raw []byte, count int) ([][]float32, error) {
	// Decode JSON numbers explicitly: decoding straight into []float32 would
	// silently accept null components as zero.
	var rows [][]any
	if json.Unmarshal(raw, &rows) != nil || len(rows) != count {
		return nil, errSearchEmbedding
	}
	out := make([][]float32, count)
	for i, row := range rows {
		if len(row) != searchVectorDim {
			return nil, errSearchEmbedding
		}
		out[i] = make([]float32, searchVectorDim)
		var sum float64
		for j, component := range row {
			x, ok := component.(float64)
			if !ok || math.IsNaN(x) || math.IsInf(x, 0) {
				return nil, errSearchEmbedding
			}
			sum += x * x
			out[i][j] = float32(x)
		}
		if math.Abs(math.Sqrt(sum)-1) >= 0.001 {
			return nil, errSearchEmbedding
		}
	}
	return out, nil
}
