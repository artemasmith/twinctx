package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const (
	sourceA   = `{"id":"marker-alpha","text":"canary apricot","source":"secret-source-A"}`
	sourceB   = `{"id":"marker-bravo","text":"canary banana"}`
	sourceC   = `{"id":"marker-charlie","text":"canary cherry"}`
	channelID = "bc00d1447f4a551e88adcb82d317a090"
	writerID  = "ab01ab01ab01ab01ab01ab01ab01ab01"
	readerID  = "cd02cd02cd02cd02cd02cd02cd02cd02"
	writerRef = "refs/heads/" + writerID
)

type pair struct {
	t              *testing.T
	a, b, remote   string
	key            []byte
	writer, reader ed25519.PrivateKey
}

func requireOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func readTestFile(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(name)
	requireOK(t, err)
	return data
}

func (p *pair) git(input []byte, args ...string) []byte {
	p.t.Helper()
	cmd := exec.Command("git", append([]string{"--git-dir=" + p.remote}, args...)...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_CONFIG_NOSYSTEM=1", "GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@example.invalid", "GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@example.invalid"}
	cmd.Stdin = bytes.NewReader(input)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		p.t.Fatalf("git %v: %v: %s", args, err, stderr.Bytes())
	}
	return out
}

func (p *pair) head() string {
	return strings.TrimSpace(string(p.git(nil, "rev-parse", writerRef)))
}

func source(dir string) string { return filepath.Join(dir, "source.jsonl") }

func (p *pair) write(dir string, rows ...string) {
	var data string
	if len(rows) > 0 {
		data = strings.Join(rows, "\n") + "\n"
	}
	requireOK(p.t, os.WriteFile(source(dir), []byte(data), 0600))
}

func newPair(t *testing.T) *pair {
	pubA, a, err := ed25519.GenerateKey(nil)
	requireOK(t, err)
	pubB, b, err := ed25519.GenerateKey(nil)
	requireOK(t, err)
	p := &pair{t: t, a: t.TempDir(), b: t.TempDir(), remote: filepath.Join(t.TempDir(), "remote.git"), writer: a, reader: b, key: make([]byte, 32)}
	_, err = rand.Read(p.key)
	requireOK(t, err)
	p.git(nil, "init", "--bare", "--quiet")
	peers := map[string]string{writerID: base64.StdEncoding.EncodeToString(pubA), readerID: base64.StdEncoding.EncodeToString(pubB)}
	for _, node := range []struct {
		dir, device string
		signer      ed25519.PrivateKey
	}{{p.a, writerID, a}, {p.b, readerID, b}} {
		requireOK(t, os.Chmod(node.dir, 0700))
		cfg, err := json.Marshal(config{Device: node.device, Channel: channelID, Remote: p.remote, Sources: []string{source(node.dir)}, Peers: peers})
		requireOK(t, err)
		for name, data := range map[string][]byte{"config.json": cfg, "seed": node.signer.Seed(), "key": p.key} {
			requireOK(t, os.WriteFile(filepath.Join(node.dir, name), data, 0600))
		}
		p.write(node.dir)
	}
	return p
}

func (p *pair) run(dir string) status {
	p.t.Helper()
	st, err := syncOnce(dir)
	requireOK(p.t, err)
	if !st.OK || st.UTC == "" {
		p.t.Fatalf("unexpected status %+v", st)
	}
	return st
}

func (p *pair) check(dir string, conflict bool, rows ...string) {
	p.t.Helper()
	hits, err := search(dir, "canary")
	requireOK(p.t, err)
	canonical := func(data []byte) string {
		var obj map[string]any
		requireOK(p.t, json.Unmarshal(data, &obj))
		out, err := json.Marshal(obj)
		requireOK(p.t, err)
		return string(out)
	}
	var got, want []string
	for _, h := range hits {
		if h.Conflict != conflict {
			p.t.Fatalf("wrong conflict flag %v", h.Conflict)
		}
		got = append(got, canonical(h.Record))
	}
	for _, r := range rows {
		want = append(want, canonical([]byte(r)))
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		p.t.Fatalf("got %v, want %v", got, want)
	}
}

func (p *pair) noPlaintext(data []byte) {
	for _, secret := range [][]byte{[]byte("canary"), []byte("marker-"), []byte("secret-source-A"), p.key, p.writer.Seed(), p.reader.Seed()} {
		if bytes.Contains(data, secret) || bytes.Contains(data, []byte(base64.StdEncoding.EncodeToString(secret))) {
			p.t.Fatal("plaintext or key exposed")
		}
	}
}

func (p *pair) reject() {
	p.t.Helper()
	state := filepath.Join(p.b, "state.json")
	before := readTestFile(p.t, state)
	if _, err := syncOnce(p.b); err == nil {
		p.t.Fatal("accepted invalid delivery")
	}
	if !bytes.Equal(before, readTestFile(p.t, state)) {
		p.t.Fatal("failed delivery changed confirmed state")
	}
	data := readTestFile(p.t, filepath.Join(p.b, "status.json"))
	p.noPlaintext(data)
	var st status
	requireOK(p.t, json.Unmarshal(data, &st))
	if st.OK || st.Stage == "" {
		p.t.Fatalf("missing failure status: %+v", st)
	}
}

// SPEC:sync/delivery/delta
func TestEncryptedDelta(t *testing.T) {
	p := newPair(t)
	p.write(p.a, sourceA)
	p.run(p.a)
	first := p.head()
	p.run(p.a)
	if p.head() != first {
		t.Fatal("empty commit on retry")
	}
	p.write(p.a, sourceA, sourceB)
	p.run(p.a)
	second := p.head()
	packet := p.git(nil, "cat-file", "blob", second+":packet")
	records, err := unseal(p.key, p.writer.Public().(ed25519.PublicKey), channelID, writerID, first, packet)
	requireOK(t, err)
	if len(records) != 1 || !bytes.Contains(records[0], []byte("marker-bravo")) {
		t.Fatal("expected only the second record")
	}
	p.noPlaintext(p.git(nil, "cat-file", "--batch", "--batch-all-objects"))
	requireOK(t, os.Remove(filepath.Join(p.a, "state.json")))
	p.run(p.a)
	if p.head() != second {
		t.Fatal("lost state caused duplicate publication")
	}
	p.check(p.a, false, sourceA, sourceB)
}

// SPEC:sync/delivery/exchange
func TestExchangeOffline(t *testing.T) {
	p := newPair(t)
	p.write(p.a, sourceA)
	p.write(p.b, sourceB)
	for range 2 {
		p.run(p.a)
		p.run(p.b)
	}
	for dir, record := range map[string]string{p.a: sourceA, p.b: sourceB} {
		p.check(dir, false, sourceA, sourceB)
		if string(readTestFile(t, source(dir))) != record+"\n" {
			t.Fatal("source changed")
		}
		p.noPlaintext(readTestFile(t, filepath.Join(dir, "status.json")))
	}
	requireOK(t, os.Rename(p.remote, p.remote+".offline"))
	p.reject()
	p.check(p.b, false, sourceA, sourceB)
}

// Forge an otherwise valid commit pointing at an arbitrary packet.
func (p *pair) installPacket(parent string, data []byte) {
	blob := strings.TrimSpace(string(p.git(data, "hash-object", "-w", "--stdin")))
	tree := strings.TrimSpace(string(p.git([]byte(fmt.Sprintf("100644 blob %s\tpacket\n", blob)), "mktree")))
	tip := strings.TrimSpace(string(p.git([]byte("fixture\n"), "commit-tree", tree, "-p", parent)))
	p.git(nil, "update-ref", writerRef, tip)
}

// SPEC:sync/delivery/tamper
func TestTamper(t *testing.T) {
	p := newPair(t)
	p.write(p.a, sourceA)
	p.run(p.a)
	p.run(p.b)
	first := p.head()
	for _, test := range []struct {
		name, channel, parent string
		key                   ed25519.PrivateKey
	}{
		{"modified", channelID, first, p.writer},
		{"wrong-signer", channelID, first, p.reader},
		{"wrong-channel", readerID, first, p.writer},
		{"wrong-parent", channelID, "", p.writer},
	} {
		t.Run(test.name, func(t *testing.T) {
			packet, err := seal(p.key, test.key, test.channel, writerID, test.parent, []json.RawMessage{json.RawMessage(sourceB)})
			requireOK(t, err)
			if test.name == "modified" {
				packet[len(packet)/2] ^= 1
			}
			testPair := *p
			testPair.t = t
			testPair.installPacket(first, packet)
			testPair.reject()
			testPair.check(p.b, false, sourceA)
		})
	}
}

// SPEC:sync/delivery/gap
func TestGapAndRecovery(t *testing.T) {
	p := newPair(t)
	p.write(p.a, sourceA)
	p.run(p.a)
	p.run(p.b)
	first := p.head()
	p.write(p.a, sourceA, sourceB)
	p.run(p.a)
	p.write(p.a, sourceA, sourceB, sourceC)
	p.run(p.a)
	third := p.head()
	p.installPacket(first, p.git(nil, "cat-file", "blob", third+":packet"))
	p.reject()
	p.check(p.b, false, sourceA)
	p.git(nil, "update-ref", writerRef, third)
	for range 2 {
		p.run(p.b)
		p.check(p.b, false, sourceA, sourceB, sourceC)
	}
	p.git(nil, "update-ref", "-d", writerRef)
	p.reject()
	p.check(p.b, false, sourceA, sourceB, sourceC)
}

// SPEC:sync/history/conflict
func TestConflictingVersions(t *testing.T) {
	p := newPair(t)
	other := strings.Replace(sourceA, "apricot", "pear", 1)
	p.write(p.a, sourceA)
	p.write(p.b, other)
	for range 2 {
		p.run(p.a)
		p.run(p.b)
	}
	for _, dir := range []string{p.a, p.b} {
		p.check(dir, true, sourceA, other)
	}
}

func TestConflictExportAndNoOp(t *testing.T) {
	p := newPair(t)
	variant := strings.Replace(sourceA, "apricot", "pear", 1)
	p.write(p.a, sourceA, variant, sourceA)
	st := p.run(p.a)
	if st.Sent != 2 || st.Conflicts != 1 {
		t.Fatal(st)
	}
	before := readTestFile(t, filepath.Join(p.a, "state.json"))
	p.write(p.a, sourceA)
	st = p.run(p.a)
	if st.Sent != 0 || st.Total != 2 || !bytes.Equal(before, readTestFile(t, filepath.Join(p.a, "state.json"))) {
		t.Fatal("source removal altered history")
	}
	p.run(p.b)
	for _, dir := range []string{p.a, p.b} {
		var archived map[string][]json.RawMessage
		requireOK(t, readJSON(dir, "conflicts.json", &archived))
		if len(archived["marker-alpha"]) != 2 {
			t.Fatal("missing conflict archive")
		}
		got, err := search(dir, "pear")
		requireOK(t, err)
		if len(got) != 2 || !got[0].Conflict || !got[1].Conflict {
			t.Fatal("hidden conflict")
		}
	}
}

func TestNewMemoryDefaults(t *testing.T) {
	dir := t.TempDir()
	requireOK(t, initialize(dir))
	path := filepath.Join(dir, "memory.json")
	var m map[string]bool
	requireOK(t, json.Unmarshal(readTestFile(t, path), &m))
	if !m["enabled"] || m["automatic"] || m["enrich"] || m["collect"] {
		t.Fatal(m)
	}
	existing := []byte(`{"enabled":true,"automatic":true}`)
	requireOK(t, os.WriteFile(path, existing, 0600))
	requireOK(t, initialize(dir))
	if !bytes.Equal(readTestFile(t, path), existing) {
		t.Fatal("overwrote the memory configuration")
	}
}
