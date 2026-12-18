// Command twinsync keeps a local, searchable union of append-only JSONL sources.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

type config struct {
	Device, Channel, Remote string
	Sources                 []string
	Peers                   map[string]string
}
type status struct {
	OK                               bool
	Sent, Received, Total, Conflicts int
	UTC, Stage                       string
}
type state struct {
	Heads   map[string]string
	Records map[string]json.RawMessage
}
type hit struct {
	Conflict bool
	Record   json.RawMessage
}
type fact struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

var deviceName = regexp.MustCompile("^[a-z0-9]+$")

func readJSON(dir, name string, v any) error {
	b, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

func atomicJSON(dir, name string, v any) error {
	f, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(v); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(f.Name(), filepath.Join(dir, name)); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func secret(dir, name string) ([]byte, error) {
	path := filepath.Join(dir, name)
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() != 32 {
		return nil, errors.New("missing or unsafe key file")
	}
	return os.ReadFile(path)
}

func initialize(dir string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	path := filepath.Join(dir, "seed")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err == nil {
		b := make([]byte, 32)
		if _, err = rand.Read(b); err == nil {
			_, err = f.Write(b)
		}
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		// New installations own their writes. Personal capture and external
		// processing require separate opt-ins. Never overwrite an upgrade.
		settings, openErr := os.OpenFile(filepath.Join(dir, "memory.json"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if openErr == nil {
			_, writeErr := settings.WriteString("{\"enabled\":true}\n")
			closeErr := settings.Close()
			if writeErr != nil {
				return writeErr
			}
			if closeErr != nil {
				return closeErr
			}
		} else if !os.IsExist(openErr) {
			return openErr
		}
	} else if !os.IsExist(err) {
		return err
	}
	seed, err := secret(dir, "seed")
	if err != nil {
		return err
	}
	pub := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
	fmt.Println(base64.StdEncoding.EncodeToString(pub))
	return nil
}

func load(dir string) (state, error) {
	var s state
	err := readJSON(dir, "state.json", &s)
	if os.IsNotExist(err) {
		return state{map[string]string{}, map[string]json.RawMessage{}}, nil
	}
	if err != nil || s.Heads == nil || s.Records == nil {
		return state{}, errors.New("invalid local state")
	}
	for hash, raw := range s.Records {
		if fmt.Sprintf("%x", sha256.Sum256(raw)) != hash {
			return state{}, errors.New("local record checksum mismatch")
		}
	}
	return s, nil
}

// Preserve arbitrary fields and exact JSON numbers, including integers beyond 2^53.
func (s *state) add(raw []byte) (json.RawMessage, error) {
	var fields map[string]any
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if !utf8.Valid(raw) || d.Decode(&fields) != nil || d.Decode(new(any)) != io.EOF {
		return nil, errors.New("invalid JSONL")
	}
	id, _ := fields["id"].(string)
	if _, ok := fields["text"].(string); !ok || id == "" {
		return nil, errors.New("invalid memory record")
	}
	b, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(b))
	if _, known := s.Records[hash]; known {
		return nil, nil
	}
	s.Records[hash] = b
	return b, nil
}

func (s *state) ingest(path string, pending *[]json.RawMessage) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewScanner(f)
	r.Buffer(nil, 8<<20)
	for r.Scan() {
		if len(bytes.TrimSpace(r.Bytes())) == 0 {
			continue
		}
		b, err := s.add(r.Bytes())
		if err != nil {
			return err
		}
		if b != nil {
			*pending = append(*pending, b)
		}
	}
	return r.Err()
}

func (s *state) counts() map[string]int {
	counts := map[string]int{}
	for _, b := range s.Records {
		var f fact
		if json.Unmarshal(b, &f) == nil {
			counts[f.ID]++
		}
	}
	return counts
}

func search(dir, query string) ([]hit, error) {
	s, err := load(dir)
	if err != nil {
		return nil, err
	}
	counts := s.counts()
	matches := map[string]bool{}
	for _, b := range s.Records {
		var f fact
		if err := json.Unmarshal(b, &f); err != nil {
			return nil, err
		}
		if strings.Contains(strings.ToLower(f.Text), strings.ToLower(query)) || f.ID == query {
			matches[f.ID] = true
		}
	}
	out := []hit{}
	for _, b := range s.Records {
		var f fact
		if err := json.Unmarshal(b, &f); err != nil {
			return nil, err
		}
		if matches[f.ID] {
			out = append(out, hit{counts[f.ID] > 1, b})
		}
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Record, out[j].Record) < 0 })
	return out, nil
}

func syncOnce(dir string) (result status, err error) {
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return status{Stage: "lock"}, err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return status{Stage: "busy"}, err
	}
	defer func() {
		result.UTC = time.Now().UTC().Format(time.RFC3339)
		result.OK = err == nil
		if e := atomicJSON(dir, "status.json", result); e != nil && err == nil {
			result.OK = false
			result.Stage = "status"
			err = e
		}
	}()
	result.Stage = "config"
	info, statErr := os.Lstat(dir)
	if statErr != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return result, errors.New("insecure state directory")
	}
	var c config
	if err = readJSON(dir, "config.json", &c); err != nil {
		return
	}
	if !deviceName.MatchString(c.Device) || c.Channel == "" || c.Remote == "" {
		return result, errors.New("invalid configuration")
	}
	key, err := secret(dir, "key")
	if err != nil {
		return
	}
	seed, err := secret(dir, "seed")
	if err != nil {
		return
	}
	signer := ed25519.NewKeyFromSeed(seed)
	trusted := map[string]ed25519.PublicKey{}
	for name, v := range c.Peers {
		pub, e := base64.StdEncoding.DecodeString(v)
		if e != nil || len(pub) != ed25519.PublicKeySize || !deviceName.MatchString(name) {
			return result, errors.New("invalid peer")
		}
		trusted[name] = pub
	}
	if !trusted[c.Device].Equal(signer.Public()) {
		return result, errors.New("wrong signing identity")
	}
	result.Stage = "state"
	s, err := load(dir)
	if err != nil {
		return
	}
	result.Stage = "fetch"
	heads, err := fetch(dir, c, maps.Clone(s.Heads), func(device, parent string, blob []byte) error {
		pub, ok := trusted[device]
		if !ok {
			return errors.New("unknown device")
		}
		batch, e := unseal(key, pub, c.Channel, device, parent, blob)
		if e != nil {
			return e
		}
		for _, raw := range batch {
			b, e := s.add(raw)
			if e != nil {
				return e
			}
			if b != nil {
				result.Received++
			}
		}
		return nil
	})
	if err != nil {
		return
	}
	originalHeads := s.Heads
	s.Heads = heads
	result.Stage = "source"
	var pending []json.RawMessage
	for _, src := range c.Sources {
		if err = s.ingest(src, &pending); err != nil {
			return
		}
	}
	for len(pending) > 0 {
		// Stay well below the wire limit, even for incompressible input.
		n, size := 0, 0
		for n < len(pending) && size+len(pending[n])+1 <= 10<<20 {
			size += len(pending[n]) + 1
			n++
		}
		if n == 0 {
			return result, errors.New("record too large")
		}
		result.Stage = "seal"
		parent := heads[c.Device]
		blob, e := seal(key, signer, c.Channel, c.Device, parent, pending[:n])
		if e != nil {
			return result, e
		}
		result.Stage = "publish"
		next, e := publish(dir, c, parent, blob)
		if e != nil {
			return result, e
		}
		heads[c.Device] = next
		result.Sent += n
		pending = pending[n:]
	}
	result.Stage = "commit"
	result.Total = len(s.Records)
	counts := s.counts()
	for _, n := range counts {
		if n > 1 {
			result.Conflicts++
		}
	}
	_, missing := os.Stat(filepath.Join(dir, "conflicts.json"))
	if !maps.Equal(originalHeads, heads) || missing != nil {
		// This is a derived export, never an input to either writer. Rebuild on
		// every checkpoint change and before advertising success to the caller.
		if err = atomicJSON(dir, "state.json", s); err != nil {
			return
		}
	}
	conflicts := make(map[string][]json.RawMessage)
	if result.Conflicts > 0 {
		for _, raw := range s.Records {
			var f fact
			if err = json.Unmarshal(raw, &f); err != nil {
				return
			}
			if counts[f.ID] > 1 {
				conflicts[f.ID] = append(conflicts[f.ID], raw)
			}
		}
		for _, versions := range conflicts {
			sort.Slice(versions, func(i, j int) bool { return bytes.Compare(versions[i], versions[j]) < 0 })
		}
	}
	if err = atomicJSON(dir, "conflicts.json", conflicts); err != nil {
		return
	}
	result.Stage = "ready"
	return
}

func main() {
	dir := flag.String("dir", "", "private state directory")
	flag.Parse()
	if *dir == "" {
		flag.Usage()
		os.Exit(2)
	}
	var err error
	var out any
	switch flag.Arg(0) {
	case "init":
		err = initialize(*dir)
	case "sync":
		out, err = syncOnce(*dir)
		// The independent watchdog creates the checkpoint. Standalone replicas
		// without it keep working and never start an unsolicited notifier.
		if info, e := os.Lstat(filepath.Join(*dir, "health.json")); e == nil && info.Mode().IsRegular() {
			exe, e := os.Executable()
			if e == nil {
				ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
				check := exec.CommandContext(ctx, filepath.Join(filepath.Dir(exe), "twinctx-mcp"), "-dir", *dir, "-maintenance", "check")
				check.Stderr = os.Stderr
				e = check.Run()
				cancel()
			}
			if e != nil {
				fmt.Fprintln(os.Stderr, "TwinCtx: health check unavailable")
			}
		}
	case "status":
		var s status
		err = readJSON(*dir, "status.json", &s)
		out = s
		if !s.OK && err == nil {
			err = errors.New("last sync failed")
		}
	case "search":
		if flag.NArg() != 2 {
			os.Exit(2)
		}
		out, err = search(*dir, flag.Arg(1))
	default:
		fmt.Fprintln(os.Stderr, "use init, sync, status or search")
		os.Exit(2)
	}
	if out != nil {
		if e := json.NewEncoder(os.Stdout).Encode(out); e != nil {
			os.Exit(1)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "twinsync: failed", flag.Arg(0))
		os.Exit(1)
	}
}
