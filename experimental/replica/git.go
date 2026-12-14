package replica

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

// A dedicated, trusted local bare repository. Plaintext synthetic data only.
type bareRepo string

func (r bareRepo) git(input []byte, args ...string) ([]byte, error) {
	cmd := exec.Command("git", append([]string{"--git-dir=" + string(r), "-c", "core.hooksPath=" + os.DevNull}, args...)...)
	// Do not inherit a caller's worktree, object database or remote settings.
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull,
		"GIT_ALLOW_PROTOCOL=", "GIT_NO_LAZY_FETCH=1", "GIT_NO_REPLACE_OBJECTS=1",
		"GIT_AUTHOR_NAME=TwinCtx", "GIT_AUTHOR_EMAIL=replica@example.invalid",
		"GIT_COMMITTER_NAME=TwinCtx", "GIT_COMMITTER_EMAIL=replica@example.invalid",
	}
	cmd.Stdin = bytes.NewReader(input)
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git %s: %w", args[0], err)
	}
	return bytes.TrimSpace(out), nil
}

// Capture object IDs once so a concurrent publication cannot change a read.
func snapshot(dir string) (bareRepo, map[string]string, error) {
	path, err := filepath.Abs(dir)
	if err != nil {
		return "", nil, err
	}
	repo := bareRepo(path)
	bare, err := repo.git(nil, "rev-parse", "--is-bare-repository")
	if err != nil {
		return "", nil, err
	}
	if string(bare) != "true" {
		return "", nil, errors.New("expected bare repository")
	}
	rows, err := repo.git(nil, "for-each-ref", "--format=%(objectname) %(refname:strip=2)", "refs/heads/")
	if err != nil {
		return "", nil, err
	}
	heads := make(map[string]string)
	for _, line := range strings.Split(string(rows), "\n") {
		if line == "" {
			continue
		}
		oid, device, ok := strings.Cut(line, " ")
		if !ok || !validDevice(device) {
			return "", nil, errors.New("invalid device branch")
		}
		heads[device] = oid
	}
	return repo, heads, nil
}

func (r bareRepo) history(device, oid string) ([]Event, error) {
	data, err := r.git(nil, "cat-file", "blob", oid+":events.json")
	if err != nil {
		return nil, err
	}
	var events []Event
	if err := json.Unmarshal(data, &events); err != nil {
		return nil, err
	}
	if events == nil {
		return nil, errors.New("expected event array")
	}
	for i, event := range events {
		if event.Device != device || event.Seq != int64(i+1) {
			return nil, fmt.Errorf("invalid device or sequence in branch %s at %d", device, i+1)
		}
	}
	return events, nil
}

// Publish appends a snapshot only if it extends the exact previous history.
func (s *Store) Publish(dir string) error {
	repo, heads, err := snapshot(dir)
	if err != nil {
		return err
	}
	all, err := s.Events()
	if err != nil {
		return err
	}
	own := make([]Event, 0)
	for _, e := range all {
		if e.Device == s.device {
			own = append(own, e)
		}
	}
	slices.SortFunc(own, func(a, b Event) int { return cmp.Compare(a.Seq, b.Seq) })
	for i, e := range own {
		if e.Seq != int64(i+1) {
			return fmt.Errorf("gap in local history before %s", e.ID())
		}
	}
	previous := heads[s.device]
	args := []string{"commit-tree"}
	if previous != "" {
		prior, err := repo.history(s.device, previous)
		if err != nil {
			return err
		}
		if len(prior) > len(own) {
			return errors.New("refusing to truncate device history")
		}
		for i, a := range prior {
			b := own[i]
			if a.Project != b.Project || a.Object != b.Object || a.Day != b.Day || a.Text != b.Text || !slices.Equal(a.Parents, b.Parents) {
				return fmt.Errorf("divergent history at %s", a.ID())
			}
		}
		if len(prior) == len(own) {
			return nil
		}
		args = append(args, "-p", previous)
	}
	if len(own) == 0 {
		return nil
	}
	data, err := json.Marshal(own)
	if err != nil {
		return err
	}
	blob, err := repo.git(data, "hash-object", "-w", "--stdin")
	if err != nil {
		return err
	}
	tree, err := repo.git([]byte("100644 blob "+string(blob)+"\tevents.json\n"), "mktree")
	if err != nil {
		return err
	}
	commit, err := repo.git([]byte("Publish device history\n"), append(args, string(tree))...)
	if err != nil {
		return err
	}
	// An empty old value requires a missing ref. Never overwrite a racing writer.
	_, err = repo.git(nil, "update-ref", "refs/heads/"+s.device, string(commit), previous)
	return err
}

// Pull imports all branches in one transaction, including cross-device parents.
func (s *Store) Pull(dir string) error {
	repo, heads, err := snapshot(dir)
	if err != nil {
		return err
	}
	var batch []Event
	for device, oid := range heads {
		events, err := repo.history(device, oid)
		if err != nil {
			return err
		}
		batch = append(batch, events...)
	}
	return s.Apply(batch)
}
