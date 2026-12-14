package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const cacheRefs = "refs/remotes/peer/"

var (
	branchName = regexp.MustCompile("^[a-z0-9]+$")
	objectID   = regexp.MustCompile("^[a-f0-9]{40}$")
	errChain   = errors.New("untrusted or discontinuous history")
)

type transport struct {
	gitdir string
	env    []string
}

func connection(dir string, c config) (transport, error) {
	var t transport
	abs, err := filepath.Abs(dir)
	if err != nil {
		return t, err
	}
	if !branchName.MatchString(c.Device) || c.Peers[c.Device] == "" {
		return t, errChain
	}
	t.gitdir = filepath.Join(abs, "git")
	t.env = []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"),
		"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull,
		"GIT_NO_REPLACE_OBJECTS=1", "GIT_TERMINAL_PROMPT=0", "GIT_NO_LAZY_FETCH=1",
		"GIT_AUTHOR_NAME=Replica", "GIT_AUTHOR_EMAIL=replica@example.invalid",
		"GIT_COMMITTER_NAME=Replica", "GIT_COMMITTER_EMAIL=replica@example.invalid",
	}
	switch {
	case filepath.IsAbs(c.Remote):
		t.env = append(t.env, "GIT_ALLOW_PROTOCOL=file")
	case regexp.MustCompile(`^git@github[.]com:[A-Za-z0-9_-]+/[A-Za-z0-9_.-]+[.]git$`).MatchString(c.Remote):
		path := filepath.Join(abs, "deploy_key")
		st, err := os.Lstat(path)
		if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
			return t, errors.New("insecure or missing deploy key")
		}
		quoted := "'" + strings.ReplaceAll(path, "'", "'\\''") + "'"
		t.env = append(t.env, "GIT_ALLOW_PROTOCOL=ssh", "GIT_SSH_VARIANT=ssh",
			"GIT_SSH_COMMAND=ssh -F /dev/null -o BatchMode=yes -o IdentitiesOnly=yes -o IdentityAgent=none -o StrictHostKeyChecking=yes -o ConnectTimeout=12 -i "+quoted)
	default:
		return t, errors.New("unsupported remote")
	}
	return t, nil
}

// Limit stdout before allocating the whole object. Do not leak transport
// diagnostics, paths, names or packet bytes through the status stream.
func (t transport) run(input []byte, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", append([]string{"--git-dir=" + t.gitdir, "-c", "core.hooksPath=" + os.DevNull, "-c", "fetch.fsckObjects=true"}, args...)...)
	cmd.Env = t.env
	cmd.Stdin = bytes.NewReader(input)
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(out, maxWireBytes+1))
	if err != nil || len(data) > maxWireBytes {
		cancel()
		out.Close()
		cmd.Wait()
		return nil, errPacket
	}
	if err := cmd.Wait(); err != nil {
		return nil, fmt.Errorf("git %s: %w", args[0], err)
	}
	return data, nil
}

func (t transport) readPacket(commit string) ([]byte, error) {
	row, err := t.run(nil, "ls-tree", "-l", commit)
	if err != nil {
		return nil, err
	}
	fields := strings.Fields(string(row))
	if len(fields) != 5 || fields[0] != "100644" || fields[1] != "blob" || !objectID.MatchString(fields[2]) || fields[4] != "packet" {
		return nil, errPacket
	}
	size, err := strconv.Atoi(fields[3])
	if err != nil || size <= 0 || size > maxWireBytes {
		return nil, errPacket
	}
	return t.run(nil, "cat-file", "blob", fields[2])
}

// The remote tracking refs are expendable. Only the verified checkpoint in
// state.json authorizes skipping a prefix, including after an interrupted push.
func fetch(dir string, c config, heads map[string]string, consume func(device, parent string, blob []byte) error) (map[string]string, error) {
	t, err := connection(dir, c)
	if err != nil {
		return nil, err
	}
	if _, err = t.run(nil, "init", "--bare", "--quiet"); err != nil {
		return nil, err
	}
	if _, err = t.run(nil, "fetch", "--quiet", "--no-tags", "--no-recurse-submodules", "--prune", c.Remote, "+refs/heads/*:"+cacheRefs+"*"); err != nil {
		return nil, err
	}
	refs, err := t.run(nil, "for-each-ref", "--format=%(objectname) %(refname:strip=3)", cacheRefs)
	if err != nil {
		return nil, err
	}
	next := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSpace(string(refs)), "\n") {
		if line == "" {
			continue
		}
		id, device, ok := strings.Cut(line, " ")
		if !ok || !objectID.MatchString(id) || !branchName.MatchString(device) || c.Peers[device] == "" {
			return nil, errChain
		}
		next[device] = id
	}
	for device, old := range heads {
		if next[device] == "" || !objectID.MatchString(old) {
			return nil, errChain
		}
	}
	for device, tip := range next {
		prev := heads[device]
		if prev == tip {
			continue
		}
		span := tip
		if prev != "" {
			span = prev + ".." + tip
		}
		history, err := t.run(nil, "rev-list", "--reverse", "--parents", span)
		if err != nil {
			return nil, err
		}
		for _, line := range strings.Split(strings.TrimSpace(string(history)), "\n") {
			id, parent, _ := strings.Cut(line, " ")
			// Any merge, rollback or rewritten ancestor fails this equality.
			if !objectID.MatchString(id) || parent != prev {
				return nil, errChain
			}
			blob, err := t.readPacket(id)
			if err != nil {
				return nil, err
			}
			if err = consume(device, parent, blob); err != nil {
				return nil, err
			}
			prev = id
		}
		if prev != tip {
			return nil, errChain
		}
	}
	return next, nil
}

func publish(dir string, c config, parent string, blob []byte) (string, error) {
	t, err := connection(dir, c)
	if err != nil {
		return "", err
	}
	if len(blob) == 0 || len(blob) > maxWireBytes {
		return "", errPacket
	}
	if parent != "" && !objectID.MatchString(parent) {
		return "", errChain
	}
	obj, err := t.run(blob, "hash-object", "-w", "--stdin")
	if err != nil {
		return "", err
	}
	tree, err := t.run([]byte("100644 blob "+strings.TrimSpace(string(obj))+"\tpacket\n"), "mktree")
	if err != nil {
		return "", err
	}
	args := []string{"commit-tree", strings.TrimSpace(string(tree))}
	if parent != "" {
		args = append(args, "-p", parent)
	}
	commit, err := t.run([]byte("Sync\n"), args...)
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(commit))
	if !objectID.MatchString(id) {
		return "", errChain
	}
	if _, err = t.run(nil, "push", "--quiet", c.Remote, id+":refs/heads/"+c.Device); err != nil {
		return "", err
	}
	return id, nil
}
