//go:build sqlite_fts5

package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"syscall"
	"time"
)

func dialogID(text string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(text)))
}

func dialogDir(dir, name string) (string, error) {
	path := filepath.Join(dir, name)
	if err := os.Mkdir(path, 0700); err != nil && !os.IsExist(err) {
		return "", err
	}
	if !privateDir(path) {
		return "", errors.New("unsafe dialog directory")
	}
	return path, nil
}

func dialogPrefix(native bool) string {
	if native {
		return "native-"
	}
	return "dialog-"
}

const nonceSize = 16

// Put a complete file into the queue atomically, without replacing an
// existing delivery. Enqueuing never waits on the network worker's lock.
func queueDialog(dir, text string, native bool) error {
	if cfg := configuredCommand(dir, true); cfg.Command == nil || cfg.Native != native {
		return nil
	}
	pending, err := dialogDir(dir, dialogPrefix(native)+"pending")
	if err != nil {
		return err
	}
	sent, err := dialogDir(dir, dialogPrefix(native)+"sent")
	if err != nil {
		return err
	}
	// The delivery is idempotent, not the text. A later return to a former
	// preference must still reach Honcho (A → B → A).
	if native {
		var nonce [nonceSize]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return err
		}
		text = string(nonce[:]) + text
	}
	id := dialogID(text)
	if _, err = os.Lstat(filepath.Join(sent, id)); !os.IsNotExist(err) {
		return err
	}
	f, err := os.CreateTemp(pending, ".writing-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.WriteString(text); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Link(f.Name(), filepath.Join(pending, id)); os.IsExist(err) {
		return nil
	}
	return err
}

func flushDialog(dir string) error {
	cfg := configuredCommand(dir, true)
	native := cfg.Native
	if cfg.Command == nil {
		return nil
	}
	pending := filepath.Join(dir, dialogPrefix(native)+"pending")
	if _, err := os.Lstat(pending); os.IsNotExist(err) {
		return nil
	}
	if !privateDir(pending) {
		return errors.New("unsafe dialog queue")
	}
	sent, err := dialogDir(dir, dialogPrefix(native)+"sent")
	if err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(pending, ".lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return nil
	}
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(pending)
	if err != nil {
		return err
	}
	var batch []os.FileInfo
	for _, entry := range entries {
		if len(entry.Name()) != sha256.Size*2 || !entry.Type().IsRegular() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		batch = append(batch, info)
	}
	sort.SliceStable(batch, func(i, j int) bool { return batch[i].ModTime().Before(batch[j].ModTime()) })
	for _, item := range batch {
		if cfg := configuredCommand(dir, true); cfg.Command == nil || cfg.Native != native {
			return nil
		}
		id := item.Name()
		path, receipt := filepath.Join(pending, id), filepath.Join(sent, id)
		// A previous worker may have stopped after writing the receipt.
		if _, err := os.Lstat(receipt); os.IsNotExist(err) {
			if item.Size() > 1600+nonceSize || item.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
				return errors.New("invalid dialog file")
			}
			raw, err := readVaultFile(path, true)
			if err != nil {
				return err
			}
			if dialogID(string(raw)) != id {
				return errors.New("dialog checksum mismatch")
			}
			if native {
				if len(raw) <= nonceSize {
					return errors.New("missing native payload")
				}
				raw = raw[nonceSize:]
				if op, text := dialogText(string(raw), true); op != "capture" || text != string(raw) {
					return errors.New("native payload rejected")
				}
			} else if len(raw) > 1600 {
				return errors.New("invalid dialog file")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			result := dialogCall(ctx, dir, "capture", string(raw), id, native)
			cancel()
			if result["saved"] != true {
				return errors.New("dialog delivery pending")
			}
			marker, err := os.OpenFile(receipt, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if err != nil {
				return err
			}
			if err = marker.Close(); err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
		if err = os.Remove(path); err != nil {
			return err
		}
	}
	return nil
}
