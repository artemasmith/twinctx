//go:build sqlite_fts5

package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"syscall"
	"time"
)

var personalID = regexp.MustCompile(`^dialog-[0-9]{19}-[a-f0-9]{32}$`)

// Permission travels with the original local write. Later changes to the
// provider configuration cannot opt old conversations into enrichment.
func captureLocal(dir, text string, enrich bool) error {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	id := fmt.Sprintf("dialog-%019d-%x", time.Now().UnixNano(), nonce)
	fields := map[string]string{"id": id, "text": text, "project_id": dialogProject}
	if enrich && canEnrich(dir) {
		fields["enrichment"] = "native-v1"
		fields["delivery_id"] = dialogID(id + "\x00" + text)
	}
	_, err := appendRecord(dir, fields)
	return err
}

func canEnrich(dir string) bool {
	mode, ok := memoryMode(dir)
	if !ok || !mode.Enabled || !mode.Automatic || !mode.Enrich {
		return false
	}
	cfg := configuredCommand(dir, true)
	return cfg.Native && cfg.Command != nil
}

// The journal is append-only. The checkpoint belongs to this device and is
// never replicated. Losing it replays the same idempotency keys at Honcho.
type deliveryCursor struct {
	Inode  uint64
	Offset int64
}

func (c deliveryCursor) save(dir string) error {
	f, err := os.CreateTemp(dir, ".delivery-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(c); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), filepath.Join(dir, "cursor"))
}

func deliverLocal(dir string) error {
	if !canEnrich(dir) {
		return nil
	}
	work, err := dialogDir(dir, "local-delivery")
	if err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(work, "lock"), os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); errors.Is(err, syscall.EWOULDBLOCK) {
		return nil
	}
	if err != nil {
		return err
	}

	// Take only the length under the writer lock. Network latency must never
	// block an append, and the current batch must end at a committed boundary.
	f, err := os.OpenFile(filepath.Join(dir, "outbox.jsonl"), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH); err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_UN); err != nil {
		return err
	}
	stat := info.Sys().(*syscall.Stat_t)
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || stat.Uid != uint32(os.Geteuid()) || stat.Nlink != 1 {
		return errors.New("unsafe local outbox")
	}
	var cursor deliveryCursor
	data, err := readVaultFile(filepath.Join(work, "cursor"), true)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if json.Unmarshal(data, &cursor) != nil || cursor.Inode != stat.Ino || cursor.Offset < 0 || cursor.Offset > info.Size() {
		cursor = deliveryCursor{Inode: stat.Ino}
	}
	if cursor.Offset == info.Size() {
		return nil
	}

	// Inspect only locally appended rows. Received records in state.json and
	// the pre-migration queues are deliberately outside this delivery path.
	reader := bufio.NewReaderSize(io.NewSectionReader(f, cursor.Offset, info.Size()-cursor.Offset), 512<<10)
	start := cursor.Offset
	for cursor.Offset < info.Size() {
		line, err := reader.ReadSlice('\n')
		if err != nil {
			return errors.New("incomplete or oversized local record")
		}
		var row struct {
			ID, Text, Enrichment string
			Project              string `json:"project_id"`
			Delivery             string `json:"delivery_id"`
		}
		if err = json.Unmarshal(line, &row); err != nil {
			return errors.New("invalid local record")
		}
		if row.Project == dialogProject && row.Enrichment == "native-v1" {
			op, text := dialogText(row.Text, true)
			if !personalID.MatchString(row.ID) || op != "capture" || text != row.Text || row.Delivery != dialogID(row.ID+"\x00"+text) {
				return errors.New("invalid local delivery")
			}
			if !canEnrich(dir) {
				return nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			result := dialogCall(ctx, dir, "capture", text, row.Delivery, true)
			cancel()
			if result["saved"] != true {
				return errors.New("local enrichment pending")
			}
			cursor.Offset += int64(len(line))
			if err = cursor.save(work); err != nil {
				return err
			}
			start = cursor.Offset
			continue
		}
		cursor.Offset += int64(len(line))
	}
	if start != cursor.Offset {
		return cursor.save(work)
	}
	return nil
}
