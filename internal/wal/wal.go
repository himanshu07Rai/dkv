// Package wal is a CRC-protected write-ahead log. Each record is framed as
//
//	[4-byte length][4-byte CRC32][gob payload]
//
// and fsynced before Append returns.
package wal

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"dkv/internal/hlc"
)

const (
	headerSize    = 8
	maxRecordSize = 1 << 20 // 1 MiB cap per record
)

// Record is one durable write. LSN is assigned monotonically by the WAL.
type Record struct {
	LSN     uint64
	Key     string
	Value   []byte
	HLC     hlc.Timestamp
	Deleted bool
}

// WAL is an append-only log file.
type WAL struct {
	mu   sync.Mutex
	path string
	f    *os.File
	lsn  uint64
}

// Open opens or creates the log at path and returns every complete, CRC-valid
// record in order. baseLSN is the snapshot LSN: new records never reuse it or
// anything below it. A torn trailing record (crash mid-append) is truncated
// away; corruption before the tail is an error.
func Open(path string, baseLSN uint64) (*WAL, []Record, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, nil, err
	}
	records, good, err := readAll(f)
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	if err := f.Truncate(good); err != nil {
		f.Close()
		return nil, nil, err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		f.Close()
		return nil, nil, err
	}
	w := &WAL{path: path, f: f, lsn: baseLSN}
	if n := len(records); n > 0 && records[n-1].LSN > w.lsn {
		w.lsn = records[n-1].LSN
	}
	return w, records, nil
}

// Append writes one record, fsyncs the file, and returns its LSN.
func (w *WAL) Append(key string, value []byte, ts hlc.Timestamp) (uint64, error) {
	return w.AppendRecord(key, value, ts, false)
}

// AppendRecord writes one record with an explicit tombstone flag.
func (w *WAL) AppendRecord(key string, value []byte, ts hlc.Timestamp, deleted bool) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	rec := Record{LSN: w.lsn + 1, Key: key, Value: value, HLC: ts, Deleted: deleted}
	body, err := encode(rec)
	if err != nil {
		return 0, err
	}
	if err := writeFrame(w.f, body); err != nil {
		return 0, err
	}
	if err := w.f.Sync(); err != nil {
		return 0, err
	}
	w.lsn = rec.LSN
	return rec.LSN, nil
}

// LSN returns the highest LSN appended so far (including the base).
func (w *WAL) LSN() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lsn
}

// TruncateBefore atomically rewrites the log keeping only records with
// LSN > cutoff. The in-memory LSN counter is untouched.
func (w *WAL) TruncateBefore(cutoff uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	recs, _, err := readAll(w.f)
	if err != nil {
		return err
	}
	tmp := w.path + ".tmp"
	tf, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	for _, r := range recs {
		if r.LSN <= cutoff {
			continue
		}
		body, err := encode(r)
		if err != nil {
			tf.Close()
			return err
		}
		if err := writeFrame(tf, body); err != nil {
			tf.Close()
			return err
		}
	}
	if err := tf.Sync(); err != nil {
		tf.Close()
		return err
	}
	if err := tf.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, w.path); err != nil {
		return err
	}
	syncDir(filepath.Dir(w.path))
	nf, err := os.OpenFile(w.path, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if _, err := nf.Seek(0, io.SeekEnd); err != nil {
		nf.Close()
		return err
	}
	w.f.Close()
	w.f = nf
	return nil
}

// Close closes the log file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Close()
}

func encode(r Record) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(r); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeFrame(w io.Writer, body []byte) error {
	frame := make([]byte, headerSize+len(body))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(body)))
	binary.BigEndian.PutUint32(frame[4:8], crc32.ChecksumIEEE(body))
	copy(frame[headerSize:], body)
	_, err := w.Write(frame)
	return err
}

func readAll(f *os.File) ([]Record, int64, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, 0, err
	}
	var records []Record
	var good int64
	hdr := make([]byte, headerSize)
	for {
		_, err := io.ReadFull(f, hdr)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return records, good, nil // clean end or torn header
		}
		if err != nil {
			return nil, 0, err
		}
		n := binary.BigEndian.Uint32(hdr[0:4])
		want := binary.BigEndian.Uint32(hdr[4:8])
		if n == 0 || n > maxRecordSize {
			return nil, 0, fmt.Errorf("wal: record length %d invalid at offset %d", n, good)
		}
		body := make([]byte, n)
		if _, err := io.ReadFull(f, body); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return records, good, nil // torn body
			}
			return nil, 0, err
		}
		end := good + headerSize + int64(n)
		if crc32.ChecksumIEEE(body) != want {
			if fi, err := f.Stat(); err == nil && end >= fi.Size() {
				return records, good, nil // bad CRC on the final record: torn write
			}
			return nil, 0, fmt.Errorf("wal: CRC mismatch at offset %d", good)
		}
		var r Record
		if err := gob.NewDecoder(bytes.NewReader(body)).Decode(&r); err != nil {
			return nil, 0, fmt.Errorf("wal: decode at offset %d: %w", good, err)
		}
		records = append(records, r)
		good = end
	}
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync() // best effort: some filesystems reject fsync on a directory
		d.Close()
	}
}
