package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"dkv/internal/hlc"
)

const (
	snapMagic   = "DKV1"
	snapVersion = uint32(2) // v2 adds a 1-byte Deleted flag per entry
	snapHeader  = 44
	snapFooter  = 4
)

// Snapshot is the whole key space at a point in time (LSN and HLC).
type Snapshot struct {
	LSN     uint64
	HLC     hlc.Timestamp
	Entries map[string]Entry
}

// SnapshotManager stores snapshot files in one directory.
type SnapshotManager struct {
	dir  string
	keep int
}

// NewSnapshotManager keeps the newest keep snapshots in dir.
func NewSnapshotManager(dir string, keep int) *SnapshotManager {
	return &SnapshotManager{dir: dir, keep: keep}
}

// Write serializes entries into snapshot-<lsn>.snap atomically: write a .tmp
// file, fsync it, rename it into place, then prune old snapshots.
func (m *SnapshotManager) Write(lsn uint64, ts hlc.Timestamp, entries map[string]Entry) error {
	if err := os.MkdirAll(m.dir, 0o755); err != nil {
		return err
	}
	keys := make([]string, 0, len(entries))
	for k := range entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var buf bytes.Buffer
	hdr := make([]byte, snapHeader)
	copy(hdr[0:4], snapMagic)
	binary.BigEndian.PutUint32(hdr[4:8], snapVersion)
	binary.BigEndian.PutUint64(hdr[8:16], lsn)
	putHLC(hdr[16:32], ts)
	binary.BigEndian.PutUint64(hdr[32:40], uint64(len(keys)))
	buf.Write(hdr)
	var lb [4]byte
	for _, k := range keys {
		e := entries[k]
		binary.BigEndian.PutUint32(lb[:], uint32(len(k)))
		buf.Write(lb[:])
		buf.WriteString(k)
		binary.BigEndian.PutUint32(lb[:], uint32(len(e.Value)))
		buf.Write(lb[:])
		buf.Write(e.Value)
		var hb [16]byte
		putHLC(hb[:], e.HLC)
		buf.Write(hb[:])
		if e.Deleted {
			buf.WriteByte(1)
		} else {
			buf.WriteByte(0)
		}
	}
	var fb [4]byte
	binary.BigEndian.PutUint32(fb[:], crc32.ChecksumIEEE(buf.Bytes()))
	buf.Write(fb[:])

	tmp := filepath.Join(m.dir, fmt.Sprintf("snapshot-%020d.tmp", lsn))
	final := filepath.Join(m.dir, fmt.Sprintf("snapshot-%020d.snap", lsn))
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, final); err != nil {
		return err
	}
	syncDir(m.dir)
	m.prune()
	return nil
}

// LoadLatest returns the newest snapshot, or nil when none exists. A corrupt
// newest snapshot is an error (fail loud rather than silently drop writes).
func (m *SnapshotManager) LoadLatest() (*Snapshot, error) {
	files, err := m.snapFiles()
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, nil
	}
	return readSnapshot(files[len(files)-1])
}

func (m *SnapshotManager) snapFiles() ([]string, error) {
	ents, err := os.ReadDir(m.dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []string
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), "snapshot-") && strings.HasSuffix(e.Name(), ".snap") {
			out = append(out, filepath.Join(m.dir, e.Name()))
		}
	}
	sort.Strings(out)
	return out, nil
}

func (m *SnapshotManager) prune() {
	files, err := m.snapFiles()
	if err != nil {
		return
	}
	for len(files) > m.keep {
		os.Remove(files[0])
		files = files[1:]
	}
}

func readSnapshot(path string) (*Snapshot, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(raw) < snapHeader+snapFooter {
		return nil, errors.New("snapshot too short")
	}
	body := raw[:len(raw)-snapFooter]
	want := binary.BigEndian.Uint32(raw[len(raw)-snapFooter:])
	if crc32.ChecksumIEEE(body) != want {
		return nil, errors.New("snapshot CRC mismatch")
	}
	if string(body[0:4]) != snapMagic {
		return nil, errors.New("bad snapshot magic")
	}
	if v := binary.BigEndian.Uint32(body[4:8]); v != snapVersion {
		return nil, fmt.Errorf("unsupported snapshot version %d", v)
	}
	snap := &Snapshot{
		LSN:     binary.BigEndian.Uint64(body[8:16]),
		HLC:     getHLC(body[16:32]),
		Entries: make(map[string]Entry),
	}
	count := binary.BigEndian.Uint64(body[32:40])
	r := bytes.NewReader(body[snapHeader:])
	for i := uint64(0); i < count; i++ {
		k, err := readBlob(r)
		if err != nil {
			return nil, err
		}
		v, err := readBlob(r)
		if err != nil {
			return nil, err
		}
		var hb [16]byte
		if _, err := io.ReadFull(r, hb[:]); err != nil {
			return nil, err
		}
		flag, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		snap.Entries[string(k)] = Entry{Value: v, HLC: getHLC(hb[:]), Deleted: flag == 1}
	}
	if r.Len() != 0 {
		return nil, errors.New("trailing bytes in snapshot")
	}
	return snap, nil
}

func readBlob(r *bytes.Reader) ([]byte, error) {
	var lb [4]byte
	if _, err := io.ReadFull(r, lb[:]); err != nil {
		return nil, err
	}
	b := make([]byte, binary.BigEndian.Uint32(lb[:]))
	if _, err := io.ReadFull(r, b); err != nil {
		return nil, err
	}
	return b, nil
}

func putHLC(b []byte, t hlc.Timestamp) {
	binary.BigEndian.PutUint64(b[0:8], uint64(t.Wall))
	binary.BigEndian.PutUint32(b[8:12], t.Logical)
	binary.BigEndian.PutUint16(b[12:14], t.NodeID)
}

func getHLC(b []byte) hlc.Timestamp {
	return hlc.Timestamp{
		Wall:    int64(binary.BigEndian.Uint64(b[0:8])),
		Logical: binary.BigEndian.Uint32(b[8:12]),
		NodeID:  binary.BigEndian.Uint16(b[12:14]),
	}
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync() // best effort: some filesystems reject fsync on a directory
		d.Close()
	}
}
