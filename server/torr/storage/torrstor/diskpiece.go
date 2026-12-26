package torrstor

import (
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"server/log"
)

const pieceFileIdleTimeout = 15 * time.Second

// Bound the handles kept between calls, including unfinished pieces left
// behind after a seek. When full, fall back to one open per operation.
var retainedPieceFiles = make(chan struct{}, 64)

// DiskPiece exists from the first successful open until eviction or cache close.
type DiskPiece struct {
	name string
	file *retainedPieceFile
}

type retainedPieceFile struct {
	*os.File
	timer    *time.Timer
	nsec     int32 // Fraction of Piece.Accessed, which stores whole seconds.
	writable bool
}

// A restored piece can be evicted before its first open.
func (p *Piece) diskPathLocked() string {
	if p.dPiece != nil {
		return p.dPiece.name
	}
	return filepath.Join(p.cache.diskDir, strconv.Itoa(p.Id))
}

// Only visit existing files with canonical decimal piece names.
func (c *Cache) forEachDiskPiece(visit func(*Piece, os.DirEntry)) {
	if c.diskDir == "" {
		return
	}
	entries, err := os.ReadDir(c.diskDir)
	if err != nil {
		log.TLogln("Error reading cache dir:", err)
		return
	}
	pieces := c.getPieces()
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		id, err := strconv.Atoi(entry.Name())
		if err != nil || strconv.Itoa(id) != entry.Name() {
			continue
		}
		if p := pieces[id]; p != nil {
			visit(p, entry)
		}
	}
}

// Called with diskMu held. Reads during download and hash verification can
// use the writer. Reading a missing piece must never create a file.
func (p *Piece) openDiskLocked(write bool) (*os.File, error) {
	if p.cache.isClosed.Load() {
		return nil, os.ErrClosed
	}
	if d := p.dPiece; d != nil && d.file != nil {
		if !write || d.file.writable {
			return d.file.File, nil
		}
		d.closeLocked()
	}
	flags := os.O_RDONLY
	if write {
		flags = os.O_RDWR | os.O_CREATE
	}
	name := p.diskPathLocked()
	f, err := os.OpenFile(name, flags, 0o666)
	if err != nil {
		return nil, err
	}
	if p.dPiece == nil {
		p.dPiece = &DiskPiece{name: name}
	}
	select {
	case retainedPieceFiles <- struct{}{}:
		held := &retainedPieceFile{File: f, writable: write}
		p.dPiece.file = held
		held.timer = time.AfterFunc(pieceFileIdleTimeout, func() { p.closeIfIdle(held) })
	default:
	}
	return f, nil
}

func (p *Piece) touchDiskLocked() {
	now := time.Now()
	p.Accessed = now.Unix()
	if f := p.dPiece.file; f != nil {
		f.nsec = int32(now.Nanosecond())
	}
}

func (p *Piece) closeIfIdle(held *retainedPieceFile) {
	p.diskMu.Lock()
	defer p.diskMu.Unlock()
	// Stop cannot cancel a callback already waiting for diskMu.
	if p.dPiece == nil || p.dPiece.file != held {
		return
	}
	last := time.Unix(p.Accessed, int64(held.nsec))
	if idle := time.Since(last); idle < pieceFileIdleTimeout {
		held.timer.Reset(pieceFileIdleTimeout - max(idle, 0))
		return
	}
	p.dPiece.closeLocked()
}

func (d *DiskPiece) closeLocked() {
	if d != nil && d.file != nil {
		d.file.timer.Stop()
		if err := d.file.Close(); err != nil {
			log.TLogln("Error closing piece:", err)
		}
		d.file = nil
		<-retainedPieceFiles
	}
}

func (p *Piece) closeDisk() {
	p.diskMu.Lock()
	defer p.diskMu.Unlock()
	p.dPiece.closeLocked()
	p.dPiece = nil
}

func (p *Piece) writeDiskAt(b []byte, off int64) (n int, err error) {
	p.diskMu.Lock()
	defer p.diskMu.Unlock()

	ff, err := p.openDiskLocked(true)
	if err != nil {
		log.TLogln("Error open file:", err)
		return 0, err
	}
	n, err = ff.WriteAt(b, off)
	if p.dPiece.file == nil {
		ff.Close()
	} else if err != nil {
		p.dPiece.closeLocked()
	}

	p.Size += int64(n)
	if p.Size > p.cache.pieceLength {
		p.Size = p.cache.pieceLength
	}
	p.touchDiskLocked()
	return
}

func (p *Piece) readDiskAt(b []byte, off int64) (n int, err error) {
	p.diskMu.Lock()
	defer p.diskMu.Unlock()

	ff, err := p.openDiskLocked(false)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, io.EOF
		}
		log.TLogln("Error open file:", err)
		return 0, err
	}

	n, err = ff.ReadAt(b, off)
	end := int64(len(b))+off >= p.Size
	if p.dPiece.file == nil {
		ff.Close()
	} else if err != nil || (end && !p.dPiece.file.writable) {
		p.dPiece.closeLocked()
	}

	p.touchDiskLocked()
	if end {
		go p.cache.cleanPieces()
	}
	return n, err
}

func (p *Piece) releaseDisk() {
	p.diskMu.Lock()
	defer p.diskMu.Unlock()

	p.dPiece.closeLocked()
	os.Remove(p.diskPathLocked())
	p.dPiece = nil
	p.Size = 0
	p.Complete = false
}
