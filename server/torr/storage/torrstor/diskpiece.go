package torrstor

import (
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"server/log"
)

const pieceFileIdleTimeout = 15 * time.Second

// Bound the handles kept between calls, including unfinished pieces left
// behind after a seek. When full, fall back to one open per operation.
var retainedPieceFiles = make(chan struct{}, 64)

type DiskPiece struct {
	piece *Piece
	name  string
	mu    sync.Mutex
	file  *retainedPieceFile
}

type retainedPieceFile struct {
	*os.File
	timer    *time.Timer
	nsec     int32 // Fraction of Piece.Accessed, which stores whole seconds.
	writable bool
}

func NewDiskPiece(p *Piece) *DiskPiece {
	return &DiskPiece{piece: p}
}

// Called with mu held. A restored piece can be evicted before its first open.
func (p *DiskPiece) pathLocked() string {
	if p.name != "" {
		return p.name
	}
	return filepath.Join(p.piece.cache.diskDir, strconv.Itoa(p.piece.Id))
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

// Called with mu held. Reads during download and hash verification can
// use the writer. Reading a missing piece must never create a file.
func (p *DiskPiece) open(write bool) (*os.File, error) {
	if p.piece.cache.isClosed.Load() {
		return nil, os.ErrClosed
	}
	if p.file != nil {
		if !write || p.file.writable {
			return p.file.File, nil
		}
		p.closeLocked()
	}
	flags := os.O_RDONLY
	if write {
		flags = os.O_RDWR | os.O_CREATE
	}
	name := p.pathLocked()
	f, err := os.OpenFile(name, flags, 0o666)
	if err != nil {
		return nil, err
	}
	p.name = name
	select {
	case retainedPieceFiles <- struct{}{}:
		held := &retainedPieceFile{File: f, writable: write}
		p.file = held
		held.timer = time.AfterFunc(pieceFileIdleTimeout, func() { p.closeIfIdle(held) })
	default:
	}
	return f, nil
}

func (p *DiskPiece) touchLocked() {
	now := time.Now()
	p.piece.Accessed = now.Unix()
	if p.file != nil {
		p.file.nsec = int32(now.Nanosecond())
	}
}

func (p *DiskPiece) closeIfIdle(held *retainedPieceFile) {
	p.mu.Lock()
	defer p.mu.Unlock()
	// Stop cannot cancel a callback already waiting for mu.
	if p.file != held {
		return
	}
	last := time.Unix(p.piece.Accessed, int64(held.nsec))
	if idle := time.Since(last); idle < pieceFileIdleTimeout {
		held.timer.Reset(pieceFileIdleTimeout - max(idle, 0))
		return
	}
	p.closeLocked()
}

func (p *DiskPiece) closeLocked() {
	if p.file != nil {
		p.file.timer.Stop()
		if err := p.file.Close(); err != nil {
			log.TLogln("Error closing piece:", err)
		}
		p.file = nil
		<-retainedPieceFiles
	}
}

func (p *DiskPiece) closeFile() {
	p.mu.Lock()
	p.closeLocked()
	p.mu.Unlock()
}

func (p *DiskPiece) WriteAt(b []byte, off int64) (n int, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	ff, err := p.open(true)
	if err != nil {
		log.TLogln("Error open file:", err)
		return 0, err
	}
	n, err = ff.WriteAt(b, off)
	if p.file == nil {
		ff.Close()
	} else if err != nil {
		p.closeLocked()
	}

	p.piece.Size += int64(n)
	if p.piece.Size > p.piece.cache.pieceLength {
		p.piece.Size = p.piece.cache.pieceLength
	}
	p.touchLocked()
	return
}

func (p *DiskPiece) ReadAt(b []byte, off int64) (n int, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	ff, err := p.open(false)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, io.EOF
		}
		log.TLogln("Error open file:", err)
		return 0, err
	}

	n, err = ff.ReadAt(b, off)
	end := int64(len(b))+off >= p.piece.Size
	if p.file == nil {
		ff.Close()
	} else if err != nil || (end && !p.file.writable) {
		p.closeLocked()
	}

	p.touchLocked()
	if end {
		go p.piece.cache.cleanPieces()
	}
	return n, err
}

func (p *DiskPiece) Release() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.closeLocked()
	p.piece.Size = 0
	p.piece.Complete = false

	os.Remove(p.pathLocked())
	p.name = ""
}
