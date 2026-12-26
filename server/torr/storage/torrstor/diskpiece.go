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

// Bound the handles kept between calls, including unfinished pieces left
// behind after a seek. When full, fall back to one open per operation.
var retainedPieceFiles = make(chan struct{}, 64)

type DiskPiece struct {
	piece    *Piece
	name     string
	mu       sync.Mutex
	file     *os.File
	writable bool
}

func NewDiskPiece(p *Piece) *DiskPiece {
	name := filepath.Join(p.cache.diskDir, strconv.Itoa(p.Id))
	return &DiskPiece{piece: p, name: name}
}

// Only visit existing files with the exact decimal names used by NewDiskPiece.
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
		if !write || p.writable {
			return p.file, nil
		}
		p.closeLocked()
	}
	flags := os.O_RDONLY
	if write {
		flags = os.O_RDWR | os.O_CREATE
	}
	f, err := os.OpenFile(p.name, flags, 0o666)
	if err != nil {
		return nil, err
	}
	select {
	case retainedPieceFiles <- struct{}{}:
		p.file, p.writable = f, write
	default:
	}
	return f, nil
}

func (p *DiskPiece) closeLocked() {
	if p.file != nil {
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
	if ff != p.file {
		ff.Close()
	} else if err != nil {
		p.closeLocked()
	}

	p.piece.Size += int64(n)
	if p.piece.Size > p.piece.cache.pieceLength {
		p.piece.Size = p.piece.cache.pieceLength
	}
	p.piece.Accessed = time.Now().Unix()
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
	if ff != p.file {
		ff.Close()
	} else if err != nil || (end && !p.writable) {
		p.closeLocked()
	}

	p.piece.Accessed = time.Now().Unix()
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

	os.Remove(p.name)
}
