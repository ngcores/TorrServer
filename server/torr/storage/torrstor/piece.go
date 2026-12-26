package torrstor

import (
	"sync"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/storage"
)

type Piece struct {
	Id   int   `json:"-"`
	Size int64 `json:"size"`

	Complete bool  `json:"complete"`
	Accessed int64 `json:"accessed"`

	mPiece *MemPiece `json:"-"`

	// The lock outlives disk state so first access and eviction serialize with I/O.
	diskMu sync.Mutex
	dPiece *DiskPiece `json:"-"`

	cache *Cache `json:"-"`
}

func NewPiece(id int, cache *Cache) *Piece {
	p := &Piece{
		Id:    id,
		cache: cache,
	}

	if cache.diskDir == "" {
		p.mPiece = NewMemPiece(p)
	}
	return p
}

// WriteAt, ReadAt and Release go to the backend the piece was created with. Checking the
// live UseDisk setting instead crashed the server when the setting was saved while a torrent
// was active: SetSettings switches BTsets first and drops torrents after, and in between the
// engine keeps writing and reading the old pieces, whose other backend is nil.
func (p *Piece) WriteAt(b []byte, off int64) (n int, err error) {
	if p.mPiece != nil {
		return p.mPiece.WriteAt(b, off)
	}
	return p.writeDiskAt(b, off)
}

func (p *Piece) ReadAt(b []byte, off int64) (n int, err error) {
	if p.mPiece != nil {
		return p.mPiece.ReadAt(b, off)
	}
	return p.readDiskAt(b, off)
}

// memCost is what this piece costs the cache budget. In RAM mode that is the allocated buffer
// (a whole piece from the first written byte), not the bytes received; Size stays the logical
// downloaded size used for progress reporting. Disk pieces cost their file size.
func (p *Piece) memCost() int64 {
	if p.mPiece != nil {
		return p.mPiece.allocated()
	}
	return p.Size
}

func (p *Piece) setComplete(complete bool) error {
	if p.mPiece == nil {
		p.diskMu.Lock()
		defer p.diskMu.Unlock()
		p.dPiece.closeLocked()
	}
	p.Complete = complete
	return nil
}

func (p *Piece) MarkComplete() error {
	return p.setComplete(true)
}

func (p *Piece) MarkNotComplete() error {
	return p.setComplete(false)
}

func (p *Piece) Completion() storage.Completion {
	return storage.Completion{
		Complete: p.Complete,
		Ok:       true,
	}
}

func (p *Piece) Release() {
	if p.mPiece != nil {
		p.mPiece.Release()
	} else {
		p.releaseDisk()
	}
	// if !p.cache.isClosed {
	p.cache.torrent.Piece(p.Id).SetPriority(torrent.PiecePriorityNone)
	p.cache.torrent.Piece(p.Id).UpdateCompletion()
	//}
}
