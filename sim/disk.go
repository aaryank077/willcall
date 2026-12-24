package sim

import (
	"io/fs"
	"maps"
	"math/rand/v2"
	"slices"

	"github.com/aaryank077/willcall/storage"
)

// diskCrash is the panic that stops a node in the middle of a disk operation.
type diskCrash struct{}

// disk is a directory in memory that forgets what was not synced. File contents
// survive a power cut up to the last Sync, plus perhaps some of what follows;
// creations and renames survive up to the last SyncDir, plus perhaps some of
// what follows.
type disk struct {
	rng *rand.Rand

	files   map[string]*inode // what a running process sees
	durable map[string]*inode // what a power cut leaves
	pending []func(map[string]*inode)

	syncs     int
	crashIn   int // crash at this many operations from now; 0 means never
	diskTorn  int // how often a power cut left part of a write
	crashedIn int // how often a crash landed inside a disk operation
}

type inode struct {
	data   []byte
	synced int
}

func newDisk(rng *rand.Rand) *disk {
	return &disk{rng: rng, files: map[string]*inode{}, durable: map[string]*inode{}}
}

func (d *disk) step() {
	if d.crashIn > 0 {
		if d.crashIn--; d.crashIn == 0 {
			d.crashedIn++
			panic(diskCrash{})
		}
	}
}

// powerCut drops unsynced work, keeping a random part of it.
func (d *disk) powerCut() {
	for _, op := range d.pending[:d.rng.IntN(len(d.pending)+1)] {
		op(d.durable)
	}
	d.pending = nil
	for _, name := range slices.Sorted(maps.Keys(d.durable)) {
		f := d.durable[name]
		if extra := len(f.data) - f.synced; extra > 0 {
			keep := d.rng.IntN(extra + 1)
			f.data = slices.Clone(f.data[:f.synced+keep])
			if keep > 0 {
				d.diskTorn++
				if d.rng.IntN(2) == 0 { // the last sector may hold garbage
					f.data[f.synced+d.rng.IntN(keep)] ^= 0x5A
				}
			}
			f.synced = len(f.data)
		}
	}
	d.files = maps.Clone(d.durable)
}

func (d *disk) dirOp(op func(map[string]*inode)) {
	op(d.files)
	d.pending = append(d.pending, op)
}

func (d *disk) ReadFile(name string) ([]byte, error) {
	f := d.files[name]
	if f == nil {
		return nil, fs.ErrNotExist
	}
	return slices.Clone(f.data), nil
}

func (d *disk) Create(name string) (storage.File, error) {
	d.step()
	f := &inode{}
	d.dirOp(func(m map[string]*inode) { m[name] = f })
	return &file{d, f}, nil
}

func (d *disk) OpenAppend(name string, size int64) (storage.File, error) {
	f := d.files[name]
	if f == nil {
		return nil, fs.ErrNotExist
	}
	f.data = f.data[:size]
	f.synced = min(f.synced, int(size))
	return &file{d, f}, nil
}

func (d *disk) Rename(from, to string) error {
	d.step()
	f := d.files[from]
	d.dirOp(func(m map[string]*inode) {
		delete(m, from)
		m[to] = f
	})
	return nil
}

func (d *disk) SyncDir() error {
	d.step()
	d.durable = maps.Clone(d.files)
	d.pending = nil
	return nil
}

type file struct {
	d *disk
	f *inode
}

func (f *file) Write(b []byte) (int, error) {
	f.d.step()
	f.f.data = append(f.f.data, b...)
	return len(b), nil
}

func (f *file) Sync() error {
	f.d.step()
	f.d.syncs++
	f.f.synced = len(f.f.data)
	return nil
}

func (f *file) Close() error { return nil }
