package storage

import (
	"io"
	"os"
	"path/filepath"
)

// FS is the little of a file system that storage needs. The simulator supplies
// one that loses unsaved writes, so this package's own code is tested by it.
type FS interface {
	// ReadFile returns an error matching fs.ErrNotExist for a missing file.
	ReadFile(name string) ([]byte, error)
	Create(name string) (File, error)
	// OpenAppend cuts the file to size bytes and opens it for writing there.
	OpenAppend(name string, size int64) (File, error)
	Rename(from, to string) error
	// SyncDir makes creations and renames durable.
	SyncDir() error
}

type File interface {
	io.WriteCloser
	Sync() error
}

// Dir is a real directory.
type Dir string

// OpenDir creates the directory if needed.
func OpenDir(path string) (Dir, error) {
	return Dir(path), os.MkdirAll(path, 0o755)
}

func (d Dir) path(name string) string { return filepath.Join(string(d), name) }

func (d Dir) ReadFile(name string) ([]byte, error) { return os.ReadFile(d.path(name)) }

func (d Dir) Create(name string) (File, error) { return os.Create(d.path(name)) }

func (d Dir) OpenAppend(name string, size int64) (File, error) {
	f, err := os.OpenFile(d.path(name), os.O_WRONLY, 0)
	if err != nil {
		return nil, err
	}
	if err := f.Truncate(size); err != nil {
		f.Close()
		return nil, err
	}
	if _, err := f.Seek(size, io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (d Dir) Rename(from, to string) error { return os.Rename(d.path(from), d.path(to)) }

func (d Dir) SyncDir() error {
	f, err := os.Open(string(d))
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
