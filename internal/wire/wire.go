// Package wire reads and writes the compact binary encoding shared by messages,
// the write-ahead log and snapshots: unsigned varints for numbers, and a length
// before bytes and strings.
package wire

import (
	"encoding/binary"
	"errors"
)

// ErrMalformed means the input was not written by this package's rules.
var ErrMalformed = errors.New("malformed encoding")

// AppendUint adds a number to b.
func AppendUint(b []byte, v uint64) []byte { return binary.AppendUvarint(b, v) }

// AppendBytes adds a length and v to b.
func AppendBytes[T []byte | string](b []byte, v T) []byte {
	return append(binary.AppendUvarint(b, uint64(len(v))), v...)
}

// Decoder reads values back. After the first error every read returns zero.
type Decoder struct {
	b   []byte
	err error
}

// NewDecoder reads from b.
func NewDecoder(b []byte) *Decoder { return &Decoder{b: b} }

// Finish reports an error if anything was malformed or left over.
func (d *Decoder) Finish() error {
	if d.err == nil && len(d.b) != 0 {
		d.err = ErrMalformed
	}
	return d.err
}

func (d *Decoder) fail() { d.err, d.b = ErrMalformed, nil }

func (d *Decoder) Uint() uint64 {
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *Decoder) Byte() byte {
	if len(d.b) == 0 {
		d.fail()
		return 0
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v
}

// Bytes returns a slice of the input, not a copy; nil if empty.
func (d *Decoder) Bytes() []byte {
	n := d.Uint()
	if n > uint64(len(d.b)) {
		d.fail()
		return nil
	}
	if n == 0 {
		return nil
	}
	v := d.b[:n:n]
	d.b = d.b[n:]
	return v
}

// String copies the bytes into a string.
func (d *Decoder) String() string { return string(d.Bytes()) }

// Count reads a number of items that take at least one byte each, so that a
// damaged count cannot ask for more memory than the input could fill.
func (d *Decoder) Count() int {
	n := d.Uint()
	if n > uint64(len(d.b)) {
		d.fail()
		return 0
	}
	return int(n)
}
