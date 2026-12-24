package server

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"log"
	"net"
	"time"

	"github.com/aaryank077/willcall/raft"
)

// Nodes talk over plain TCP. Each connection carries messages one way: a magic
// string, then frames of length, CRC-32C and an encoded message. Raft copes
// with lost messages, so a full queue or a broken connection just drops them.

const (
	wireMagic = "WILLCAL1"
	maxFrame  = 1 << 30
	queueLen  = 1024
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// link sends to one other node.
type link struct {
	addr  string
	queue chan []byte
}

func newLink(addr string) *link {
	l := &link{addr, make(chan []byte, queueLen)}
	go l.run()
	return l
}

func (l *link) send(b []byte) {
	select {
	case l.queue <- b:
	default:
	}
}

func (l *link) run() {
	for {
		conn, err := net.DialTimeout("tcp", l.addr, 500*time.Millisecond)
		if err != nil {
			// Nothing queued by now is worth delivering late.
			for len(l.queue) > 0 {
				<-l.queue
			}
			time.Sleep(20 * time.Millisecond)
			continue
		}
		// The other end never writes, so a read returns when it goes away.
		gone := make(chan struct{})
		go func() {
			conn.Read(make([]byte, 1))
			close(gone)
		}()
		l.serve(conn, gone)
		conn.Close()
	}
}

func (l *link) serve(conn net.Conn, gone <-chan struct{}) {
	w := bufio.NewWriterSize(conn, 64<<10)
	w.WriteString(wireMagic)
	for {
		select {
		case <-gone:
			return
		case b := <-l.queue:
			conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			var h [8]byte
			binary.LittleEndian.PutUint32(h[:], uint32(len(b)))
			binary.LittleEndian.PutUint32(h[4:], crc32.Checksum(b, crcTable))
			w.Write(h[:])
			w.Write(b)
			if len(l.queue) > 0 {
				continue
			}
			if w.Flush() != nil {
				return
			}
		}
	}
}

// receive reads messages from every connection until the listener closes.
func receive(ln net.Listener, deliver func(raft.Message)) {
	for {
		conn, err := ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		} else if err != nil {
			log.Printf("accept: %v", err)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		go func() {
			defer conn.Close()
			if err := readMessages(conn, deliver); err != nil && !errors.Is(err, io.EOF) {
				log.Printf("from %v: %v", conn.RemoteAddr(), err)
			}
		}()
	}
}

func readMessages(conn io.Reader, deliver func(raft.Message)) error {
	r := bufio.NewReaderSize(conn, 64<<10)
	magic := make([]byte, len(wireMagic))
	if _, err := io.ReadFull(r, magic); err != nil {
		return err
	}
	if string(magic) != wireMagic {
		return errors.New("not a willcall node")
	}
	for {
		var h [8]byte
		if _, err := io.ReadFull(r, h[:]); err != nil {
			return err
		}
		n := binary.LittleEndian.Uint32(h[:])
		if n > maxFrame {
			return errors.New("frame too long")
		}
		b := make([]byte, n)
		if _, err := io.ReadFull(r, b); err != nil {
			return err
		}
		if crc32.Checksum(b, crcTable) != binary.LittleEndian.Uint32(h[4:]) {
			return errors.New("frame damaged")
		}
		m, err := raft.DecodeMessage(b)
		if err != nil {
			return err
		}
		deliver(m)
	}
}
