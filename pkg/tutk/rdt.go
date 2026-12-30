package tutk

import (
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"time"
)

// RDT is the reliable data channel of the TUTK library ("Reliable Data
// Transfer"): a byte stream over the same UDP session the video goes through.
// Cameras use it for files and lists, such as the recordings on their SD card.
//
// Every packet starts with a header:
//
//	0   5a97c2f1  magic
//	4   02        type
//	5   05        version
//	6   0005      size of the data after the header
//	8   00000000  sequence number, low part first, starts from 0
//	12  00000000
//	17  01        id: the sender's own in a hello, the receiver's otherwise
//	20  data
type RDT struct {
	conn *Conn

	mu     sync.Mutex
	remote byte
	seqMsg uint16

	hello    chan struct{} // the other side has said hello
	helloAck chan struct{} // the other side has answered ours
	done     chan struct{}
	received chan struct{} // there is something new to read

	recvSeq uint32
	early   map[uint32][]byte // arrived ahead of its turn
	buf     []byte

	sendSeq uint32
	sent    map[uint32][]byte // not confirmed yet
}

const (
	rdtChannel  = 0x1c
	rdtMagic    = "\x5a\x97\xc2\xf1"
	rdtVersion  = 5
	rdtHdrSize  = 20
	rdtMaxData  = 0x500
	rdtMaxEarly = 1024
	rdtLocalID  = 1

	rdtHello  = 0x01
	rdtData   = 0x02
	rdtFin    = 0x03
	rdtAbort  = 0x04
	rdtUrgent = 0x10
	rdtStop   = 0x20
	rdtAck    = 0x40 // added to the type it answers
	rdtAckTo  = 0x46 // everything up to the sequence number
	rdtExit   = 0x70

	// The device starts its end of the channel after this command.
	cmdRDTStart = 0x0200
	cmdRDTStop  = 0x0201

	rdtHelloPause = 100 * time.Millisecond
	rdtKeepAlive  = 5 * time.Second
	rdtResend     = 500 * time.Millisecond
)

var ErrRDTTimeout = errors.New("tutk: rdt: timeout")

// OpenRDT opens the reliable channel. There can be one at a time.
func (c *Conn) OpenRDT(timeout time.Duration) (*RDT, error) {
	r := &RDT{
		conn:     c,
		hello:    make(chan struct{}),
		helloAck: make(chan struct{}),
		done:     make(chan struct{}),
		received: make(chan struct{}, 1),
		early:    make(map[uint32][]byte),
		sent:     make(map[uint32][]byte),
	}
	if !c.rdt.CompareAndSwap(nil, r) {
		return nil, errors.New("tutk: rdt: already open")
	}

	if err := c.WriteCommand(cmdRDTStart, []byte{rdtLocalID, 0, 0, 0}); err != nil {
		c.rdt.Store(nil)
		return nil, err
	}

	go r.worker()

	deadline := time.After(timeout)
	for _, ch := range []chan struct{}{r.hello, r.helloAck} {
		select {
		case <-ch:
		case <-r.done:
			_ = r.Close()
			return nil, io.EOF
		case <-deadline:
			_ = r.Close()
			return nil, ErrRDTTimeout
		}
	}
	return r, nil
}

// worker says hello until it is answered, keeps the channel alive after that,
// and sends again what the other side has not confirmed.
func (r *RDT) worker() {
	var last time.Time
	resend := time.NewTicker(rdtResend)
	defer resend.Stop()
	tick := time.NewTicker(rdtHelloPause)
	defer tick.Stop()

	for {
		pause := rdtKeepAlive
		if !isClosed(r.helloAck) {
			pause = 0
		}
		if time.Since(last) >= pause {
			last = time.Now()
			_ = r.send(rdtHello, rdtLocalID, 0, nil)
		}

		select {
		case <-r.done:
			return
		case <-tick.C:
		case <-resend.C:
			r.mu.Lock()
			for seq, data := range r.sent {
				_ = r.write(rdtData, r.remote, seq, data)
			}
			r.mu.Unlock()
		}
	}
}

func isClosed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func (r *RDT) send(kind, id byte, seq uint32, data []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.write(kind, id, seq, data)
}

// write sends one packet; the caller holds the lock.
func (r *RDT) write(kind, id byte, seq uint32, data []byte) error {
	s, ok := r.conn.session.(interface{ Msg(size uint16) []byte })
	if !ok {
		return errors.New("tutk: rdt: unsupported session")
	}
	msg := s.Msg(uint16(msgHhrSize + rdtHdrSize + len(data)))
	binary.LittleEndian.PutUint16(msg[6:], r.seqMsg)
	r.seqMsg++
	msg[14] = rdtChannel

	pkt := msg[msgHhrSize:]
	copy(pkt, rdtMagic)
	pkt[4] = kind
	pkt[5] = rdtVersion
	binary.LittleEndian.PutUint16(pkt[6:], uint16(len(data)))
	binary.LittleEndian.PutUint32(pkt[8:], seq)
	pkt[17] = id
	copy(pkt[rdtHdrSize:], data)

	_, err := r.conn.Write(msg)
	return err
}

// handle processes a packet from the device; it runs in the connection's worker.
func (r *RDT) handle(pkt []byte) {
	if len(pkt) < rdtHdrSize || string(pkt[:4]) != rdtMagic {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	kind, id := pkt[4], pkt[17]
	seq := binary.LittleEndian.Uint32(pkt[8:])

	switch kind {
	case rdtHello:
		r.remote = id
		_ = r.write(rdtHello|rdtAck, id, seq, nil)
		closeOnce(r.hello)

	case rdtHello | rdtAck:
		closeOnce(r.helloAck)

	case rdtData, rdtUrgent:
		size := int(binary.LittleEndian.Uint16(pkt[6:]))
		if rdtHdrSize+size > len(pkt) {
			return // cut short, it will come again
		}
		if kind == rdtData && !r.accept(seq, pkt[rdtHdrSize:rdtHdrSize+size]) {
			return // no room for it now, so do not confirm it
		}
		_ = r.write(kind|rdtAck, r.remote, seq, nil)

	case rdtData | rdtAck:
		delete(r.sent, seq)

	case rdtAckTo:
		for sent := range r.sent {
			if sent <= seq {
				delete(r.sent, sent)
			}
		}

	case rdtFin, rdtStop:
		_ = r.write(kind|rdtAck, r.remote, seq, nil)
		closeOnce(r.done)

	case rdtAbort, rdtExit:
		closeOnce(r.done)
	}
}

// hangUp is for a session that has ended.
func (r *RDT) hangUp() {
	r.mu.Lock()
	closeOnce(r.done)
	r.mu.Unlock()
}

// accept takes the data in, in the right order; false when it can't be kept.
func (r *RDT) accept(seq uint32, data []byte) bool {
	if seq < r.recvSeq {
		return true // a repeated one
	}
	if seq > r.recvSeq {
		if len(r.early) >= rdtMaxEarly {
			return false
		}
		if _, ok := r.early[seq]; !ok {
			r.early[seq] = append([]byte(nil), data...)
		}
		return true
	}
	for ok := true; ok; data, ok = r.early[r.recvSeq] {
		delete(r.early, r.recvSeq)
		r.buf = append(r.buf, data...)
		r.recvSeq++
	}
	select {
	case r.received <- struct{}{}:
	default:
	}
	return true
}

// closeOnce closes a channel only one goroutine at a time gets to.
func closeOnce(ch chan struct{}) {
	if !isClosed(ch) {
		close(ch)
	}
}

func (r *RDT) Write(p []byte) (n int, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for n < len(p) {
		if isClosed(r.done) {
			return n, io.EOF
		}
		data := append([]byte(nil), p[n:min(n+rdtMaxData, len(p))]...)
		r.sent[r.sendSeq] = data
		if err = r.write(rdtData, r.remote, r.sendSeq, data); err != nil {
			return n, err
		}
		r.sendSeq++
		n += len(data)
	}
	return n, nil
}

// ReadFull fills p. The timeout is for the next piece to come, not for all of it.
func (r *RDT) ReadFull(p []byte, timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for n := 0; ; {
		r.mu.Lock()
		k := copy(p[n:], r.buf)
		r.buf = r.buf[k:]
		r.mu.Unlock()

		if n += k; n == len(p) {
			return nil
		}
		if k > 0 {
			timer.Reset(timeout)
		}

		select {
		case <-r.received:
		case <-timer.C:
			return ErrRDTTimeout
		case <-r.done:
			r.mu.Lock()
			left := len(r.buf)
			r.mu.Unlock()
			if left == 0 {
				return io.EOF
			}
		}
	}
}

// Close ends the channel; the session goes on.
func (r *RDT) Close() error {
	r.mu.Lock()
	if !isClosed(r.done) {
		_ = r.write(rdtFin, r.remote, r.sendSeq, nil)
		close(r.done)
	}
	r.mu.Unlock()
	r.conn.rdt.CompareAndSwap(r, nil)
	return r.conn.WriteCommand(cmdRDTStop, []byte{rdtLocalID, 0, 0, 0})
}
