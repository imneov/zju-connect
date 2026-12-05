package easyconnect

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

type fakeWriteCloser struct {
	failWrites int
	writeErr   error
	written    [][]byte
	closed     bool
}

func (f *fakeWriteCloser) Write(p []byte) (int, error) {
	if f.failWrites > 0 {
		f.failWrites--
		return 0, f.writeErr
	}
	cp := append([]byte(nil), p...)
	f.written = append(f.written, cp)
	return len(p), nil
}

func (f *fakeWriteCloser) Close() error {
	f.closed = true
	return nil
}

type fakeReadCloser struct {
	failReads int
	readErr   error
	payload   []byte
	closed    bool
}

func (f *fakeReadCloser) Read(p []byte) (int, error) {
	if f.failReads > 0 {
		f.failReads--
		return 0, f.readErr
	}
	n := copy(p, f.payload)
	return n, nil
}

func (f *fakeReadCloser) Close() error {
	f.closed = true
	return nil
}

func TestL3ConnWriteSurvivesMoreThanFiveIntermittentResetsAndResendsPacket(t *testing.T) {
	resetErr := errors.New("write: connection reset by peer")
	dials := 0
	var conns []*fakeWriteCloser

	newConn := func() *fakeWriteCloser {
		// Each connection succeeds once, then fails on its next write (simulating periodic server TCP reset).
		fc := &fakeWriteCloser{writeErr: resetErr}
		conns = append(conns, fc)
		return fc
	}

	initial := &fakeWriteCloser{failWrites: 1, writeErr: resetErr}
	conns = append(conns, initial)

	l3 := &L3Conn{
		sendConn: initial,
		dialSend: func() (io.WriteCloser, error) {
			dials++
			return newConn(), nil
		},
	}

	// Simulate 10 separate periodic resets over the lifetime of the connection.
	for i := 0; i < 10; i++ {
		if i > 0 {
			// Force the current active connection to fail on the next write.
			conns[len(conns)-1].failWrites = 1
		}
		payload := []byte{byte('a' + i)}
		n, err := l3.Write(payload)
		if err != nil {
			t.Fatalf("reset #%d: Write returned unexpected error: %v", i+1, err)
		}
		if n != len(payload) {
			t.Fatalf("reset #%d: Write returned n=%d, want %d", i+1, n, len(payload))
		}
		latest := conns[len(conns)-1]
		if len(latest.written) != 1 || !bytes.Equal(latest.written[0], payload) {
			t.Fatalf("reset #%d: triggering packet was not resent on new connection: got %q, want %q", i+1, latest.written, payload)
		}
	}

	if dials != 10 {
		t.Fatalf("dialSend called %d times, want 10", dials)
	}
	if !initial.closed {
		t.Fatalf("expected initial connection to be closed on reconnect")
	}
}

func TestL3ConnWriteReturnsErrorAfterFiveConsecutiveFailures(t *testing.T) {
	resetErr := errors.New("write: connection reset by peer")
	dials := 0

	l3 := &L3Conn{
		sendConn: &fakeWriteCloser{failWrites: 1, writeErr: resetErr},
		dialSend: func() (io.WriteCloser, error) {
			dials++
			return &fakeWriteCloser{failWrites: 1, writeErr: resetErr}, nil
		},
	}

	if _, err := l3.Write([]byte("pkt")); !errors.Is(err, resetErr) {
		t.Fatalf("Write error = %v, want %v", err, resetErr)
	}
	if dials != maxL3Retries {
		t.Fatalf("dialSend called %d times, want %d", dials, maxL3Retries)
	}
}

func TestL3ConnWriteDoesNotRetrySangforShutdown(t *testing.T) {
	dials := 0
	l3 := &L3Conn{
		sendConn: &fakeWriteCloser{failWrites: 1, writeErr: errors.New("broken pipe")},
		dialSend: func() (io.WriteCloser, error) {
			dials++
			return nil, ErrSangforShutdown
		},
	}

	if _, err := l3.Write([]byte("pkt")); !errors.Is(err, ErrSangforShutdown) {
		t.Fatalf("Write error = %v, want ErrSangforShutdown", err)
	}
	if dials != 1 {
		t.Fatalf("dialSend called %d times, want 1", dials)
	}
}

func TestL3ConnReadSurvivesMoreThanFiveIntermittentResets(t *testing.T) {
	resetErr := errors.New("read: connection reset by peer")
	dials := 0
	var conns []*fakeReadCloser

	initial := &fakeReadCloser{failReads: 1, readErr: resetErr}
	conns = append(conns, initial)

	l3 := &L3Conn{
		recvConn: initial,
		dialRecv: func() (io.ReadCloser, error) {
			dials++
			fc := &fakeReadCloser{readErr: resetErr, payload: []byte("ok")}
			conns = append(conns, fc)
			return fc, nil
		},
	}

	buf := make([]byte, 16)
	for i := 0; i < 10; i++ {
		if i > 0 {
			conns[len(conns)-1].failReads = 1
		}
		n, err := l3.Read(buf)
		if err != nil {
			t.Fatalf("reset #%d: Read returned unexpected error: %v", i+1, err)
		}
		if string(buf[:n]) != "ok" {
			t.Fatalf("reset #%d: Read got %q, want %q", i+1, string(buf[:n]), "ok")
		}
	}

	if dials != 10 {
		t.Fatalf("dialRecv called %d times, want 10", dials)
	}
}
