package nwws

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

// startBudgetPipe starts a server Conn on one end of a net.Pipe, with a
// read-ahead budget of 100 bytes, and returns it with the peer's end.
func startBudgetPipe(t *testing.T) (*Conn, net.Conn) {
	t.Helper()
	a, b := net.Pipe()
	cfg := testConfig()
	cfg.readBuffer = 100
	c := newConn(a, true, "", cfg)
	t.Cleanup(func() { _ = c.CloseNow(); _ = b.Close() })
	return c, b
}

// clientWire encodes frames as a client sends them.
func clientWire(t *testing.T, frames ...func(fw *frameWriter) error) []byte {
	t.Helper()
	var buf bytes.Buffer
	fw := frameWriter{w: &buf, server: false}
	for _, f := range frames {
		if err := f(&fw); err != nil {
			t.Fatal(err)
		}
	}
	return buf.Bytes()
}

func wireFrame(op opcode, p []byte) func(fw *frameWriter) error {
	return func(fw *frameWriter) error { return fw.writeFrame(true, 0, op, p) }
}

// A peer that sends a ping and messages and then disconnects, reading
// nothing, makes the pong fail to write. The messages it sent before are
// still delivered, then the connection's end.
func TestWriteFailureKeepsReceivedMessages(t *testing.T) {
	c, peer := startBudgetPipe(t)
	big := bytes.Repeat([]byte("x"), 200) // fills the read-ahead budget
	_, _ = peer.Write(clientWire(t,
		wireFrame(opPing, []byte("p")),
		wireFrame(opBinary, big),
		wireFrame(opBinary, []byte("two")),
		wireFrame(opBinary, []byte("three")),
	))
	time.Sleep(50 * time.Millisecond) // the pong waits for the peer
	_ = peer.Close()                  // and fails
	time.Sleep(50 * time.Millisecond)
	for _, want := range [][]byte{big, []byte("two"), []byte("three")} {
		_, got, err := readMsg(t, c)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Read = %d bytes, %v; want %d bytes", len(got), err, len(want))
		}
	}
	var ce *CloseError
	if _, _, err := readMsg(t, c); !errors.As(err, &ce) || ce.Code != StatusAbnormalClosure {
		t.Fatalf("Read at the end = %v, want StatusAbnormalClosure", err)
	}
}

// When the peer's close frame was received before our echo of it failed
// to write, Read reports the peer's close status, not a lost connection,
// and without waiting for the close timeout.
func TestWriteFailureKeepsPeerClose(t *testing.T) {
	c, peer := startBudgetPipe(t)
	big := bytes.Repeat([]byte("x"), 200)
	_, _ = peer.Write(clientWire(t,
		wireFrame(opPing, []byte("p")),
		wireFrame(opBinary, big),
		wireFrame(opClose, closePayload(StatusGoingAway, "bye")),
	))
	time.Sleep(50 * time.Millisecond)
	_ = peer.Close()
	time.Sleep(50 * time.Millisecond)
	if _, got, err := readMsg(t, c); err != nil || len(got) != len(big) {
		t.Fatalf("Read = %d bytes, %v", len(got), err)
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	_, _, err := c.Read(ctx)
	var ce *CloseError
	if !errors.As(err, &ce) || ce.Code != StatusGoingAway || ce.Reason != "bye" {
		t.Fatalf("Read = %v, want the peer's 1001 bye", err)
	}
	if d := time.Since(start); d > c.cfg.closeTimeout/2 {
		t.Fatalf("Read took %v", d)
	}
}

// After a failed write, a peer that neither sends nor closes cannot keep
// the connection open: it closes within the close timeout.
func TestWriteFailureBounded(t *testing.T) {
	a, b := net.Pipe()
	cfg := testConfig()
	cfg.closeTimeout = 200 * time.Millisecond
	c := newConn(failingWrites{a}, true, "", cfg)
	defer func() { _ = c.CloseNow(); _ = b.Close() }()
	if err := c.Write(t.Context(), MessageBinary, []byte("x")); err == nil {
		t.Fatal("Write succeeded")
	}
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	start := time.Now()
	if _, _, err := c.Read(ctx); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Read = %v, want the connection's end", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("the connection ended after %v", d)
	}
}

// failingWrites is a net.Conn whose writes fail.
type failingWrites struct{ net.Conn }

func (failingWrites) Write([]byte) (int, error) { return 0, errors.New("write failed") }
