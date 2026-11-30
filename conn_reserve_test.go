package nwws

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
	"time"
)

var readMemoryPolicies = []ReadMemoryPolicy{ReadMemoryPrefix, ReadMemoryEager, ReadMemoryGrow}

// Every policy delivers every message intact, whatever its size and
// however it arrives: whole or in fragments, plain or compressed, through
// Read or ReadInto with or without room in its buffer.
func TestReadMemoryDelivers(t *testing.T) {
	sizes := []int{0, 1, growFirst - 1, growFirst + 1, firstReserve, firstReserve + 1, 300 << 10, DefaultReadLimit - 1}
	for _, policy := range readMemoryPolicies {
		for _, compress := range []bool{false, true} {
			for _, api := range []string{"Read", "ReadInto", "ReadIntoRoom"} {
				t.Run(fmt.Sprintf("%v/compress=%v/%s", policy, compress, api), func(t *testing.T) {
					cfg := testConfig()
					cfg.readMemory = policy
					var pc *peerCompressor
					if compress {
						d := deflateOn()
						cfg.deflate = &d
						pc = newPeerCompressor(t, true)
					}
					c, peer := startConn(t, true, cfg)
					if compress {
						peer.fw.rsv = rsv1Bit
					}
					var buf []byte
					if api == "ReadIntoRoom" {
						buf = make([]byte, 0, DefaultReadLimit)
					}
					for _, n := range sizes {
						for _, frags := range []int{1, 3} {
							msg := bytes.Repeat(fmt.Appendf(nil, "%d/%d.", n, frags), n/4+1)[:n]
							wire := msg
							if compress {
								wire = pc.compress(t, msg)
							}
							sendFragments(t, peer, wire, frags, compress)
							var got []byte
							var err error
							if api == "Read" {
								_, got, err = readMsg(t, c)
							} else {
								_, got, err = c.ReadInto(t.Context(), buf)
								if api == "ReadInto" {
									buf = nil
								}
							}
							if err != nil || !bytes.Equal(got, msg) {
								t.Fatalf("%d bytes in %d fragments: got %d bytes, %v", n, frags, len(got), err)
							}
						}
					}
				})
			}
		}
	}
}

// sendFragments sends wire as one message in up to frags data frames, the
// first marked compressed when compress is set.
func sendFragments(t *testing.T, peer *rawPeer, wire []byte, frags int, compress bool) {
	t.Helper()
	size := max(1, (len(wire)+frags-1)/frags)
	op := opBinary
	for first := true; first || len(wire) > 0; first = false {
		part := wire[:min(size, len(wire))]
		wire = wire[len(part):]
		rsv := byte(0)
		if first && compress {
			rsv = rsv1Bit
		}
		_ = peer.nc.SetWriteDeadline(time.Now().Add(testTimeout))
		if err := peer.fw.writeFrame(len(wire) == 0, rsv, op, part); err != nil {
			t.Fatal(err)
		}
		op = opContinuation
	}
}

// The memory a frame takes before its payload arrives depends on the
// policy: a header announcing a read limit's worth makes ReadMemoryEager
// take all of it, ReadMemoryPrefix at most firstReserve, and
// ReadMemoryGrow at most growFirst. Once 100 KiB of the frame have
// arrived, ReadMemoryPrefix has taken the whole frame and ReadMemoryGrow
// about twice what arrived.
func TestReadMemoryHeld(t *testing.T) {
	const conns = 16
	for _, tc := range []struct {
		policy   ReadMemoryPolicy
		compress bool
		sent     int
		min, max int // bytes in use per connection
	}{
		{ReadMemoryEager, false, 0, 600 << 10, 1200 << 10},
		{ReadMemoryPrefix, false, 0, 40 << 10, 120 << 10},
		{ReadMemoryGrow, false, 0, 0, 40 << 10},
		{ReadMemoryEager, true, 0, 600 << 10, 1200 << 10},
		{ReadMemoryPrefix, true, 0, 40 << 10, 160 << 10},
		{ReadMemoryGrow, true, 0, 0, 80 << 10},
		{ReadMemoryEager, false, 100 << 10, 600 << 10, 1200 << 10},
		{ReadMemoryPrefix, false, 100 << 10, 900 << 10, 1200 << 10},
		{ReadMemoryGrow, false, 100 << 10, 100 << 10, 300 << 10},
	} {
		t.Run(fmt.Sprintf("%v/compress=%v/sent=%d", tc.policy, tc.compress, tc.sent), func(t *testing.T) {
			per := heldPerConn(t, conns, tc.policy, tc.compress, tc.sent)
			t.Logf("%d KiB in use per connection", per>>10)
			if per < tc.min || per > tc.max {
				t.Errorf("%d bytes in use per connection, want %d to %d", per, tc.min, tc.max)
			}
		})
	}
}

// heldPerConn opens conns connections, sends each a header announcing a
// frame just under the read limit and sent bytes of its payload, and
// returns the heap in use per connection once their read goroutines have
// read it.
func heldPerConn(t *testing.T, conns int, policy ReadMemoryPolicy, compress bool, sent int) int {
	t.Helper()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for range conns {
		cfg := testConfig()
		cfg.readMemory = policy
		if compress {
			d := deflateOn()
			cfg.deflate = &d
		}
		_, peer := startConn(t, true, cfg)
		var h [14]byte
		h[0] = 0x80 | byte(opBinary)
		if compress {
			h[0] |= rsv1Bit
		}
		h[1] = 0x80 | 127
		n := uint64(DefaultReadLimit - 1)
		for i := range 8 {
			h[2+i] = byte(n >> (56 - 8*i))
		}
		payload := []byte{0x00, 0x05, 0x00, 0xfa} // a stored block's header, then nothing
		if sent > 0 {
			payload = make([]byte, sent)
		}
		_ = peer.nc.SetWriteDeadline(time.Now().Add(testTimeout))
		if _, err := peer.nc.Write(append(h[:], payload...)); err != nil { // masked with a zero key
			t.Fatal(err)
		}
	}
	time.Sleep(100 * time.Millisecond) // the read goroutines take over
	runtime.GC()
	runtime.ReadMemStats(&after)
	return int((int64(after.HeapInuse) - int64(before.HeapInuse)) / int64(conns))
}

// Accept and Dial refuse a policy that is not one of the constants.
func TestReadMemoryInvalid(t *testing.T) {
	bad := ReadMemoryPolicy(7)
	rec := httptest.NewRecorder()
	if _, err := Accept(rec, newUpgradeRequest(), &AcceptOptions{ConnOptions: ConnOptions{ReadMemory: bad}}); err == nil {
		t.Fatal("Accept took an invalid policy")
	}
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("Accept answered %d, want 500", rec.Code)
	}
	_, _, err := Dial(t.Context(), "ws://127.0.0.1:1", &DialOptions{ConnOptions: ConnOptions{ReadMemory: bad}})
	if err == nil || errors.Is(err, ErrBadHandshake) {
		t.Fatalf("Dial = %v, want the invalid policy refused", err)
	}
	if got := bad.String(); got != "ReadMemoryPolicy(7)" {
		t.Errorf("String = %q", got)
	}
}
