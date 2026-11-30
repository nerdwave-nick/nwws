package nwws

import (
	"bytes"
	"compress/flate"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"testing"
	"time"
	"unicode/utf8"
)

// FuzzConnStream feeds a peer's byte stream, built from the fuzz input, to
// a live Conn and checks what Read or ReadInto returns against a model:
// every data message before the first violation, in order and intact,
// then the error the model expects; never a panic, a hang, or a message
// beyond the limit.
//
// The bits of mode choose the connection: 1 client side (the Conn reads
// unmasked frames), 2 compression, 4 ReadInto instead of Read, 8 a read
// limit of 700 bytes, 16 a read-ahead budget of 100 bytes, 32 the peer
// waits mode>>6 ms before it disconnects, 64 ReadInto starts with a
// 32-byte buffer. The input's bytes are a program of frames; see gen.
// policy, modulo 3, is the read memory policy.
func FuzzConnStream(f *testing.F) {
	f.Add(byte(0), []byte{0x00, 5, 'h', 'e', 'l', 'l', 'o'}, byte(0))
	f.Add(byte(1), []byte{0x02, 3, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, byte(1))
	f.Add(byte(2), []byte{0x03, 4, 'p', 'i', 'n', 'g', 0x00, 2, 'h', 'i', 0x05, 0, 0, 3, 'b', 'y', 'e'}, byte(2))
	f.Add(byte(4), []byte{0x40, 200, 'a', 'b', 'c', 0x41, 255, 0x10, 0x00, 1, 2, 3}, byte(1))
	f.Add(byte(7), []byte{0x07, 2, 9, 0x02, 3, 'x', 'y', 'z'}, byte(1))
	f.Add(byte(3), []byte{0x06, 0x81, 3, 'a', 'b', 'c', 0x06, 0x09, 0}, byte(0))
	f.Fuzz(func(t *testing.T, mode byte, data []byte, policy byte) {
		runStream(t, mode, data, ReadMemoryPolicy(policy%3))
	})
}

type expMsg struct {
	typ  MessageType
	data []byte
}

type streamGen struct {
	d      []byte
	i      int
	server bool // the Conn is a server: the peer masks
	out    bytes.Buffer

	limit     int
	deflate   bool
	exp       []expMsg
	violated  bool  // a violation was sent; nothing after it is modelled
	violation error // what the first violation matches, if anything known
	opaque    bool  // a raw frame was sent; nothing after it is modelled
	closed    bool
	code      StatusCode // close code sent, when closed
	reason    string
}

func (g *streamGen) next() byte {
	if g.i >= len(g.d) {
		return 0
	}
	b := g.d[g.i]
	g.i++
	return b
}

func (g *streamGen) more() bool { return g.i < len(g.d) }

// payload returns n bytes drawn from the input, repeated when it runs out.
func (g *streamGen) payload(n int) []byte {
	p := make([]byte, n)
	rest := g.d[g.i:]
	take := min(len(rest), n, 64)
	copy(p, rest[:take])
	g.i += take
	for j := take; j < n; j++ {
		if take > 0 {
			p[j] = p[j%take]
		} else {
			p[j] = byte(j)
		}
	}
	return p
}

func (g *streamGen) length(small bool) int {
	l := int(g.next())
	if small {
		return l % 126
	}
	if l == 255 {
		return int(binary.BigEndian.Uint16([]byte{g.next(), g.next()})) * 16
	}
	return l
}

// frame writes one frame with a minimal length encoding.
func (g *streamGen) frame(b0 byte, p []byte) {
	var h [14]byte
	h[0] = b0
	n := 2
	switch l := len(p); {
	case l < 126:
		h[1] = byte(l)
	case l < 1<<16:
		h[1] = 126
		binary.BigEndian.PutUint16(h[2:], uint16(l))
		n = 4
	default:
		h[1] = 127
		binary.BigEndian.PutUint64(h[2:], uint64(l))
		n = 10
	}
	if g.server {
		h[1] |= 0x80
		key := [4]byte{g.next(), g.next(), g.next(), g.next()}
		copy(h[n:], key[:])
		n += 4
		q := make([]byte, len(p))
		for j := range p {
			q[j] = p[j] ^ key[j%4]
		}
		p = q
	}
	g.out.Write(h[:n])
	g.out.Write(p)
}

// deflateMessage compresses p as a peer compresses a message on its own:
// a sync flush, its tail removed (RFC 7692 §7.2.1).
func deflateMessage(p []byte) []byte {
	var b bytes.Buffer
	w, _ := flate.NewWriter(&b, flate.BestSpeed)
	w.Write(p)
	w.Flush()
	out := b.Bytes()
	return bytes.TrimSuffix(out, []byte{0, 0, 0xff, 0xff})
}

func (g *streamGen) model() bool { return !g.violated && !g.opaque && !g.closed }

// data sends a message as frags fragments, optionally with a ping between
// the first two.
func (g *streamGen) data(text, rawText bool, n, frags int, pingInside bool) {
	p := g.payload(n)
	if text && !rawText {
		for j := range p {
			p[j] &= 0x7f
		}
	}
	typ := MessageBinary
	op := byte(opBinary)
	if text {
		typ, op = MessageText, byte(opText)
	}
	wire := p
	rsv := byte(0)
	if g.deflate && g.next()&1 == 1 {
		wire, rsv = deflateMessage(p), 0x40
	}
	frags = max(1, min(frags, len(wire)))
	if g.model() {
		switch {
		case len(p) > g.limit && text && !utf8.Valid(p):
			g.violated = true // which shows first depends on where
		case len(p) > g.limit:
			g.violated, g.violation = true, ErrMessageTooBig
		case text && !utf8.Valid(p):
			g.violated, g.violation = true, ErrInvalidUTF8
		default:
			g.exp = append(g.exp, expMsg{typ, p})
		}
	}
	size := (len(wire) + frags - 1) / max(frags, 1)
	for k := 0; k < frags; k++ {
		lo, hi := k*size, min((k+1)*size, len(wire))
		if lo > hi {
			lo = hi
		}
		b0 := byte(opContinuation)
		if k == 0 {
			b0 = op | rsv
		}
		if k == frags-1 {
			b0 |= 0x80
		}
		g.frame(b0, wire[lo:hi])
		if pingInside && k == 0 {
			g.frame(0x80|byte(opPing), []byte("in"))
		}
	}
}

var (
	goodCodes = []StatusCode{1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011, 3000, 4999}
	badCodes  = []StatusCode{0, 999, 1004, 1005, 1006, 1015, 1016, 2999, 5000, 65535}
)

// gen turns the input into frames. Each step takes a byte whose low three
// bits choose what to send: 0 and 1 a whole text or binary message, 2 a
// fragmented one, 3 and 4 a ping or pong, 5 a close frame, valid or not,
// 6 a raw frame with any header byte, 7 a fragmented message with a ping
// between its fragments. The following bytes give lengths, payloads and
// masking keys. It stops after a close frame.
func (g *streamGen) gen() {
	for g.more() && !g.closed {
		h := g.next()
		switch h & 7 {
		case 0, 1: // whole message
			g.data(h&1 == 0, h&0x80 != 0, g.length(false), 1, false)
		case 2: // fragmented
			g.data(h&0x08 != 0, h&0x80 != 0, g.length(false), int(g.next()&7)+2, false)
		case 3, 4: // ping, pong
			op := byte(opPing)
			if h&7 == 4 {
				op = byte(opPong)
			}
			n := g.length(h&0x80 == 0)
			if n > 125 && g.model() {
				g.violated = true
			}
			g.frame(0x80|op, g.payload(n))
		case 5: // close
			var p []byte
			code := StatusCode(0)
			reason := ""
			sel := g.next()
			switch {
			case sel&0x80 != 0: // empty close
			case sel&0x40 != 0:
				code = badCodes[int(sel)%len(badCodes)]
			default:
				code = goodCodes[int(sel)%len(goodCodes)]
				reason = string(bytes.ToValidUTF8(g.payload(int(g.next())%40), nil))
			}
			if sel&0x80 == 0 {
				p = binary.BigEndian.AppendUint16(nil, uint16(code))
				p = append(p, reason...)
			}
			if g.model() {
				if sel&0x80 == 0 && sel&0x40 != 0 {
					g.violated = true
				} else {
					g.closed, g.code, g.reason = true, code, reason
					if sel&0x80 != 0 {
						g.code = StatusNoStatusRcvd
					}
				}
			}
			g.frame(0x80|byte(opClose), p)
			g.closed = true
		case 6: // raw frame, anything goes
			b0 := g.next()
			g.opaque = true
			g.frame(b0, g.payload(g.length(false)))
		case 7: // fragmented with a ping inside
			g.data(h&0x08 != 0, false, g.length(false)+2, 2, true)
		}
	}
}

func runStream(t *testing.T, mode byte, data []byte, policy ReadMemoryPolicy) {
	server := mode&1 == 0
	g := &streamGen{d: data, server: server, limit: DefaultReadLimit, deflate: mode&2 != 0}
	cfg := (&ConnOptions{DisableLiveness: true, CloseTimeout: 200 * time.Millisecond, ReadMemory: policy}).config()
	if mode&8 != 0 {
		g.limit = 700
		cfg.readLimit = 700
	}
	if mode&16 != 0 {
		cfg.readBuffer = 100
	}
	if g.deflate {
		cfg.deflate = &deflateConfig{threshold: 64, level: flate.BestSpeed, writeTakeover: true, writeWindowBits: 15, readTakeover: true}
	}
	g.gen()

	a, b := net.Pipe()
	c := newConn(a, server, "", cfg)
	defer c.CloseNow()
	go func() { // the peer: send the stream, drain what the Conn writes
		go func() {
			buf := make([]byte, 4096)
			for {
				if _, err := b.Read(buf); err != nil {
					return
				}
			}
		}()
		b.Write(g.out.Bytes())
		if mode&32 != 0 {
			time.Sleep(time.Duration(mode>>6) * time.Millisecond)
		}
		b.Close()
	}()

	into := mode&4 != 0
	var got []expMsg
	var rerr error
	var buf []byte
	if mode&64 != 0 {
		buf = make([]byte, 0, 32)
	}
	for {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		var typ MessageType
		var msg []byte
		var err error
		if into {
			typ, msg, err = c.ReadInto(ctx, buf)
		} else {
			typ, msg, err = c.Read(ctx)
		}
		cancel()
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Read hung after %d messages", len(got))
			}
			rerr = err
			break
		}
		if len(msg) > g.limit {
			t.Fatalf("message of %d bytes beyond the limit %d", len(msg), g.limit)
		}
		if typ == MessageText && !utf8.Valid(msg) {
			t.Fatalf("invalid UTF-8 delivered")
		}
		got = append(got, expMsg{typ, bytes.Clone(msg)})
		if into {
			buf = msg
		}
		if len(got) > len(data)+8 {
			t.Fatalf("more messages than input")
		}
	}

	// Messages: exactly the modelled ones while nothing unmodelled came
	// first; a prefix of them otherwise only if the stream was opaque.
	if len(got) < len(g.exp) {
		t.Fatalf("got %d messages, want %d (violated=%v opaque=%v closed=%v); err %v",
			len(got), len(g.exp), g.violated, g.opaque, g.closed, rerr)
	}
	for k, e := range g.exp {
		if got[k].typ != e.typ || !bytes.Equal(got[k].data, e.data) {
			t.Fatalf("message %d: got %v %d bytes, want %v %d bytes", k, got[k].typ, len(got[k].data), e.typ, len(e.data))
		}
	}
	if !g.opaque && !g.violated && len(got) != len(g.exp) {
		t.Fatalf("got %d messages, want exactly %d; err %v", len(got), len(g.exp), rerr)
	}
	if g.model() || g.closed && !g.violated && !g.opaque {
		var ce *CloseError
		if g.closed {
			if !errors.As(rerr, &ce) || ce.Code != g.code || ce.Reason != g.reason {
				t.Fatalf("after close %v %q: err %v", g.code, g.reason, rerr)
			}
		}
	}
	if g.violated && !g.opaque {
		var ce *CloseError
		if errors.As(rerr, &ce) && (ce.Code == StatusNormalClosure) {
			t.Fatalf("violation reported as a normal closure: %v", rerr)
		}
		if g.violation != nil && !errors.Is(rerr, g.violation) {
			t.Fatalf("violation reported as %v, want %v", rerr, g.violation)
		}
	}
	// The Conn's goroutines end.
	c.CloseNow()
	select {
	case <-c.readDone:
	case <-time.After(testTimeout):
		t.Fatalf("read side did not end")
	}
}
