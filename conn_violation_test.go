package nwws

import (
	"bytes"
	"errors"
	"testing"
)

// A violation by the peer is reported with an error a caller can test:
// ErrMessageTooBig for a message beyond the read limit, ErrInvalidUTF8
// for text that is not UTF-8, however the message arrived.
func TestViolationErrors(t *testing.T) {
	const limit = 1000
	big := bytes.Repeat([]byte("a"), limit+1)
	for _, tc := range []struct {
		name string
		send func(p *rawPeer, deflate bool)
		want error
	}{
		{"whole message too big", func(p *rawPeer, _ bool) { p.send(true, opBinary, big) }, ErrMessageTooBig},
		{"fragments too big", func(p *rawPeer, _ bool) {
			p.send(false, opBinary, big[:limit-10])
			p.send(true, opContinuation, big[:20])
		}, ErrMessageTooBig},
		{"invalid UTF-8", func(p *rawPeer, _ bool) { p.send(true, opText, []byte{'o', 'k', 0xff}) }, ErrInvalidUTF8},
		{"invalid UTF-8 across fragments", func(p *rawPeer, _ bool) {
			p.send(false, opText, []byte{0xe2, 0x82})
			p.send(true, opContinuation, []byte{'x'})
		}, ErrInvalidUTF8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig()
			cfg.readLimit = limit
			c, peer := startConn(t, true, cfg)
			tc.send(peer, false)
			_, _, err := readMsg(t, c)
			if !errors.Is(err, tc.want) {
				t.Fatalf("Read = %v, want %v", err, tc.want)
			}
		})
	}
	t.Run("compressed too big", func(t *testing.T) {
		c, peer := startDeflateConnLimit(t, true, deflateOn(), limit)
		pc := newPeerCompressor(t, false)
		peer.sendFrame(true, rsv1Bit, opBinary, pc.compress(t, big))
		_, _, err := readMsg(t, c)
		if !errors.Is(err, ErrMessageTooBig) {
			t.Fatalf("Read = %v, want ErrMessageTooBig", err)
		}
	})
	t.Run("write invalid UTF-8", func(t *testing.T) {
		c, _ := startConn(t, true, testConfig())
		if err := c.Write(t.Context(), MessageText, []byte{0xff}); !errors.Is(err, ErrInvalidUTF8) {
			t.Fatalf("Write = %v, want ErrInvalidUTF8", err)
		}
	})
}
