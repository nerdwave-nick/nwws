package nwws

import (
	"runtime"
	"testing"
	"time"
)

// A frame header alone does not make the connection reserve the memory
// it announces: until the payload arrives, a frame takes at most
// firstReserve bytes of new memory, so a peer cannot make a connection
// hold a read limit's worth of memory by sending a few bytes.
func TestFrameHeaderReservesLittle(t *testing.T) {
	const conns = 32
	for _, tc := range []struct {
		name     string
		compress bool
	}{{"plain", false}, {"deflate", true}} {
		t.Run(tc.name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			for range conns {
				cfg := testConfig()
				if tc.compress {
					d := deflateOn()
					cfg.deflate = &d
				}
				c, peer := startConn(t, true, cfg)
				_ = c
				rsv := byte(0)
				if tc.compress {
					peer.fw.rsv, rsv = rsv1Bit, rsv1Bit
				}
				// A header announcing just under the read limit, and
				// the first bytes of its payload.
				var h [14]byte
				h[0] = 0x80 | rsv | byte(opBinary)
				h[1] = 0x80 | 127
				n := uint64(DefaultReadLimit - 1)
				for i := range 8 {
					h[2+i] = byte(n >> (56 - 8*i))
				}
				peer.sendRaw(append(h[:], 0x00, 0x05, 0x00, 0xfa))
			}
			time.Sleep(100 * time.Millisecond) // the read goroutines take over
			runtime.GC()
			runtime.ReadMemStats(&after)
			per := (int64(after.HeapInuse) - int64(before.HeapInuse)) / conns
			t.Logf("%d bytes in use per connection", per)
			if per > 256<<10 {
				t.Errorf("a frame header made each connection reserve %d bytes", per)
			}
		})
	}
}
