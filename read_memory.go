package nwws

import "fmt"

// ReadMemoryPolicy is how a connection takes memory for a message while
// its frames arrive: from the length a frame header announces, or from
// the bytes the peer has actually sent. It is set with
// [ConnOptions.ReadMemory].
//
// The trade-off is between large messages and peers that announce more
// than they send. A frame header can announce up to the read limit. A
// peer that sends such a header, and then the payload slowly or never,
// makes the connection hold the memory the policy took for it for as long
// as the connection lives; liveness does not end that, since any byte
// shows the peer alive. No policy removes that risk: a peer can always
// hold a connection open, and the memory of a message it is sending.
// The policies differ in how much memory a peer gets per byte it sends.
// Admission controls bound the rest: authenticate peers before Accept,
// limit connections per peer, and keep ReadLimit as small as the
// application allows.
//
// A buffer passed to [Conn.ReadInto] that has room for the message is
// used as it is, whatever the policy; the policy applies to memory the
// connection takes. For a compressed message, it sets the first guess of
// the decompressed size, which the first frame's length gives.
type ReadMemoryPolicy int

const (
	// ReadMemoryPrefix takes, for a frame that needs new memory, at most
	// 64 KiB when its header arrives, and the rest of the frame in one
	// step once the peer has sent those 64 KiB. A header alone holds at
	// most 64 KiB; a peer that has sent 64 KiB holds up to the read
	// limit. A large message costs one more allocation and a 64 KiB copy.
	// It is the default.
	ReadMemoryPrefix ReadMemoryPolicy = iota

	// ReadMemoryEager takes the whole length a frame header announces
	// when the header arrives, up to the read limit. A large message is
	// read into its final memory at once, with no copy; a header alone
	// holds up to the read limit.
	ReadMemoryEager

	// ReadMemoryGrow takes memory as the payload arrives: at most 4 KiB
	// for a frame's first bytes, then twice as much each time the peer has
	// filled what there is. The memory held stays within about twice what
	// the peer has sent, plus 4 KiB. A large message costs a copy of
	// itself and a few allocations more: measured, whole Reads of plain
	// 64 KiB and 1 MiB messages took about 1.7 times as long as with
	// ReadMemoryPrefix. ReadInto into a buffer with room is not affected.
	ReadMemoryGrow
)

func (p ReadMemoryPolicy) String() string {
	switch p {
	case ReadMemoryPrefix:
		return "ReadMemoryPrefix"
	case ReadMemoryEager:
		return "ReadMemoryEager"
	case ReadMemoryGrow:
		return "ReadMemoryGrow"
	}
	return fmt.Sprintf("ReadMemoryPolicy(%d)", int(p))
}

// growFirst is the most memory ReadMemoryGrow takes for a frame's first
// bytes: the size of the connection's read buffer, so the first read from
// the network fits.
const growFirst = 4 << 10

// valid reports whether p is one of the policies.
func (p ReadMemoryPolicy) valid() bool {
	return p >= ReadMemoryPrefix && p <= ReadMemoryGrow
}
