package nwws

import (
	"bytes"
	"compress/flate"
	"net"
	"strings"
	"testing"
	"time"
)

// BenchmarkReadMemory compares the read memory policies: Read and ReadInto
// of plain and compressed messages, which a server peer sends to the
// client side as fast as it can, as in BenchmarkReadThroughput and
// BenchmarkReadCompressed. ReadInto passes back the buffer it got, so it
// reads into memory with room once warm; the policy then matters only for
// messages read ahead into memory of the connection's own, from 64 KiB up
// to 256 KiB. Compressed messages are compressible text.
//
// Compare the policies interleaved, as their differences are a few per
// cent: run one policy's sub-benchmark at a time, alternating.
func BenchmarkReadMemory(b *testing.B) {
	for _, policy := range readMemoryPolicies {
		for _, compress := range []bool{false, true} {
			for _, api := range []struct {
				name string
				into bool
			}{{"Read", false}, {"ReadInto", true}} {
				for _, size := range readBenchSizes {
					name := "policy=" + strings.ToLower(strings.TrimPrefix(policy.String(), "ReadMemory")) +
						"/" + map[bool]string{false: "plain", true: "compressed"}[compress] +
						"/" + api.name + "/" + size.name
					b.Run(name, func(b *testing.B) {
						c, peer := readMemoryBenchConn(b, policy, compress)
						var wire bytes.Buffer
						fw := frameWriter{w: &wire, server: true}
						payload := make([]byte, size.n)
						rsv := byte(0)
						if compress {
							fw.rsv, rsv = rsv1Bit, rsv1Bit
							payload = referenceDeflate(b, flate.BestSpeed, compressibleText(size.n))
						}
						perBatch := max(1, (64<<10)/len(payload))
						for range perBatch {
							if err := fw.writeFrame(true, rsv, opBinary, payload); err != nil {
								b.Fatal(err)
							}
						}
						benchRead(b, c, peer, wire.Bytes(), perBatch, size.n, api.into)
					})
				}
			}
		}
	}
}

// readMemoryBenchConn returns the client side of a loopback connection
// with policy, compressed without context takeover when compress is set,
// and the server side's network connection for the peer.
func readMemoryBenchConn(b *testing.B, policy ReadMemoryPolicy, compress bool) (*Conn, net.Conn) {
	b.Helper()
	server, client := loopbackPair(b)
	cfg := connConfig{readLimit: 2 << 20, closeTimeout: time.Second, readMemory: policy}
	if compress {
		cfg.deflate = &deflateConfig{threshold: 64, level: flate.BestSpeed, writeWindowBits: maxWindowBits}
	}
	c := newConn(client, false, "", cfg)
	b.Cleanup(func() {
		_ = server.Close()
		c.closeNow(ErrClosed)
		c.wait()
	})
	return c, server
}
