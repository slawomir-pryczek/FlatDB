package main

import (
	_ "FlatDB/tests/testenv"
	"testing"

	"github.com/slawomir-pryczek/HSServer/handler_socket2"
)

// Replica can't confirm a packet which it wasn't able to process, because then nobody will know that data is missing.
//
// This checks only the replica. Master (sendData in replication/replica/sender.go) looks only for GUID in the response,
// so it also needs to check if the replica returned "ok"
func TestReplicationBadPacket(t *testing.T) {

	packets := map[string]string{
		"too short":        "\x01",
		"too long":         "\xff\xff\xff\x7f",
		"not compressed":   "\x05\x00\x00\x00\xff\xff\xff\xff\xff",
		"incorrect length": "\x05\x00\x00\x00\x03\x00", // correct deflate stream, 0 bytes
	}
	for name, packet := range packets {
		params := handler_socket2.CreateHSParams()
		params.SetParam("p", packet)
		if ret := (&HandleStore{}).HandleAction("r-client", params); ret == "ok" {
			t.Errorf("%s: packet was rejected, but the replica confirmed it with %q", name, ret)
		}
	}
}
