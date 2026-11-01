package photon

import (
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
)

func TestParseDatagramToleratesOverDeclaredCommandCount(t *testing.T) {
	buf := BuildDatagram(1, 100, 0x22, []Command{NewReliable(0, 7, Message(MessageInitResponse))})
	buf[3] = 2

	d, err := ParseDatagram(buf)
	if err != nil {
		t.Fatalf("over-declared command count rejected: %v", err)
	}
	if len(d.Commands) != 1 {
		t.Fatalf("commands = %d, want the one that fits", len(d.Commands))
	}
	if !d.Truncated {
		t.Error("over-declared count did not flag the datagram as truncated")
	}
	if got := d.Commands[0].ReliableSeq; got != 7 {
		t.Errorf("command seq = %d, want 7", got)
	}
}

func TestParseDatagramRejectQuotesTheRawBytes(t *testing.T) {
	buf := BuildDatagram(1, 100, 0x22, []Command{NewReliable(0, 7, Message(MessageInitResponse))})
	buf = buf[:udpHeaderSize+4]

	_, err := ParseDatagram(buf)
	if err == nil {
		t.Fatal("datagram with no room for a command header was accepted")
	}
	for _, want := range []string{fmt.Sprintf("%d bytes", len(buf)), "flags=", hex.EncodeToString(buf)} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
}
