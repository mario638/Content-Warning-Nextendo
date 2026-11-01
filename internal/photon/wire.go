package photon

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
)

const (
	CommandAck               byte = 1
	CommandConnect           byte = 2
	CommandVerifyConnect     byte = 3
	CommandDisconnect        byte = 4
	CommandPing              byte = 5
	CommandSendReliable      byte = 6
	CommandSendUnreliable    byte = 7
	CommandSendFragment      byte = 8
	CommandSendUnsequenced   byte = 11
	CommandServerTime        byte = 12
	CommandSendReliableUnseq byte = 14
	CommandSendFragmentUnseq byte = 15
	CommandAckUnsequenced    byte = 16

	MessageInit           byte = 0
	MessageInitResponse   byte = 1
	MessageOperation      byte = 2
	MessageOperationResp  byte = 3
	MessageEvent          byte = 4
	MessageDisconnect     byte = 5
	MessageInternalOpReq  byte = 6
	MessageInternalOpResp byte = 7

	udpHeaderSize = 12
	udpSignature  = 0xF3
)

type Command struct {
	Type        byte
	Channel     byte
	Flags       byte
	Reserved    byte
	ReliableSeq int32

	AckSeq int32

	StartSeq    int32
	FragCount   int32
	FragNumber  int32
	TotalLength int32
	FragOffset  int32

	Payload []byte
}

const fragmentSize = 1200 - 12 - 36

type Datagram struct {
	PeerID    int16
	Time      int32
	Challenge int32
	Commands  []Command

	Truncated bool
}

func datagramSummary(buf []byte) string {
	summary := fmt.Sprintf("%d bytes", len(buf))
	if len(buf) >= udpHeaderSize {
		summary = fmt.Sprintf("%s flags=%d count=%d peerID=%d time=%d challenge=0x%08x", summary,
			buf[2], buf[3],
			binary.BigEndian.Uint16(buf[0:2]),
			int32(binary.BigEndian.Uint32(buf[4:8])),
			binary.BigEndian.Uint32(buf[8:12]))
	}
	shown := buf
	if len(shown) > 40 {
		shown = shown[:40]
	}
	return summary + " " + hex.EncodeToString(shown)
}

func ParseDatagram(buf []byte) (Datagram, error) {
	var d Datagram
	if len(buf) < udpHeaderSize {
		return d, fmt.Errorf("datagram too short: %d", len(buf))
	}
	d.PeerID = int16(binary.BigEndian.Uint16(buf[0:2]))
	flags := buf[2]
	count := int(buf[3])
	d.Time = int32(binary.BigEndian.Uint32(buf[4:8]))
	d.Challenge = int32(binary.BigEndian.Uint32(buf[8:12]))
	off := udpHeaderSize
	if flags == 204 {
		off += 4
	}
	if count <= 0 {
		return d, errors.New("datagram has no commands")
	}
	for i := 0; i < count; i++ {
		if off+12 > len(buf) {
			if i == 0 {
				return d, fmt.Errorf("truncated command header: %s", datagramSummary(buf))
			}
			d.Truncated = true
			break
		}
		c := Command{
			Type:        buf[off],
			Channel:     buf[off+1],
			Flags:       buf[off+2],
			Reserved:    buf[off+3],
			ReliableSeq: int32(binary.BigEndian.Uint32(buf[off+8 : off+12])),
		}
		size := int(int32(binary.BigEndian.Uint32(buf[off+4 : off+8])))
		if size < 12 || off+size > len(buf) {
			if i == 0 {
				return d, fmt.Errorf("bad command size %d at %d: %s", size, off, datagramSummary(buf))
			}
			d.Truncated = true
			break
		}
		extra := 0
		switch c.Type {
		case CommandAck, CommandAckUnsequenced:
			extra = 8
			if size < 16 {
				return d, fmt.Errorf("ack command too short: %d", size)
			}
			c.AckSeq = int32(binary.BigEndian.Uint32(buf[off+12 : off+16]))
		case CommandSendUnreliable, CommandSendUnsequenced:
			extra = 4
		case CommandSendFragment, CommandSendFragmentUnseq:
			extra = 20
			if size < 32 {
				return d, fmt.Errorf("fragment header too short: %d", size)
			}
			c.StartSeq = int32(binary.BigEndian.Uint32(buf[off+12 : off+16]))
			c.FragCount = int32(binary.BigEndian.Uint32(buf[off+16 : off+20]))
			c.FragNumber = int32(binary.BigEndian.Uint32(buf[off+20 : off+24]))
			c.TotalLength = int32(binary.BigEndian.Uint32(buf[off+24 : off+28]))
			c.FragOffset = int32(binary.BigEndian.Uint32(buf[off+28 : off+32]))
		}
		payloadLen := size - 12 - extra
		if payloadLen < 0 {
			return d, fmt.Errorf("bad payload length %d", payloadLen)
		}
		if payloadLen > 0 {
			c.Payload = append([]byte(nil), buf[off+12+extra:off+size]...)
		}
		d.Commands = append(d.Commands, c)
		off += size
	}
	return d, nil
}

func BuildDatagram(peerID int16, now, challenge int32, cmds []Command) []byte {
	out := make([]byte, udpHeaderSize, udpHeaderSize+256)
	binary.BigEndian.PutUint16(out[0:2], uint16(peerID))
	out[2] = 0
	out[3] = byte(len(cmds))
	binary.BigEndian.PutUint32(out[4:8], uint32(now))
	binary.BigEndian.PutUint32(out[8:12], uint32(challenge))
	for _, c := range cmds {
		headerExtra := 0
		switch c.Type {
		case CommandSendFragment, CommandSendFragmentUnseq:
			headerExtra = 20
		}
		size := 12 + headerExtra + len(c.Payload)
		hdr := make([]byte, 12+headerExtra)
		hdr[0] = c.Type
		hdr[1] = c.Channel
		hdr[2] = c.Flags
		hdr[3] = c.Reserved
		binary.BigEndian.PutUint32(hdr[4:8], uint32(size))
		binary.BigEndian.PutUint32(hdr[8:12], uint32(c.ReliableSeq))
		if headerExtra == 20 {
			binary.BigEndian.PutUint32(hdr[12:16], uint32(c.StartSeq))
			binary.BigEndian.PutUint32(hdr[16:20], uint32(c.FragCount))
			binary.BigEndian.PutUint32(hdr[20:24], uint32(c.FragNumber))
			binary.BigEndian.PutUint32(hdr[24:28], uint32(c.TotalLength))
			binary.BigEndian.PutUint32(hdr[28:32], uint32(c.FragOffset))
		}
		out = append(out, hdr...)
		out = append(out, c.Payload...)
	}
	return out
}

func NewReliable(channel byte, seq int32, payload []byte) Command {
	return Command{Type: CommandSendReliable, Channel: channel, Flags: 1, Reserved: 4, ReliableSeq: seq, Payload: payload}
}

func NewVerifyConnect(seq int32, peerID int16) Command {
	payload := make([]byte, 32)
	binary.BigEndian.PutUint16(payload[0:2], uint16(peerID))
	return Command{Type: CommandVerifyConnect, Channel: 255, Flags: 1, Reserved: 4, ReliableSeq: seq, Payload: payload}
}

func NewAck(channel byte, ackSeq, sentTime int32, unsequenced bool) Command {
	typ := CommandAck
	if unsequenced {
		typ = CommandAckUnsequenced
	}
	payload := make([]byte, 8)
	binary.BigEndian.PutUint32(payload[0:4], uint32(ackSeq))
	binary.BigEndian.PutUint32(payload[4:8], uint32(sentTime))
	return Command{Type: typ, Channel: channel, Flags: 0, Reserved: 4, Payload: payload}
}

func Message(msgType byte, body ...[]byte) []byte {
	out := []byte{udpSignature, msgType}
	for _, b := range body {
		out = append(out, b...)
	}
	return out
}

func MessageType(payload []byte) (byte, bool) {
	if len(payload) < 2 || payload[0] != udpSignature {
		return 0, false
	}
	return payload[1] & 0x7F, payload[1]&0x80 != 0
}

func MessageBody(payload []byte) []byte {
	if len(payload) < 2 {
		return nil
	}
	return payload[2:]
}
