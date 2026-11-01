package photon

import (
	"encoding/binary"
	"errors"
	"io"
	"log"
	"net"
	"testing"
	"time"
)

type testClient struct {
	t         *testing.T
	conn      *net.UDPConn
	challenge int32
	time      int32
	seq       map[byte]int32
	incoming  map[byte]int32
	frags     map[fragKey]*fragmentSet

	fragmentIn  int
	fragmentOut int

	unseq int32
}

func newTestClient(t *testing.T, addr *net.UDPAddr) *testClient {
	conn, err := net.DialUDP("udp4", nil, addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return &testClient{
		t: t, conn: conn, challenge: 0x5EED1234,
		seq: map[byte]int32{}, incoming: map[byte]int32{}, frags: map[fragKey]*fragmentSet{},
	}
}

func (c *testClient) nextSeq(ch byte) int32 {
	c.seq[ch]++
	return c.seq[ch]
}

func (c *testClient) send(cmds ...Command) {
	if err := c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		c.t.Fatalf("set write deadline: %v", err)
	}
	if _, err := c.conn.Write(BuildDatagram(-1, c.time, c.challenge, cmds)); err != nil {
		c.t.Fatalf("write: %v", err)
	}
}

func (c *testClient) recvDatagram() []Command {
	c.t.Helper()
	buf := make([]byte, 64*1024)
	if err := c.conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		c.t.Fatalf("set read deadline: %v", err)
	}
	n, err := c.conn.Read(buf)
	if err != nil {
		c.t.Fatalf("read: %v", err)
	}
	d, err := ParseDatagram(buf[:n])
	if err != nil {
		c.t.Fatalf("parse datagram (%d bytes: % x): %v", n, buf[:n], err)
	}
	if d.Challenge != c.challenge {
		c.t.Fatalf("server echoed challenge 0x%08x, want 0x%08x", d.Challenge, c.challenge)
	}
	c.dispatch(d.Commands)
	return c.assemble(d.Commands)
}

func (c *testClient) assemble(cmds []Command) []Command {
	c.t.Helper()
	out := make([]Command, 0, len(cmds))
	for _, cmd := range cmds {
		if cmd.Type != CommandSendFragment && cmd.Type != CommandSendFragmentUnseq {
			out = append(out, cmd)
			continue
		}
		c.fragmentIn++
		key := fragKey{cmd.Channel, cmd.StartSeq}
		set := c.frags[key]
		if set == nil {
			if cmd.TotalLength <= 0 || cmd.FragCount <= 0 {
				c.t.Fatalf("bad fragment header count=%d total=%d", cmd.FragCount, cmd.TotalLength)
			}
			set = &fragmentSet{buf: make([]byte, cmd.TotalLength), seen: make(map[int32]bool), count: cmd.FragCount}
			c.frags[key] = set
		}
		start := int(cmd.FragOffset)
		if start+len(cmd.Payload) > len(set.buf) || set.seen[cmd.FragNumber] {
			c.t.Fatalf("fragment %d/%d at %d falls outside %d bytes", cmd.FragNumber, cmd.FragCount, cmd.FragOffset, cmd.TotalLength)
		}
		copy(set.buf[start:], cmd.Payload)
		set.seen[cmd.FragNumber] = true
		if int32(len(set.seen)) < set.count {
			continue
		}
		delete(c.frags, key)
		out = append(out, Command{
			Type: CommandSendReliable, Channel: cmd.Channel, Flags: cmd.Flags,
			ReliableSeq: cmd.ReliableSeq, Payload: set.buf,
		})
	}
	return out
}

func (c *testClient) dispatch(cmds []Command) {
	c.t.Helper()
	for _, cmd := range cmds {
		if cmd.Flags&1 == 0 || cmd.Type == CommandAck || cmd.Type == CommandAckUnsequenced || cmd.Type == CommandVerifyConnect {
			continue
		}
		want := c.incoming[cmd.Channel] + 1
		if cmd.ReliableSeq != want {
			c.t.Fatalf("channel %d: server sent reliable seq %d while the client waits for %d", cmd.Channel, cmd.ReliableSeq, want)
		}
		c.incoming[cmd.Channel] = cmd.ReliableSeq
	}
}

func (c *testClient) expectCommand(typ byte) Command {
	c.t.Helper()
	for i := 0; i < 8; i++ {
		cmds := c.recvDatagram()
		for _, cmd := range cmds {
			if cmd.Type == typ {
				return cmd
			}
		}
	}
	c.t.Fatalf("never received command type %d", typ)
	return Command{}
}

func startTestServer(t *testing.T, master string) *Server {
	t.Helper()
	ns := NewNameServer(Config{ListenAddr: "127.0.0.1:0"}, "eu", master, NewTokenStore(), log.New(io.Discard, "", 0))
	srv := ns.Server()
	if err := srv.listen(); err != nil {
		t.Fatalf("listen: %v", err)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.serve() }()
	t.Cleanup(func() {
		srv.conn.Close()
		if err := <-errCh; err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("serve ended: %v", err)
		}
	})
	return srv
}

func (c *testClient) sendOperation(aesKey []byte, body []byte) {
	c.t.Helper()
	msgType := MessageOperation
	if aesKey != nil {
		enc, err := EncryptPayload(aesKey, body)
		if err != nil {
			c.t.Fatalf("encrypt: %v", err)
		}
		msgType |= 0x80
		body = enc
	}
	payload := Message(msgType, body)
	if len(payload) <= fragmentSize {
		c.send(Command{
			Type: CommandSendReliable, Channel: 0, Flags: 1, Reserved: 4,
			ReliableSeq: c.nextSeq(0), Payload: payload,
		})
		return
	}
	count := (len(payload) + fragmentSize - 1) / fragmentSize
	c.fragmentOut += count
	start := c.nextSeq(0)
	for i := 0; i < count; i++ {
		offset := i * fragmentSize
		chunk := payload[offset:]
		if len(chunk) > fragmentSize {
			chunk = chunk[:fragmentSize]
		}
		c.send(Command{
			Type: CommandSendFragment, Channel: 0, Flags: 1, Reserved: 4,
			ReliableSeq: start + int32(i), StartSeq: start,
			FragCount: int32(count), FragNumber: int32(i),
			TotalLength: int32(len(payload)), FragOffset: int32(offset),
			Payload: chunk,
		})
	}
	c.seq[0] = start + int32(count) - 1
}

func (c *testClient) sendUnsequenced(aesKey []byte, body []byte) {
	c.t.Helper()
	msgType := MessageOperation
	if aesKey != nil {
		enc, err := EncryptPayload(aesKey, body)
		if err != nil {
			c.t.Fatalf("encrypt: %v", err)
		}
		msgType |= 0x80
		body = enc
	}
	c.unseq++
	c.send(Command{
		Type: CommandSendReliableUnseq, Channel: 0, Flags: 3, Reserved: 4,
		ReliableSeq: c.unseq, Payload: Message(msgType, body),
	})
}

func (c *testClient) roundTrip(aesKey []byte, body []byte) OpResponse {
	c.t.Helper()
	c.sendOperation(aesKey, body)
	cmd := c.expectCommand(CommandSendReliable)
	typ, enc := MessageType(cmd.Payload)
	if typ != MessageOperationResp {
		c.t.Fatalf("response message type = %d, want operation response", typ)
	}
	if enc != (aesKey != nil) {
		c.t.Fatalf("response encrypted = %v (keys established = %v)", enc, aesKey != nil)
	}
	payload := MessageBody(cmd.Payload)
	if enc {
		plain, err := DecryptPayload(aesKey, payload)
		if err != nil {
			c.t.Fatalf("decrypt response: %v", err)
		}
		payload = plain
	}
	resp, err := DecodeOperationResponse(payload)
	if err != nil {
		c.t.Fatalf("decode response: %v", err)
	}
	return resp
}

func (c *testClient) connect(appID string) {
	c.t.Helper()
	connectPayload := make([]byte, 32)
	binary.BigEndian.PutUint16(connectPayload[0:2], uint16(0))
	c.send(Command{Type: CommandConnect, Channel: 255, Flags: 1, Reserved: 4, ReliableSeq: c.nextSeq(255), Payload: connectPayload})

	verify := c.expectCommand(CommandVerifyConnect)
	if verify.Channel != 255 || verify.Flags&1 == 0 {
		c.t.Fatalf("verify connect: channel=%d flags=%d", verify.Channel, verify.Flags)
	}
	if got := int16(binary.BigEndian.Uint16(verify.Payload[0:2])); got != 1 {
		c.t.Fatalf("assigned peer id = %d, want 1", got)
	}

	initBody := make([]byte, 39)
	initBody[0] = 1
	initBody[1] = 8
	copy(initBody[7:], []byte(appID))
	c.send(Command{
		Type: CommandSendReliable, Channel: 0, Flags: 1, Reserved: 4,
		ReliableSeq: c.nextSeq(0), Payload: Message(MessageInit, initBody),
	})

	initResp := c.expectCommand(CommandSendReliable)
	if typ, enc := MessageType(initResp.Payload); typ != MessageInitResponse || enc {
		c.t.Fatalf("init response: type=%d encrypted=%v", typ, enc)
	}
	if initResp.Channel != 0 || initResp.ReliableSeq != 1 {
		c.t.Fatalf("init response on ch=%d seq=%d, want ch=0 seq=1", initResp.Channel, initResp.ReliableSeq)
	}
}

func (c *testClient) establishKeys() []byte {
	c.t.Helper()
	clientDH, err := NewDHKey()
	if err != nil {
		c.t.Fatalf("client DH: %v", err)
	}
	c.send(Command{
		Type: CommandSendReliable, Channel: 0, Flags: 1, Reserved: 4,
		ReliableSeq: c.nextSeq(0),
		Payload:     Message(MessageInternalOpReq, EncodeOperationRequest(OpInitCrypto, []Param{{Key: 1, Value: clientDH.Public}})),
	})

	dhResp := c.expectCommand(CommandSendReliable)
	if typ, enc := MessageType(dhResp.Payload); typ != MessageInternalOpResp || enc {
		c.t.Fatalf("key exchange reply type=%d encrypted=%v, want plaintext internal op response", typ, enc)
	}
	op, err := DecodeOperationResponse(MessageBody(dhResp.Payload))
	if err != nil {
		c.t.Fatalf("decode key exchange response: %v", err)
	}
	if op.ReturnCode != 0 {
		c.t.Fatalf("key exchange return code = %d", op.ReturnCode)
	}
	serverPub, ok := op.Params[1].([]byte)
	if !ok || len(serverPub) == 0 {
		c.t.Fatalf("key exchange response has no server public key: %v", op.Params)
	}
	aesKey, err := clientDH.SharedSecretKey(serverPub)
	if err != nil {
		c.t.Fatalf("derive shared key: %v", err)
	}
	return aesKey
}

func (c *testClient) connectAndEncrypt(appID string) []byte {
	c.t.Helper()
	c.connect(appID)
	return c.establishKeys()
}

func TestNameServerHandshake(t *testing.T) {
	const master = "127.0.0.1:27017"
	srv := startTestServer(t, master)
	addr := srv.conn.LocalAddr().(*net.UDPAddr)
	cl := newTestClient(t, addr)
	aesKey := cl.connectAndEncrypt("007fb385-31ff-490a-bb4d-b5740f5602b9")

	resp := cl.roundTrip(aesKey, EncodeOperationRequest(OpGetRegions, []Param{
		{Key: 224, Value: "007fb385-31ff-490a-bb4d-b5740f5602b9"},
	}))
	if resp.Code != OpGetRegions || resp.ReturnCode != 0 {
		t.Fatalf("regions response op=%d code=%d", resp.Code, resp.ReturnCode)
	}
	codes, _ := resp.Params[210].([]string)
	addrs, _ := resp.Params[230].([]string)
	if len(codes) != 1 || codes[0] != "eu" || len(addrs) != 1 || addrs[0] != master {
		t.Fatalf("regions params: 210=%v 230=%v", codes, addrs)
	}

	authResp := cl.roundTrip(aesKey, EncodeOperationRequest(OpAuthenticate, []Param{
		{Key: 224, Value: "007fb385-31ff-490a-bb4d-b5740f5602b9"},
		{Key: 220, Value: "v1.2.3"},
		{Key: 210, Value: "eu"},
		{Key: 225, Value: "76561198000000000"},
		{Key: 217, Value: byte(1)},
		{Key: 214, Value: []byte("steam-ticket-bytes")},
	}))
	if authResp.Code != OpAuthenticate || authResp.ReturnCode != 0 {
		t.Fatalf("auth response op=%d code=%d", authResp.Code, authResp.ReturnCode)
	}
	if got, _ := authResp.Params[230].(string); got != master {
		t.Fatalf("auth master address = %q, want %q", got, master)
	}
	token, _ := authResp.Params[221].([]byte)
	if len(token) != 16 {
		t.Fatalf("auth token = % x, want 16 bytes", token)
	}
	if got, _ := authResp.Params[225].(string); got != "76561198000000000" {
		t.Fatalf("auth user id = %q", got)
	}
}

func TestNameServerTicketCarriesAppId(t *testing.T) {
	const voiceApp = "1e5cb1a4-2b7c-4a55-9a3f-6d2c8f0b4a11"
	srv := startTestServer(t, "127.0.0.1:27017")
	ns := srv.Shared().(*NameServer)

	cl := newTestClient(t, srv.conn.LocalAddr().(*net.UDPAddr))
	aesKey := cl.connectAndEncrypt("NameServer")
	cl.roundTrip(aesKey, EncodeOperationRequest(OpGetRegions, []Param{{Key: ParamApplicationID, Value: voiceApp}}))
	auth := cl.roundTrip(aesKey, EncodeOperationRequest(OpAuthenticate, []Param{
		{Key: ParamApplicationID, Value: voiceApp},
		{Key: ParamAppVersion, Value: "1.24_2.43"},
		{Key: ParamUserId, Value: "76561198000000000"},
	}))
	token, _ := auth.Params[ParamToken].([]byte)
	if len(token) == 0 {
		t.Fatal("authenticate returned no token")
	}
	ticket, ok := ns.tokens.Lookup(token)
	if !ok {
		t.Fatalf("token %x is not in the store", token)
	}
	if ticket.AppID != voiceApp {
		t.Fatalf("ticket appId = %q, want the app from parameter 224 (%q)", ticket.AppID, voiceApp)
	}
}

func TestOperationResponseLayout(t *testing.T) {
	got := EncodeOperationResponse(230, 0, "", []Param{{Key: 230, Value: "abc"}})
	want := []byte{230, 0, 0, 8, 1, 230, 7, 3, 'a', 'b', 'c'}
	if string(got) != string(want) {
		t.Fatalf("response bytes = % x, want % x", got, want)
	}
}
