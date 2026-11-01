package photon

import (
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
	"time"
)

type Logic interface {
	Name() string
	OnInit(p *Peer, protocol string, appID string)
	OnEncryptionReady(p *Peer)
	OnOperation(p *Peer, req OpRequest) error
	OnDisconnect(p *Peer)
}

type Config struct {
	ListenAddr string
	Verbose    bool
	Trace      bool
}

type Server struct {
	cfg    Config
	logic  Logic
	conn   *net.UDPConn
	log    *log.Logger
	start  time.Time
	peers  map[string]*Peer
	shared any

	statsMu sync.Mutex
	stats   map[string]*statEntry
}

type Peer struct {
	addr      *net.UDPAddr
	key       string
	challenge int32
	seq       map[byte]int32
	dh        *DHKey
	aesKey    []byte

	fragments map[fragKey]*fragmentSet

	encryptionReady bool

	appID       string
	appVersion  string
	userID      string
	nickname    string
	region      string
	actorNumber int32
	lobby       string

	state       string
	pendingRoom string
	room        *Room
	joined      bool

	groups map[string]bool
}

const defaultGroup = ""

func (p *Peer) inGroup(group string) bool {
	if group == defaultGroup {
		return true
	}
	return p.groups[group]
}

func NewServer(cfg Config, logic Logic, logger *log.Logger) *Server {
	return &Server{
		cfg:    cfg,
		logic:  logic,
		log:    logger,
		start:  time.Now(),
		peers:  make(map[string]*Peer),
		shared: logic,
		stats:  make(map[string]*statEntry),
	}
}

const statWindow = time.Second

type statEntry struct {
	count    int
	reported bool
	detail   string
	last     time.Time
}

func (s *Server) Statf(key, format string, args ...any) {
	if !s.cfg.Verbose || s.log == nil {
		return
	}
	detail := fmt.Sprintf(format, args...)
	now := time.Now()

	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	if s.stats == nil {
		s.stats = make(map[string]*statEntry)
	}
	e := s.stats[key]
	if e == nil {
		e = &statEntry{last: now.Add(-statWindow)}
		s.stats[key] = e
	}
	e.count++
	e.detail = detail
	if e.reported && now.Sub(e.last) < statWindow {
		return
	}
	s.log.Printf("%s | %s: %s (%d in %s)", s.logic.Name(), key, e.detail, e.count, now.Sub(e.last).Round(time.Millisecond))
	e.count = 0
	e.last = now
	e.reported = true
}

func (s *Server) Shared() any { return s.shared }

func (s *Server) ListenAndServe() error {
	if err := s.Listen(); err != nil {
		return err
	}
	return s.Serve()
}

func (s *Server) Listen() error { return s.listen() }

func (s *Server) Serve() error { return s.serve() }

func (s *Server) Name() string { return s.logic.Name() }

func (s *Server) Addr() string {
	if s.conn == nil {
		return ""
	}
	return s.conn.LocalAddr().String()
}

func (s *Server) listen() error {
	addr, err := net.ResolveUDPAddr("udp4", s.cfg.ListenAddr)
	if err != nil {
		return err
	}
	conn, err := net.ListenUDP("udp4", addr)
	if err != nil {
		return err
	}
	s.conn = conn
	s.log.Printf("%s listening on %s", s.logic.Name(), conn.LocalAddr())
	return nil
}

func (s *Server) serve() error {
	buf := make([]byte, 64*1024)
	for {
		n, peer, err := s.conn.ReadFromUDP(buf)
		if err != nil {
			return err
		}
		packet := append([]byte(nil), buf[:n]...)
		if isRegionPing(packet) {
			s.echoRegionPing(peer, packet)
			continue
		}
		if err := s.handleDatagram(peer, packet); err != nil {
			s.log.Printf("%s %s: %v", s.logic.Name(), peer, err)
		}
	}
}

const regionPingLength = 13

func isRegionPing(buf []byte) bool {
	if len(buf) != regionPingLength {
		return false
	}
	for _, b := range buf[:regionPingLength-1] {
		if b != 0x7d {
			return false
		}
	}
	return true
}

func (s *Server) echoRegionPing(addr *net.UDPAddr, packet []byte) {
	if _, err := s.conn.WriteToUDP(packet, addr); err != nil {
		s.log.Printf("%s: region ping echo: %v", addr, err)
		return
	}
	s.Statf(addr.String()+" region ping", "answered %d-byte probe %x", len(packet), packet)
}

func (s *Server) Close() error {
	if s.conn != nil {
		return s.conn.Close()
	}
	return nil
}

func (s *Server) now() int32 {
	return int32(time.Since(s.start).Milliseconds())
}

func (s *Server) peer(addr *net.UDPAddr) *Peer {
	key := addr.String()
	p := s.peers[key]
	if p == nil {
		p = &Peer{addr: addr, key: key, seq: make(map[byte]int32), fragments: make(map[fragKey]*fragmentSet)}
		s.peers[key] = p
	}
	return p
}

func (s *Server) nextSeq(p *Peer, channel byte) int32 {
	p.seq[channel]++
	return p.seq[channel]
}

const maxMessageSize = 1 << 20

type fragKey struct {
	channel byte
	start   int32
}

type fragmentSet struct {
	buf   []byte
	seen  map[int32]bool
	count int32
}

func (p *Peer) addFragment(cmd Command) ([]byte, bool) {
	key := fragKey{cmd.Channel, cmd.StartSeq}
	set := p.fragments[key]
	if set == nil {
		if cmd.TotalLength <= 0 || cmd.TotalLength > maxMessageSize || cmd.FragCount <= 0 {
			return nil, false
		}
		set = &fragmentSet{buf: make([]byte, cmd.TotalLength), seen: make(map[int32]bool), count: cmd.FragCount}
		p.fragments[key] = set
	}
	start := int(cmd.FragOffset)
	if start < 0 || start+len(cmd.Payload) > len(set.buf) || set.seen[cmd.FragNumber] {
		return nil, false
	}
	copy(set.buf[start:], cmd.Payload)
	set.seen[cmd.FragNumber] = true
	if int32(len(set.seen)) < set.count {
		return nil, false
	}
	delete(p.fragments, key)
	return set.buf, true
}

func (s *Server) sendReliableMessage(p *Peer, payload []byte) {
	if len(payload) <= fragmentSize {
		s.send(p, NewReliable(0, s.nextSeq(p, 0), payload))
		return
	}
	count := (len(payload) + fragmentSize - 1) / fragmentSize
	start := s.nextSeq(p, 0)
	for i := 0; i < count; i++ {
		offset := i * fragmentSize
		chunk := payload[offset:]
		if len(chunk) > fragmentSize {
			chunk = chunk[:fragmentSize]
		}
		s.send(p, Command{
			Type: CommandSendFragment, Channel: 0, Flags: 1, Reserved: 4,
			ReliableSeq: start + int32(i), StartSeq: start,
			FragCount: int32(count), FragNumber: int32(i),
			TotalLength: int32(len(payload)), FragOffset: int32(offset),
			Payload: chunk,
		})
	}
	p.seq[0] = start + int32(count) - 1
}

func (s *Server) send(p *Peer, cmds ...Command) {
	packet := BuildDatagram(1, s.now(), p.challenge, cmds)
	if s.cfg.Trace {
		for _, c := range cmds {
			s.log.Printf("%s    -> cmd type=%d ch=%d flags=%d seq=%d payload=%d", p.key, c.Type, c.Channel, c.Flags, c.ReliableSeq, len(c.Payload))
		}
		s.log.Printf("%s -> %d bytes", p.key, len(packet))
	}
	if _, err := s.conn.WriteToUDP(packet, p.addr); err != nil {
		s.log.Printf("%s: send: %v", p.key, err)
	}
}

func (s *Server) handleDatagram(addr *net.UDPAddr, buf []byte) error {
	d, err := ParseDatagram(buf)
	if err != nil {
		return err
	}
	p := s.peer(addr)
	if d.Challenge != 0 {
		p.challenge = d.Challenge
	}
	if s.cfg.Trace {
		s.log.Printf("%s <- %d bytes, %d commands (time=%d challenge=0x%08x)", p.key, len(buf), len(d.Commands), d.Time, d.Challenge)
	}
	if d.Truncated {
		s.log.Printf("%s | header promises more commands than the packet holds: %s", p.key, datagramSummary(buf))
	}
	for _, cmd := range d.Commands {
		if s.cfg.Trace {
			s.log.Printf("%s    cmd type=%d ch=%d flags=%d seq=%d payload=%d", p.key, cmd.Type, cmd.Channel, cmd.Flags, cmd.ReliableSeq, len(cmd.Payload))
		}
		if cmd.Flags&1 != 0 && cmd.Type != CommandAck && cmd.Type != CommandAckUnsequenced {
			s.send(p, NewAck(cmd.Channel, cmd.ReliableSeq, d.Time, cmd.Flags&2 != 0))
		}
		switch cmd.Type {
		case CommandConnect:
			s.send(p, NewVerifyConnect(s.nextSeq(p, 255), 1))
		case CommandDisconnect:
			s.logic.OnDisconnect(p)
			delete(s.peers, p.key)
			return nil
		case CommandSendReliable, CommandSendUnreliable, CommandSendUnsequenced, CommandSendReliableUnseq:
			if cmd.Flags&2 != 0 {
				s.Statf(p.key+" unsequenced", "%d-byte frame, command type %d", len(cmd.Payload), cmd.Type)
			}
			if err := s.handleMessage(p, cmd.Payload); err != nil {
				s.log.Printf("%s %s: %v", s.logic.Name(), p.key, err)
			}
		case CommandSendFragment, CommandSendFragmentUnseq:
			full, ok := p.addFragment(cmd)
			if !ok {
				continue
			}
			if err := s.handleMessage(p, full); err != nil {
				s.log.Printf("%s %s: %v", s.logic.Name(), p.key, err)
			}
		default:
		}
	}
	return nil
}

func (s *Server) handleMessage(p *Peer, payload []byte) error {
	msgType, encrypted := MessageType(payload)
	body := MessageBody(payload)
	if s.cfg.Trace {
		s.log.Printf("%s    message type=%d encrypted=%v body=%d", p.key, msgType, encrypted, len(body))
	}
	if encrypted {
		if p.aesKey == nil {
			return errors.New("encrypted message before key exchange")
		}
		plain, err := DecryptPayload(p.aesKey, body)
		if err != nil {
			return fmt.Errorf("decrypt: %w", err)
		}
		body = plain
	}
	switch msgType {
	case MessageInit:
		return s.handleInit(p, body)
	case MessageInternalOpReq:
		return s.handleKeyExchange(p, body)
	case MessageOperation:
		req, err := DecodeOperationRequest(body)
		if err != nil {
			return fmt.Errorf("operation: %w", err)
		}
		return s.logic.OnOperation(p, req)
	case MessageInitResponse, MessageOperationResp, MessageEvent, MessageDisconnect, MessageInternalOpResp:
		return nil
	default:
		return fmt.Errorf("unexpected message type %d", msgType)
	}
}

func (s *Server) handleInit(p *Peer, body []byte) error {
	if len(body) < 39 {
		return fmt.Errorf("init too short: %d", len(body))
	}
	p.appID = strings.TrimRight(string(body[7:39]), "\x00")
	if body[1] >= 2 {
		p.appVersion = fmt.Sprintf("%d.%d", body[0], body[1])
	}
	s.log.Printf("%s | %s connect protocol=%s appId=%q", s.logic.Name(), p.key, p.appVersion, p.appID)
	s.sendReliableMessage(p, Message(MessageInitResponse))
	s.logic.OnInit(p, p.appVersion, p.appID)
	return nil
}

func (s *Server) handleKeyExchange(p *Peer, body []byte) error {
	req, err := DecodeOperationRequest(body)
	if err != nil {
		return fmt.Errorf("internal op: %w", err)
	}
	if req.Code != OpInitCrypto {
		return fmt.Errorf("unexpected internal op %d", req.Code)
	}
	clientPub, ok := req.Params[1].([]byte)
	if !ok || len(clientPub) == 0 {
		return errors.New("key exchange without client public key")
	}
	dh, err := NewDHKey()
	if err != nil {
		return err
	}
	key, err := dh.SharedSecretKey(clientPub)
	if err != nil {
		return err
	}
	p.dh = dh
	p.aesKey = key
	resp := EncodeOperationResponse(OpInitCrypto, 0, "", []Param{{Key: 1, Value: dh.Public}})
	s.sendReliableMessage(p, Message(MessageInternalOpResp, resp))
	p.encryptionReady = true
	s.logic.OnEncryptionReady(p)
	return nil
}

func (s *Server) SendOperationResponse(p *Peer, op byte, returnCode int16, debug string, params []Param) {
	s.sendReliableMessage(p, s.wrap(MessageOperationResp, EncodeOperationResponse(op, returnCode, debug, params), p))
}

func (s *Server) SendEvent(p *Peer, code byte, sender int32, params []Param) {
	s.sendReliableMessage(p, s.wrap(MessageEvent, EncodeEvent(code, sender, params), p))
}

func (s *Server) wrap(msgType byte, body []byte, p *Peer) []byte {
	if p.encryptionReady {
		enc, err := EncryptPayload(p.aesKey, body)
		if err != nil {
			s.log.Printf("%s: encrypt: %v", p.key, err)
			return Message(msgType, body)
		}
		return Message(msgType|0x80, enc)
	}
	return Message(msgType, body)
}
