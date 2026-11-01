package photon

import (
	"errors"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

type session struct {
	t         *testing.T
	client    *testClient
	key       []byte
	responses []OpResponse
	events    []eventInfo
}

type eventInfo struct {
	code   byte
	sender int32
	params map[byte]any
}

func startRealtime(t *testing.T, phase string, cluster *Cluster) *Realtime {
	t.Helper()
	verbose := os.Getenv("PHOTON_TEST_VERBOSE") != ""
	logger := log.New(io.Discard, "", 0)
	if verbose {
		logger = log.New(os.Stdout, phase+" ", 0)
	}
	rt := NewRealtime(Config{ListenAddr: "127.0.0.1:0", Verbose: verbose}, phase, cluster, logger)
	if err := rt.Server().listen(); err != nil {
		t.Fatalf("%s listen: %v", phase, err)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- rt.Server().serve() }()
	t.Cleanup(func() {
		rt.Server().conn.Close()
		if err := <-errCh; err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("%s serve ended: %v", phase, err)
		}
	})
	return rt
}

func joinServer(t *testing.T, rt *Realtime, appID string, token []byte) *session {
	t.Helper()
	addr := rt.Server().conn.LocalAddr().(*net.UDPAddr)
	cl := newTestClient(t, addr)
	s := &session{t: t, client: cl, key: cl.connectAndEncrypt(appID)}
	resp := s.call(OpAuthenticate, []Param{{Key: ParamToken, Value: token}})
	if resp.ReturnCode != 0 {
		t.Fatalf("%s authenticate return code = %d (%s)", rt.phase, resp.ReturnCode, resp.Debug)
	}
	return s
}

func (c *testClient) recvDatagramIdle() []Command {
	c.t.Helper()
	buf := make([]byte, 64*1024)
	if err := c.conn.SetReadDeadline(time.Now().Add(150 * time.Millisecond)); err != nil {
		c.t.Fatalf("set read deadline: %v", err)
	}
	n, err := c.conn.Read(buf)
	if err != nil {
		return nil
	}
	d, err := ParseDatagram(buf[:n])
	if err != nil {
		c.t.Fatalf("parse idle datagram: %v", err)
	}
	c.dispatch(d.Commands)
	return c.assemble(d.Commands)
}

func (s *session) ingest(cmds []Command) {
	s.t.Helper()
	for _, cmd := range cmds {
		if cmd.Type != CommandSendReliable && cmd.Type != CommandSendUnreliable {
			continue
		}
		typ, enc := MessageType(cmd.Payload)
		body := MessageBody(cmd.Payload)
		if enc {
			plain, err := DecryptPayload(s.key, body)
			if err != nil {
				s.t.Fatalf("decrypt: %v", err)
			}
			body = plain
		}
		switch typ {
		case MessageOperationResp:
			resp, err := DecodeOperationResponse(body)
			if err != nil {
				s.t.Fatalf("decode operation response: %v", err)
			}
			s.responses = append(s.responses, resp)
		case MessageEvent:
			off := 1
			params, _, err := readParams(body, &off)
			if err != nil {
				s.t.Fatalf("decode event %d: %v", body[0], err)
			}
			ev := eventInfo{code: body[0], params: params}
			if sender, ok := toInt32(params[senderKey]); ok {
				ev.sender = sender
			}
			s.events = append(s.events, ev)
		}
	}
}

func (s *session) readUntil(take func() bool) {
	s.t.Helper()
	for !take() {
		s.ingest(s.client.recvDatagram())
	}
}

func (s *session) drainIdle() {
	s.t.Helper()
	for {
		cmds := s.client.recvDatagramIdle()
		if cmds == nil {
			return
		}
		s.ingest(cmds)
	}
}

func (s *session) sendOp(op byte, params []Param) {
	s.t.Helper()
	s.client.sendOperation(s.key, EncodeOperationRequest(op, params))
}

func (s *session) call(op byte, params []Param) OpResponse {
	s.t.Helper()
	s.sendOp(op, params)
	var out OpResponse
	s.readUntil(func() bool {
		for i, resp := range s.responses {
			if resp.Code == op {
				out = resp
				s.responses = append(s.responses[:i], s.responses[i+1:]...)
				return true
			}
		}
		return false
	})
	return out
}

func (s *session) takeEvent(code byte) eventInfo {
	s.t.Helper()
	return s.takeEventWhere(code, func(eventInfo) bool { return true })
}

func (s *session) takeEventWhere(code byte, match func(eventInfo) bool) eventInfo {
	s.t.Helper()
	var out eventInfo
	s.readUntil(func() bool {
		for i, ev := range s.events {
			if ev.code == code && match(ev) {
				out = ev
				s.events = append(s.events[:i], s.events[i+1:]...)
				return true
			}
		}
		return false
	})
	return out
}

func mustHashtable(t *testing.T, v any, what string) Hashtable {
	t.Helper()
	h, ok := v.(Hashtable)
	if !ok {
		t.Fatalf("%s = %T, want hashtable", what, v)
	}
	return h
}

func newNSToken(t *testing.T, tokens *TokenStore, userID string) []byte {
	t.Helper()
	return newAppNSToken(t, tokens, appID, userID)
}

func newAppNSToken(t *testing.T, tokens *TokenStore, appID, userID string) []byte {
	t.Helper()
	token, err := tokens.Issue(Ticket{UserID: userID, AppID: appID, Region: "eu"})
	if err != nil {
		t.Fatalf("issue token: %v", err)
	}
	return token
}

const appID = "007fb385-31ff-490a-bb4d-b5740f5602b9"

func TestRoomFlow(t *testing.T) {
	tokens := NewTokenStore()
	cluster := NewCluster(tokens, "", log.New(io.Discard, "", 0))
	master := startRealtime(t, PhaseMaster, cluster)
	game := startRealtime(t, PhaseGame, cluster)
	cluster.gameAddr = game.Server().Addr()

	hostNS := joinServer(t, master, appID, newNSToken(t, tokens, "76561198000000001"))

	roomProps := Hashtable{
		byte(255): int32(4),
		byte(253): true,
		byte(254): true,
		"P":       int32(1),
	}
	create := hostNS.call(OpCreateGame, []Param{
		{Key: ParamRoomName, Value: "test-room"},
		{Key: ParamGameProperties, Value: roomProps},
		{Key: ParamRoomFlags, Value: int32(3)},
	})
	if create.ReturnCode != 0 {
		t.Fatalf("create room code = %d (%s)", create.ReturnCode, create.Debug)
	}
	if addr, _ := create.Params[ParamAddress].(string); addr != cluster.gameAddr {
		t.Fatalf("game address = %q, want %q", addr, cluster.gameAddr)
	}
	if name, _ := create.Params[ParamRoomName].(string); name != "test-room" {
		t.Fatalf("room name = %q", name)
	}
	roomToken, _ := create.Params[ParamToken].([]byte)
	if len(roomToken) == 0 {
		t.Fatalf("no room token in create response: %v", create.Params)
	}

	playerProps := Hashtable{byte(255): "host"}
	host := joinServer(t, game, appID, roomToken)
	entry := host.call(OpCreateGame, []Param{
		{Key: ParamRoomName, Value: "test-room"},
		{Key: ParamActorProperties, Value: playerProps},
		{Key: ParamRoomFlags, Value: int32(3)},
	})
	if entry.ReturnCode != 0 {
		t.Fatalf("game create code = %d (%s)", entry.ReturnCode, entry.Debug)
	}
	actor, _ := toInt32(entry.Params[ParamActorNr])
	if actor != 1 {
		t.Fatalf("creator actor = %d, want 1", actor)
	}
	if list, ok := entry.Params[ParamActorList].(Int32Array); !ok || len(list) != 1 || list[0] != 1 {
		t.Fatalf("actor list = %v", entry.Params[ParamActorList])
	}
	gameProps := mustHashtable(t, entry.Params[ParamGameProperties], "game properties")
	if maxPlayers, _ := toInt32(gameProps[byte(255)]); maxPlayers != 4 {
		t.Fatalf("max players = %v", gameProps[byte(255)])
	}
	if visible, _ := gameProps[byte(254)].(bool); !visible {
		t.Fatal("room should be visible")
	}
	if got, _ := gameProps["P"].(int32); got != 1 {
		t.Fatalf("custom room property P = %v", gameProps["P"])
	}
	actors := mustHashtable(t, entry.Params[ParamActorProperties], "actor properties")
	hostProps := mustHashtable(t, actors[int32(1)], "host actor properties")
	if nick, _ := hostProps[byte(255)].(string); nick != "host" {
		t.Fatalf("host nick = %v", hostProps[byte(255)])
	}

	joinEv := host.takeEvent(EventJoin)
	if joinEv.sender != 1 {
		t.Fatalf("join event sender = %d, want 1", joinEv.sender)
	}
	selfProps := mustHashtable(t, joinEv.params[ParamPlayerProps], "join event props")
	if nick, _ := selfProps[byte(255)].(string); nick != "host" {
		t.Fatalf("join event nick = %v", selfProps[byte(255)])
	}

	guestNS := joinServer(t, master, appID, newNSToken(t, tokens, "76561198000000002"))
	guestNS.call(OpJoinLobby, nil)
	list := guestNS.takeEvent(EventGameList)
	rooms := mustHashtable(t, list.params[ParamGameList], "game list")
	if _, ok := rooms["test-room"]; !ok {
		t.Fatalf("lobby listing misses the room: %v", rooms)
	}
	lobbyRoom := mustHashtable(t, rooms["test-room"], "lobby room props")
	if p, _ := toInt32(lobbyRoom["P"]); p != 1 {
		t.Fatalf("lobby custom property P = %v", lobbyRoom["P"])
	}

	join := guestNS.call(OpJoinGame, []Param{
		{Key: ParamRoomName, Value: "test-room"},
		{Key: ParamActorProperties, Value: Hashtable{byte(255): "guest"}},
	})
	if join.ReturnCode != 0 {
		t.Fatalf("join code = %d (%s)", join.ReturnCode, join.Debug)
	}
	guestToken, _ := join.Params[ParamToken].([]byte)
	guest := joinServer(t, game, appID, guestToken)
	guestEntry := guest.call(OpJoinGame, []Param{
		{Key: ParamRoomName, Value: "test-room"},
		{Key: ParamActorProperties, Value: Hashtable{byte(255): "guest"}},
	})
	if guestEntry.ReturnCode != 0 {
		t.Fatalf("game join code = %d (%s)", guestEntry.ReturnCode, guestEntry.Debug)
	}
	guestActor, _ := toInt32(guestEntry.Params[ParamActorNr])
	if guestActor != 2 {
		t.Fatalf("guest actor = %d, want 2", guestActor)
	}

	rpcPayload := []any{
		"TakePhoto",
		Int32Array{1},
		CustomType{Sub: 2, Data: []byte{0x40, 0x10, 0x00, 0x01}},
		Hashtable{byte(255): int32(7)},
	}
	host.sendOp(OpRaiseEvent, []Param{
		{Key: ParamEventCode, Value: byte(200)},
		{Key: ParamEventData, Value: rpcPayload},
		{Key: ParamEventCache, Value: byte(cacheAdd)},
	})
	got := guest.takeEvent(200)
	if got.sender != 1 {
		t.Fatalf("relayed event sender = %d, want 1", got.sender)
	}
	decoded, ok := got.params[ParamEventData].([]any)
	if !ok || len(decoded) != 4 {
		t.Fatalf("relayed data = %T %v", got.params[ParamEventData], got.params[ParamEventData])
	}
	custom, ok := decoded[2].(CustomType)
	if !ok || custom.Sub != 2 || string(custom.Data) != string(rpcPayload[2].(CustomType).Data) {
		t.Fatalf("custom type not forwarded unchanged: %#v", decoded[2])
	}
	if name, _ := decoded[0].(string); name != "TakePhoto" {
		t.Fatalf("rpc name = %v", decoded[0])
	}
	host.drainIdle()
	for _, ev := range host.events {
		if ev.code == 200 {
			t.Fatalf("sender received its own Others event: %v", host.events)
		}
	}

	lateNS := joinServer(t, master, appID, newNSToken(t, tokens, "76561198000000003"))
	random := lateNS.call(OpJoinRandomGame, []Param{
		{Key: ParamGameProperties, Value: Hashtable{"P": int32(1)}},
	})
	if random.ReturnCode != 0 {
		t.Fatalf("join random code = %d (%s)", random.ReturnCode, random.Debug)
	}
	if name, _ := random.Params[ParamRoomName].(string); name != "test-room" {
		t.Fatalf("join random picked %q", name)
	}
	lateToken, _ := random.Params[ParamToken].([]byte)
	late := joinServer(t, game, appID, lateToken)
	lateEntry := late.call(OpJoinGame, []Param{
		{Key: ParamRoomName, Value: "test-room"},
		{Key: ParamActorProperties, Value: Hashtable{byte(255): "late"}},
	})
	lateActor, _ := toInt32(lateEntry.Params[ParamActorNr])
	if lateActor != 3 {
		t.Fatalf("late joiner actor = %d, want 3", lateActor)
	}
	buffered := late.takeEvent(200)
	if buffered.sender != 1 {
		t.Fatalf("buffered event sender = %d, want 1", buffered.sender)
	}

	host.call(OpLeave, []Param{{Key: ParamIsInactive, Value: false}})
	leaveEv := guest.takeEvent(EventLeave)
	if leaveEv.sender != 1 {
		t.Fatalf("leave event sender = %d, want 1", leaveEv.sender)
	}
	if inactive, _ := leaveEv.params[ParamIsInactive].(bool); inactive {
		t.Fatal("leave event should not mark the player inactive")
	}
	if newMaster, _ := toInt32(leaveEv.params[ParamMasterClient]); newMaster != 2 {
		t.Fatalf("leave event new master = %v, want 2", leaveEv.params[ParamMasterClient])
	}
}

func TestAuthenticateOnceResponseCode(t *testing.T) {
	tokens := NewTokenStore()
	cluster := NewCluster(tokens, "", log.New(io.Discard, "", 0))
	master := startRealtime(t, PhaseMaster, cluster)

	addr := master.Server().conn.LocalAddr().(*net.UDPAddr)
	cl := newTestClient(t, addr)
	s := &session{t: t, client: cl, key: cl.connectAndEncrypt(appID)}
	resp := s.call(OpAuthenticateOnce, []Param{{Key: ParamToken, Value: newNSToken(t, tokens, "76561198000000009")}})
	if resp.Code != OpAuthenticateOnce {
		t.Fatalf("response opcode = %d, want %d", resp.Code, OpAuthenticateOnce)
	}
	if resp.ReturnCode != 0 {
		t.Fatalf("return code = %d (%s)", resp.ReturnCode, resp.Debug)
	}
	if uid, _ := resp.Params[ParamUserId].(string); uid != "76561198000000009" {
		t.Fatalf("user id = %v", resp.Params[ParamUserId])
	}
}

func TestFragmentedEventRelay(t *testing.T) {
	tokens := NewTokenStore()
	cluster := NewCluster(tokens, "", log.New(io.Discard, "", 0))
	master := startRealtime(t, PhaseMaster, cluster)
	game := startRealtime(t, PhaseGame, cluster)
	cluster.gameAddr = game.Server().Addr()

	nsHost := joinServer(t, master, appID, newNSToken(t, tokens, "host"))
	created := nsHost.call(OpCreateGame, []Param{
		{Key: ParamRoomName, Value: "big"},
		{Key: ParamGameProperties, Value: Hashtable{byte(255): int32(4), byte(253): true, byte(254): true}},
	})
	host := joinServer(t, game, appID, created.Params[ParamToken].([]byte))
	host.call(OpCreateGame, []Param{
		{Key: ParamRoomName, Value: "big"},
		{Key: ParamActorProperties, Value: Hashtable{byte(255): "host"}},
	})

	nsGuest := joinServer(t, master, appID, newNSToken(t, tokens, "guest"))
	joined := nsGuest.call(OpJoinGame, []Param{{Key: ParamRoomName, Value: "big"}})
	guest := joinServer(t, game, appID, joined.Params[ParamToken].([]byte))
	guestEntry := guest.call(OpJoinGame, []Param{
		{Key: ParamRoomName, Value: "big"},
		{Key: ParamActorProperties, Value: Hashtable{byte(255): "guest"}},
	})
	if guestEntry.ReturnCode != 0 {
		t.Fatalf("game join = %d (%s)", guestEntry.ReturnCode, guestEntry.Debug)
	}

	blob := strings.Repeat("payload-", 1000)
	host.sendOp(OpRaiseEvent, []Param{
		{Key: ParamEventCode, Value: byte(201)},
		{Key: ParamEventData, Value: []any{blob}},
	})
	got := guest.takeEvent(201)
	data, ok := got.params[ParamEventData].([]any)
	if !ok || len(data) != 1 {
		t.Fatalf("fragmented relay data = %T %v", got.params[ParamEventData], got.params[ParamEventData])
	}
	if s, _ := data[0].(string); s != blob {
		t.Fatalf("fragmented payload changed in transit: %d bytes came back, want %d", len(s), len(blob))
	}
	if host.client.fragmentOut < 2 || guest.client.fragmentIn < 2 {
		t.Fatalf("message did not travel in fragments: %d parts sent, %d parts received",
			host.client.fragmentOut, guest.client.fragmentIn)
	}
}

func TestRoomLimitAndClosedRoom(t *testing.T) {
	tokens := NewTokenStore()
	cluster := NewCluster(tokens, "", log.New(io.Discard, "", 0))
	master := startRealtime(t, PhaseMaster, cluster)
	game := startRealtime(t, PhaseGame, cluster)
	cluster.gameAddr = game.Server().Addr()

	hostNS := joinServer(t, master, appID, newNSToken(t, tokens, "host"))
	small := hostNS.call(OpCreateGame, []Param{
		{Key: ParamRoomName, Value: "trio"},
		{Key: ParamGameProperties, Value: Hashtable{byte(255): int32(3), byte(253): true, byte(254): false}},
	})
	if small.ReturnCode != 0 {
		t.Fatalf("create code = %d (%s)", small.ReturnCode, small.Debug)
	}
	host := joinServer(t, game, appID, small.Params[ParamToken].([]byte))
	host.call(OpCreateGame, []Param{
		{Key: ParamRoomName, Value: "trio"},
		{Key: ParamActorProperties, Value: Hashtable{byte(255): "host"}},
	})

	other := joinServer(t, master, appID, newNSToken(t, tokens, "seeker"))
	none := other.call(OpJoinRandomGame, nil)
	if none.ReturnCode != CodeNoRandomMatch {
		t.Fatalf("join random in invisible room = %d, want %d", none.ReturnCode, CodeNoRandomMatch)
	}

	closed := other.call(OpJoinGame, []Param{{Key: ParamRoomName, Value: "missing-room"}})
	if closed.ReturnCode != CodeGameDoesNotExist {
		t.Fatalf("join missing room = %d, want %d", closed.ReturnCode, CodeGameDoesNotExist)
	}

	for i, nick := range []string{"a", "b"} {
		ns := joinServer(t, master, appID, newNSToken(t, tokens, nick))
		resp := ns.call(OpJoinGame, []Param{{Key: ParamRoomName, Value: "trio"}})
		if resp.ReturnCode != 0 {
			t.Fatalf("join trio (%d) = %d (%s)", i, resp.ReturnCode, resp.Debug)
		}
		player := joinServer(t, game, appID, resp.Params[ParamToken].([]byte))
		player.call(OpJoinGame, []Param{
			{Key: ParamRoomName, Value: "trio"},
			{Key: ParamActorProperties, Value: Hashtable{byte(255): nick}},
		})
	}
	full := joinServer(t, master, appID, newNSToken(t, tokens, "fourth"))
	third := full.call(OpJoinGame, []Param{{Key: ParamRoomName, Value: "trio"}})
	if third.ReturnCode != CodeGameFull {
		t.Fatalf("join full room = %d, want %d", third.ReturnCode, CodeGameFull)
	}
}

func TestSetPropertiesRelay(t *testing.T) {
	tokens := NewTokenStore()
	cluster := NewCluster(tokens, "", log.New(io.Discard, "", 0))
	master := startRealtime(t, PhaseMaster, cluster)
	game := startRealtime(t, PhaseGame, cluster)
	cluster.gameAddr = game.Server().Addr()

	nsA := joinServer(t, master, appID, newNSToken(t, tokens, "a"))
	created := nsA.call(OpCreateGame, []Param{
		{Key: ParamRoomName, Value: "props"},
		{Key: ParamGameProperties, Value: Hashtable{byte(255): int32(4), byte(253): true, byte(254): true}},
	})
	a := joinServer(t, game, appID, created.Params[ParamToken].([]byte))
	a.call(OpCreateGame, []Param{
		{Key: ParamRoomName, Value: "props"},
		{Key: ParamActorProperties, Value: Hashtable{byte(255): "a"}},
	})

	nsB := joinServer(t, master, appID, newNSToken(t, tokens, "b"))
	joined := nsB.call(OpJoinGame, []Param{{Key: ParamRoomName, Value: "props"}})
	b := joinServer(t, game, appID, joined.Params[ParamToken].([]byte))
	b.call(OpJoinGame, []Param{
		{Key: ParamRoomName, Value: "props"},
		{Key: ParamActorProperties, Value: Hashtable{byte(255): "b"}},
	})

	a.call(OpSetProperties, []Param{{Key: ParamProperties, Value: Hashtable{"phase": "recording"}}})
	ev := b.takeEvent(EventProps)
	props := mustHashtable(t, ev.params[ParamProperties], "room props event")
	if got, _ := props["phase"].(string); got != "recording" {
		t.Fatalf("room property event = %v", props)
	}
	if _, hasTarget := ev.params[ParamPropsTargetActor]; hasTarget {
		t.Fatalf("room property change should not carry a target actor: %v", ev.params)
	}

	b.call(OpSetProperties, []Param{
		{Key: ParamProperties, Value: Hashtable{byte(255): "b2"}},
		{Key: ParamActorNr, Value: int32(2)},
	})
	actorEv := a.takeEventWhere(EventProps, func(ev eventInfo) bool {
		_, hasTarget := ev.params[ParamPropsTargetActor]
		return hasTarget
	})
	target, _ := toInt32(actorEv.params[ParamPropsTargetActor])
	if target != 2 {
		t.Fatalf("actor props event target = %v", actorEv.params[ParamPropsTargetActor])
	}
	table := mustHashtable(t, actorEv.params[ParamProperties], "actor props event")
	inner := mustHashtable(t, table[int32(2)], "actor 2 props")
	if nick, _ := inner[byte(255)].(string); nick != "b2" {
		t.Fatalf("actor nick event = %v", inner[byte(255)])
	}

	peek := a.call(OpGetProperties, nil)
	room := mustHashtable(t, peek.Params[ParamGameProperties], "get properties")
	if got, _ := room["phase"].(string); got != "recording" {
		t.Fatalf("room property after set = %v", room)
	}
	allActors := mustHashtable(t, peek.Params[ParamActorProperties], "get actor properties")
	actor2 := mustHashtable(t, allActors[int32(2)], "actor 2 after set")
	if nick, _ := actor2[byte(255)].(string); nick != "b2" {
		t.Fatalf("actor 2 nick after set = %v", actor2[byte(255)])
	}
}

type roomRig struct {
	tokens *TokenStore
	master *Realtime
	game   *Realtime
	host   *session
}

func newRoom(t *testing.T, room string) *roomRig {
	t.Helper()
	tokens := NewTokenStore()
	cluster := NewCluster(tokens, "", log.New(io.Discard, "", 0))
	master := startRealtime(t, PhaseMaster, cluster)
	game := startRealtime(t, PhaseGame, cluster)
	cluster.gameAddr = game.Server().Addr()

	nsHost := joinServer(t, master, appID, newNSToken(t, tokens, "host-"+room))
	created := nsHost.call(OpCreateGame, []Param{
		{Key: ParamRoomName, Value: room},
		{Key: ParamGameProperties, Value: Hashtable{byte(255): int32(4), byte(253): true, byte(254): true}},
	})
	if created.ReturnCode != 0 {
		t.Fatalf("create %s = %d (%s)", room, created.ReturnCode, created.Debug)
	}
	host := joinServer(t, game, appID, created.Params[ParamToken].([]byte))
	host.call(OpCreateGame, []Param{
		{Key: ParamRoomName, Value: room},
		{Key: ParamActorProperties, Value: Hashtable{byte(255): "host"}},
	})
	return &roomRig{tokens: tokens, master: master, game: game, host: host}
}

func (r *roomRig) join(t *testing.T, room, nick, userID string) *session {
	t.Helper()
	ns := joinServer(t, r.master, appID, newNSToken(t, r.tokens, userID))
	joined := ns.call(OpJoinGame, []Param{{Key: ParamRoomName, Value: room}})
	if joined.ReturnCode != 0 {
		t.Fatalf("master join %s = %d (%s)", nick, joined.ReturnCode, joined.Debug)
	}
	player := joinServer(t, r.game, appID, joined.Params[ParamToken].([]byte))
	entry := player.call(OpJoinGame, []Param{
		{Key: ParamRoomName, Value: room},
		{Key: ParamActorProperties, Value: Hashtable{byte(255): nick}},
	})
	if entry.ReturnCode != 0 {
		t.Fatalf("game join %s = %d (%s)", nick, entry.ReturnCode, entry.Debug)
	}
	return player
}

func (s *session) hears(code byte) bool {
	s.t.Helper()
	s.drainIdle()
	for _, ev := range s.events {
		if ev.code == code {
			return true
		}
	}
	return false
}

func TestVoiceInterestGroups(t *testing.T) {
	rig := newRoom(t, "voice")
	alive := rig.join(t, "voice", "alive", "76561198000000101")
	dead := rig.join(t, "voice", "dead", "76561198000000102")

	alive.call(OpChangeGroups, []Param{{Key: ParamGroupsAdd, Value: []byte{1}}})
	dead.call(OpChangeGroups, []Param{{Key: ParamGroupsAdd, Value: []byte{2}}})

	rig.host.sendOp(OpRaiseEvent, []Param{
		{Key: ParamEventCode, Value: byte(202)},
		{Key: ParamEventData, Value: []byte("alive-frame")},
		{Key: ParamGroup, Value: byte(1)},
	})
	frame := alive.takeEvent(202)
	if data, ok := frame.params[ParamEventData].([]byte); !ok || string(data) != "alive-frame" {
		t.Fatalf("group 1 listener got %T %v", frame.params[ParamEventData], frame.params[ParamEventData])
	}
	if dead.hears(202) {
		t.Fatal("group 2 listener heard a group 1 voice frame")
	}

	rig.host.sendOp(OpRaiseEvent, []Param{
		{Key: ParamEventCode, Value: byte(203)},
		{Key: ParamEventData, Value: []byte("default-frame")},
	})
	alive.takeEvent(203)
	dead.takeEvent(203)
}

func TestUnsequencedVoiceFrames(t *testing.T) {
	rig := newRoom(t, "unseq")
	listener := rig.join(t, "unseq", "listener", "76561198000000103")
	listener.call(OpChangeGroups, []Param{{Key: ParamGroupsAdd, Value: []byte{1}}})

	for i, frame := range [][]byte{{1, 2, 3}, {4, 5, 6}} {
		rig.host.client.sendUnsequenced(rig.host.key, EncodeOperationRequest(OpRaiseEvent, []Param{
			{Key: ParamEventCode, Value: byte(205)},
			{Key: ParamEventData, Value: frame},
			{Key: ParamGroup, Value: byte(1)},
		}))

		ack := rig.host.client.expectCommand(CommandAckUnsequenced)
		if ack.AckSeq != int32(i+1) {
			t.Fatalf("ack for voice frame %d covered seq %d, want %d", i, ack.AckSeq, i+1)
		}

		got := listener.takeEvent(205)
		data, ok := got.params[ParamEventData].([]byte)
		if !ok || string(data) != string(frame) {
			t.Fatalf("voice frame %d relayed as %T %v, want %v", i, got.params[ParamEventData], got.params[ParamEventData], frame)
		}
	}
}

const voiceAppID = "app-id-for-voice"

func TestVoiceRoomHasItsOwnNamespace(t *testing.T) {
	rig := newRoom(t, "raid")

	nsVoice := joinServer(t, rig.master, voiceAppID, newAppNSToken(t, rig.tokens, voiceAppID, "voice-host"))
	created := nsVoice.call(OpCreateGame, []Param{
		{Key: ParamRoomName, Value: "raid"},
		{Key: ParamGameProperties, Value: Hashtable{byte(255): int32(4), byte(253): true, byte(254): true}},
	})
	if created.ReturnCode != 0 {
		t.Fatalf("voice create of the game room name = %d (%s)", created.ReturnCode, created.Debug)
	}
	voiceHost := joinServer(t, rig.game, voiceAppID, created.Params[ParamToken].([]byte))
	entry := voiceHost.call(OpCreateGame, []Param{
		{Key: ParamRoomName, Value: "raid"},
		{Key: ParamActorProperties, Value: Hashtable{byte(255): "voice-host"}},
	})
	if entry.ReturnCode != 0 {
		t.Fatalf("voice host enter = %d (%s)", entry.ReturnCode, entry.Debug)
	}
	if actor, _ := toInt32(entry.Params[ParamActorNr]); actor != 1 {
		t.Fatalf("voice host actor = %d, want 1: the voice room counts its own players", actor)
	}

	nsListener := joinServer(t, rig.master, voiceAppID, newAppNSToken(t, rig.tokens, voiceAppID, "voice-listener"))
	joined := nsListener.call(OpJoinGame, []Param{{Key: ParamRoomName, Value: "raid"}})
	if joined.ReturnCode != 0 {
		t.Fatalf("voice join = %d (%s)", joined.ReturnCode, joined.Debug)
	}
	listener := joinServer(t, rig.game, voiceAppID, joined.Params[ParamToken].([]byte))
	listener.call(OpJoinGame, []Param{
		{Key: ParamRoomName, Value: "raid"},
		{Key: ParamActorProperties, Value: Hashtable{byte(255): "voice-listener"}},
	})
	listener.call(OpChangeGroups, []Param{{Key: ParamGroupsAdd, Value: []byte{1}}})

	voiceHost.sendOp(OpRaiseEvent, []Param{
		{Key: ParamEventCode, Value: byte(202)},
		{Key: ParamEventData, Value: []byte("voice-frame")},
		{Key: ParamGroup, Value: byte(1)},
	})
	got := listener.takeEvent(202)
	if data, ok := got.params[ParamEventData].([]byte); !ok || string(data) != "voice-frame" {
		t.Fatalf("voice listener got %T %v", got.params[ParamEventData], got.params[ParamEventData])
	}

	rig.host.sendOp(OpRaiseEvent, []Param{
		{Key: ParamEventCode, Value: byte(204)},
		{Key: ParamEventData, Value: []byte("game-event")},
	})
	if listener.hears(204) {
		t.Fatal("the voice room received an event raised in the game room")
	}
}

func TestReservedVoiceRoomOutlivesTheMasterSocket(t *testing.T) {
	rig := newRoom(t, "raid")

	hostNS := joinServer(t, rig.master, voiceAppID, newAppNSToken(t, rig.tokens, voiceAppID, "voice-host"))
	created := hostNS.call(OpJoinGame, []Param{
		{Key: ParamRoomName, Value: "DPCWH6_voice_"},
		{Key: ParamJoinMode, Value: byte(joinModeCreateIfNotExists)},
	})
	if created.ReturnCode != 0 {
		t.Fatalf("voice join-or-create = %d (%s)", created.ReturnCode, created.Debug)
	}
	hostNS.client.send(Command{Type: CommandDisconnect})
	time.Sleep(50 * time.Millisecond)

	listenerNS := joinServer(t, rig.master, voiceAppID, newAppNSToken(t, rig.tokens, voiceAppID, "voice-listener"))
	joined := listenerNS.call(OpJoinGame, []Param{{Key: ParamRoomName, Value: "DPCWH6_voice_"}})
	if joined.ReturnCode != 0 {
		t.Fatalf("listener join of the reserved room = %d (%s)", joined.ReturnCode, joined.Debug)
	}
	listener := joinServer(t, rig.game, voiceAppID, joined.Params[ParamToken].([]byte))
	entry := listener.call(OpJoinGame, []Param{
		{Key: ParamRoomName, Value: "DPCWH6_voice_"},
		{Key: ParamActorProperties, Value: Hashtable{byte(255): "voice-listener"}},
	})
	if entry.ReturnCode != 0 {
		t.Fatalf("listener enter = %d (%s)", entry.ReturnCode, entry.Debug)
	}

	rejoin := listenerNS.call(OpJoinGame, []Param{
		{Key: ParamRoomName, Value: "no-such-room"},
		{Key: ParamJoinMode, Value: byte(3)},
	})
	if rejoin.ReturnCode != CodeGameDoesNotExist {
		t.Fatalf("rejoin-only of a missing room = %d (%s), want %d", rejoin.ReturnCode, rejoin.Debug, CodeGameDoesNotExist)
	}
}
