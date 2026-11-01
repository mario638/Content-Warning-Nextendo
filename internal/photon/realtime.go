package photon

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	PhaseMaster = "master"
	PhaseGame   = "game"

	cacheAdd        byte = 4
	cacheAddGlobal  byte = 5
	cacheRemove     byte = 6
	cacheRemoveLeft byte = 7

	receiverOthers       byte = 0
	receiverAll          byte = 1
	receiverMasterClient byte = 2

	roomFlagSuppressEvents = 4

	defaultLobby = "Default"

	reservationTTL = 60 * time.Second
)

type Cluster struct {
	mu      sync.Mutex
	rooms   map[string]*Room
	lobbies map[string]map[*Peer]bool
	tokens  *TokenStore

	gameAddr string
	log      *log.Logger

	masterSrv *Server
	gameSrv   *Server
}

func NewCluster(tokens *TokenStore, gameAddr string, logger *log.Logger) *Cluster {
	return &Cluster{
		rooms:    make(map[string]*Room),
		lobbies:  make(map[string]map[*Peer]bool),
		tokens:   tokens,
		gameAddr: gameAddr,
		log:      logger,
	}
}

func appKey(app, name string) string { return app + "\x00" + name }

func (c *Cluster) roomLocked(app, name string) *Room { return c.rooms[appKey(app, name)] }

type Realtime struct {
	phase   string
	cluster *Cluster
	srv     *Server
}

func NewRealtime(cfg Config, phase string, cluster *Cluster, logger *log.Logger) *Realtime {
	rt := &Realtime{phase: phase, cluster: cluster}
	rt.srv = NewServer(cfg, rt, logger)
	switch phase {
	case PhaseMaster:
		cluster.masterSrv = rt.srv
	case PhaseGame:
		cluster.gameSrv = rt.srv
	}
	return rt
}

func (rt *Realtime) Server() *Server { return rt.srv }

func (rt *Realtime) Name() string { return rt.phase + " server" }

func (rt *Realtime) OnInit(p *Peer, protocol, appID string) {}

func (rt *Realtime) OnEncryptionReady(p *Peer) {
	rt.srv.log.Printf("%s %s: encryption established", rt.phase, p.key)
}

func (rt *Realtime) OnOperation(p *Peer, req OpRequest) error {
	if req.Code == OpAuthenticate || req.Code == OpAuthenticateOnce {
		return rt.authenticate(p, req)
	}
	if p.state == "" {
		rt.srv.log.Printf("%s %s: operation %d before authenticate", rt.phase, p.key, req.Code)
		rt.reply(p, req.Code, CodeOperationNotAllowed, "authenticate first")
		return nil
	}
	switch req.Code {
	case OpJoinLobby, OpLeaveLobby, OpGetGameList, OpSettings:
		if rt.phase != PhaseMaster {
			return rt.reject(p, req)
		}
		rt.lobbyOperation(p, req)
	case OpCreateGame, OpJoinGame, OpJoinRandomGame:
		if rt.phase == PhaseMaster {
			rt.matchmake(p, req)
		} else {
			rt.enterRoom(p, req)
		}
	case OpRaiseEvent, OpSetProperties, OpGetProperties, OpLeave, OpChangeGroups:
		if rt.phase != PhaseGame || p.room == nil {
			return rt.reject(p, req)
		}
		rt.roomOperation(p, req)
	default:
		rt.srv.log.Printf("%s %s: unhandled operation %d", rt.phase, p.key, req.Code)
		rt.reply(p, req.Code, CodeInvalidOperation, "unknown operation")
	}
	return nil
}

func (rt *Realtime) reject(p *Peer, req OpRequest) error {
	rt.srv.log.Printf("%s %s: operation %d not allowed here", rt.phase, p.key, req.Code)
	rt.reply(p, req.Code, CodeOperationNotAllowed, "operation not allowed on this server")
	return nil
}

func (rt *Realtime) refuse(p *Peer, req OpRequest, name string, code int16, debug string) {
	rt.srv.log.Printf("%s %s: op %d appId=%q room %q -> reject %d (%s)", rt.phase, p.key, req.Code, p.appID, name, code, debug)
	rt.reply(p, req.Code, code, debug)
}

const joinModeCreateIfNotExists = 1

func wantsCreate(req OpRequest) bool {
	mode, ok := toInt32(req.Params[ParamJoinMode])
	return ok && mode == joinModeCreateIfNotExists
}

func (rt *Realtime) reply(p *Peer, op byte, code int16, debug string, params ...Param) {
	rt.srv.SendOperationResponse(p, op, code, debug, params)
}

func (rt *Realtime) authenticate(p *Peer, req OpRequest) error {
	token, _ := req.Params[ParamToken].([]byte)
	ticket, ok := rt.cluster.tokens.Lookup(token)
	if len(token) == 0 || !ok {
		rt.srv.log.Printf("%s %s: Authenticate rejected, unknown token", rt.phase, p.key)
		rt.reply(p, req.Code, CodeInvalidAuthentication, "invalid authentication token")
		return nil
	}
	p.userID = ticket.UserID
	if ticket.AppID != "" {
		p.appID = ticket.AppID
	}
	if rt.phase == PhaseGame && ticket.RoomName == "" {
		rt.srv.log.Printf("%s %s: game connection without a room token", rt.phase, p.key)
		rt.reply(p, req.Code, CodeInvalidAuthentication, "token is not bound to a room")
		return nil
	}
	p.state = rt.phase
	if rt.phase == PhaseGame {
		p.pendingRoom = ticket.RoomName
	}
	rt.srv.log.Printf("%s | %s authenticated userId=%q appId=%q room=%q", rt.phase, p.key, ticket.UserID, p.appID, ticket.RoomName)
	rt.reply(p, req.Code, 0, "", Param{Key: ParamUserId, Value: ticket.UserID})
	return nil
}

func (rt *Realtime) OnDisconnect(p *Peer) {
	switch rt.phase {
	case PhaseMaster:
		rt.cluster.leaveAllLobbies(p)
	case PhaseGame:
		rt.cluster.leaveRoom(p, false)
	}
}

func (rt *Realtime) matchmake(p *Peer, req OpRequest) {
	rt.cluster.mu.Lock()
	defer rt.cluster.mu.Unlock()
	rt.cluster.sweepLocked()

	name, _ := req.Params[ParamRoomName].(string)
	expected, _ := req.Params[ParamGameProperties].(Hashtable)
	app := p.appID

	var room *Room
	switch req.Code {
	case OpCreateGame:
		if name == "" {
			name = generateRoomName()
		}
		room = rt.cluster.roomLocked(app, name)
		if room != nil && room.ActiveCount() > 0 {
			rt.refuse(p, req, name, CodeGameIDExists, "room name already in use")
			return
		}
		if room == nil {
			room = rt.cluster.createRoomLocked(name, req, p)
		}
	case OpJoinGame:
		room = rt.cluster.roomLocked(app, name)
		if room == nil {
			if wantsCreate(req) {
				room = rt.cluster.createRoomLocked(name, req, p)
			} else {
				rt.refuse(p, req, name, CodeGameDoesNotExist, "room does not exist")
				return
			}
		}
		if err := roomEnterError(room); err != 0 {
			rt.refuse(p, req, name, err, "cannot join room")
			return
		}
	case OpJoinRandomGame:
		room = rt.cluster.findRoomLocked(app, expected, req)
		if room == nil {
			if wantsCreate(req) {
				if name == "" {
					name = generateRoomName()
				}
				room = rt.cluster.createRoomLocked(name, req, p)
				room.ApplyRoomProps(expected)
			} else {
				rt.refuse(p, req, name, CodeNoRandomMatch, "no room matches the expected properties")
				return
			}
		}
		name = room.Name
		if err := roomEnterError(room); err != 0 {
			rt.refuse(p, req, name, err, "cannot join room")
			return
		}
	}

	room.Reserved = true
	room.HostAddr = p.key
	token, err := rt.cluster.tokens.Issue(Ticket{UserID: p.userID, AppID: p.appID, Region: p.region, RoomName: name})
	if err != nil {
		rt.reply(p, req.Code, CodeInternalError, "internal error")
		return
	}
	rt.srv.log.Printf("%s %s: op %d appId=%q -> room %q (players %d/%d) -> %s",
		rt.phase, p.key, req.Code, app, name, room.ActiveCount(), room.MaxPlayers, rt.cluster.gameAddr)
	rt.reply(p, req.Code, 0, "",
		Param{Key: ParamAddress, Value: rt.cluster.gameAddr},
		Param{Key: ParamRoomName, Value: name},
		Param{Key: ParamToken, Value: token},
	)
}

func roomEnterError(room *Room) int16 {
	switch {
	case room.IsFull():
		return CodeGameFull
	case !room.IsOpen:
		return CodeGameClosed
	}
	return 0
}

func (c *Cluster) createRoomLocked(name string, req OpRequest, p *Peer) *Room {
	room := NewRoom(name)
	room.App = p.appID
	if props, ok := req.Params[ParamGameProperties].(Hashtable); ok {
		room.ApplyRoomProps(props)
	} else if props, ok := req.Params[ParamProperties].(Hashtable); ok {
		room.ApplyRoomProps(props)
	}
	if flags, ok := toInt32(req.Params[ParamRoomFlags]); ok {
		room.Flags = flags
	}
	if cleanup, ok := req.Params[ParamCleanupCache].(bool); ok {
		room.CleanupCacheOnLeave = cleanup
	}
	if lobby, ok := req.Params[ParamLobbyName].(string); ok && lobby != "" {
		room.Lobby = lobby
	} else {
		room.Lobby = defaultLobby
	}
	room.HostAddr = p.key
	c.rooms[appKey(p.appID, name)] = room
	return room
}

func (c *Cluster) findRoomLocked(app string, expected Hashtable, req OpRequest) *Room {
	names := make([]string, 0, len(c.rooms))
	for name := range c.rooms {
		names = append(names, name)
	}
	sort.Strings(names)
	lobby := defaultLobby
	if v, ok := req.Params[ParamLobbyName].(string); ok && v != "" {
		lobby = v
	}
	for _, key := range names {
		room := c.rooms[key]
		if room.App != app || room.Reserved || room.Lobby != lobby {
			continue
		}
		if room.Matches(expected) && !room.IsFull() {
			return room
		}
	}
	return nil
}

func generateRoomName() string {
	buf := make([]byte, 6)
	if _, err := rand.Read(buf); err != nil {
		return "NewRoom"
	}
	return "NewRoom-" + hex.EncodeToString(buf)
}

func (c *Cluster) sweepLocked() {
	for key, room := range c.rooms {
		if room.unentered() && time.Since(room.createdAt) > reservationTTL {
			delete(c.rooms, key)
			c.log.Printf("expired reservation for room %q", room.Name)
			c.lobbyUpdateLocked(room)
		}
	}
}

func (rt *Realtime) lobbyOperation(p *Peer, req OpRequest) {
	lobby := defaultLobby
	if v, ok := req.Params[ParamLobbyName].(string); ok && v != "" {
		lobby = v
	}
	app := p.appID
	rt.cluster.mu.Lock()
	defer rt.cluster.mu.Unlock()
	switch req.Code {
	case OpJoinLobby:
		key := appKey(app, lobby)
		peers := rt.cluster.lobbies[key]
		if peers == nil {
			peers = make(map[*Peer]bool)
			rt.cluster.lobbies[key] = peers
		}
		peers[p] = true
		p.lobby = lobby
		rt.srv.log.Printf("%s %s: joined lobby %q appId=%q", rt.phase, p.key, lobby, app)
		rt.reply(p, req.Code, 0, "")
		rt.srv.SendEvent(p, EventGameList, 0, []Param{{Key: ParamGameList, Value: rt.cluster.roomsTableLocked(app, lobby)}})
	case OpLeaveLobby:
		if peers := rt.cluster.lobbies[appKey(app, lobby)]; peers != nil {
			delete(peers, p)
		}
		p.lobby = ""
		rt.reply(p, req.Code, 0, "")
	case OpGetGameList:
		rt.reply(p, req.Code, 0, "", Param{Key: ParamGameList, Value: rt.cluster.roomsTableLocked(app, lobby)})
	case OpSettings:
		rt.reply(p, req.Code, 0, "")
	}
}

func (c *Cluster) leaveAllLobbies(p *Peer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, peers := range c.lobbies {
		delete(peers, p)
	}
}

func (c *Cluster) roomsTableLocked(app, lobby string) Hashtable {
	out := Hashtable{}
	for _, room := range c.rooms {
		if room.App != app || room.Reserved || !room.IsVisible || room.Lobby != lobby {
			continue
		}
		out[room.Name] = room.LobbyProperties()
	}
	return out
}

func (c *Cluster) lobbyUpdateLocked(room *Room) {
	if room.Lobby == "" {
		return
	}
	peers := c.lobbies[appKey(room.App, room.Lobby)]
	if len(peers) == 0 {
		return
	}
	table := c.roomsTableLocked(room.App, room.Lobby)
	for p := range peers {
		if c.masterSrv != nil {
			c.masterSrv.SendEvent(p, EventGameListUpdate, 0, []Param{{Key: ParamGameList, Value: table}})
		}
	}
}

func (rt *Realtime) enterRoom(p *Peer, req OpRequest) {
	rt.cluster.mu.Lock()
	defer rt.cluster.mu.Unlock()

	room := rt.cluster.roomLocked(p.appID, p.pendingRoom)
	if room == nil {
		if req.Code == OpCreateGame {
			room = rt.cluster.createRoomLocked(p.pendingRoom, req, p)
			room.Reserved = true
		} else {
			rt.refuse(p, req, p.pendingRoom, CodeGameDoesNotExist, "room does not exist")
			return
		}
	}
	if req.Code == OpCreateGame && room.Count() == 0 {
		if props, ok := req.Params[ParamGameProperties].(Hashtable); ok {
			room.ApplyRoomProps(props)
		}
		if flags, ok := toInt32(req.Params[ParamRoomFlags]); ok {
			room.Flags = flags
		}
		if cleanup, ok := req.Params[ParamCleanupCache].(bool); ok {
			room.CleanupCacheOnLeave = cleanup
		}
	}

	props, _ := req.Params[ParamActorProperties].(Hashtable)
	nick := nickFromProps(props)
	if nick == "" {
		nick = p.nickname
	}
	if nick == "" {
		nick = p.userID
	}

	if room.IsFull() && !room.hasFreeSlotFor(p.userID) {
		rt.reply(p, req.Code, CodeGameFull, "room is full")
		return
	}

	slot := rt.cluster.claimSlotLocked(room, p, nick, props)
	room.Reserved = false
	p.actorNumber = slot.Actor
	p.room = room
	p.joined = true
	p.nickname = slot.Nick

	rt.srv.log.Printf("%s | %s actor %d entered room %q appId=%q nick=%q (%d players)",
		rt.phase, p.key, slot.Actor, room.Name, p.appID, slot.Nick, room.ActiveCount())
	entry := []Param{
		{Key: ParamActorNr, Value: slot.Actor},
		{Key: ParamGameProperties, Value: room.GameProperties()},
		{Key: ParamActorProperties, Value: room.ActorProperties()},
		{Key: ParamActorList, Value: room.ActorList()},
		{Key: ParamRoomFlags, Value: room.Flags},
	}
	rt.reply(p, req.Code, 0, "", entry...)

	for _, ev := range room.Cached {
		rt.srv.SendEvent(p, ev.Code, ev.Sender, []Param{{Key: ParamEventData, Raw: ev.DataRaw}})
	}
	if room.Flags&roomFlagSuppressEvents != 0 {
		return
	}
	selfProps := Hashtable{byte(255): slot.Nick}
	for k, v := range slot.Props {
		if _, wellKnown := k.(byte); !wellKnown {
			selfProps[k] = v
		}
	}
	joinEventParams := []Param{
		{Key: ParamPlayerProps, Value: selfProps},
		{Key: ParamActorList, Value: room.ActorList()},
	}
	for _, peer := range room.ActivePeers() {
		rt.srv.SendEvent(peer, EventJoin, slot.Actor, joinEventParams)
	}
}

func (c *Cluster) claimSlotLocked(room *Room, p *Peer, nick string, props Hashtable) *PlayerSlot {
	if p.userID != "" {
		for _, slot := range room.Players {
			if slot.Inactive && slot.UserID == p.userID {
				slot.Inactive = false
				slot.Peer = p
				slot.Nick = nick
				slot.Props = customProps(props)
				return slot
			}
		}
	}
	slot := room.AddPlayer(p, nick, customProps(props))
	slot.UserID = p.userID
	return slot
}

func customProps(props Hashtable) Hashtable {
	out := Hashtable{}
	for k, v := range props {
		k = normalizeKey(k)
		if b, ok := k.(byte); ok && b == byte(255) {
			continue
		}
		out[k] = v
	}
	return out
}

func nickFromProps(props Hashtable) string {
	if props == nil {
		return ""
	}
	if nick, ok := props[byte(255)].(string); ok {
		return nick
	}
	if nick, ok := props[int32(255)].(string); ok {
		return nick
	}
	return ""
}

func (rt *Realtime) roomOperation(p *Peer, req OpRequest) {
	rt.cluster.mu.Lock()
	defer rt.cluster.mu.Unlock()
	room := p.room
	switch req.Code {
	case OpRaiseEvent:
		rt.raiseEvent(p, req)
	case OpSetProperties:
		rt.setProperties(p, req)
	case OpGetProperties:
		rt.reply(p, req.Code, 0, "",
			Param{Key: ParamGameProperties, Value: room.GameProperties()},
			Param{Key: ParamActorProperties, Value: room.ActorProperties()},
		)
	case OpLeave:
		inactive, _ := req.Params[ParamIsInactive].(bool)
		rt.reply(p, req.Code, 0, "")
		rt.cluster.leaveRoomLocked(room, p, inactive)
	case OpChangeGroups:
		rt.changeGroups(p, req)
	default:
		rt.reply(p, req.Code, 0, "")
	}
}

func groupKey(v any) string {
	switch g := v.(type) {
	case string:
		return g
	case byte:
		if g == 0 {
			return defaultGroup
		}
		return strconv.Itoa(int(g))
	case int32:
		if g == 0 {
			return defaultGroup
		}
		return strconv.Itoa(int(g))
	}
	return defaultGroup
}

func groupKeys(v any) []string {
	switch list := v.(type) {
	case []byte:
		out := make([]string, 0, len(list))
		for _, g := range list {
			out = append(out, groupKey(g))
		}
		return out
	case []any:
		out := make([]string, 0, len(list))
		for _, g := range list {
			out = append(out, groupKey(g))
		}
		return out
	}
	return nil
}

func (rt *Realtime) changeGroups(p *Peer, req OpRequest) {
	if p.groups == nil {
		p.groups = map[string]bool{}
	}
	for _, g := range groupKeys(req.Params[ParamGroupsAdd]) {
		p.groups[g] = true
	}
	for _, g := range groupKeys(req.Params[ParamGroupsRemove]) {
		delete(p.groups, g)
	}
	p.groups[defaultGroup] = true
	rt.srv.log.Printf("%s | %s actor %d room %q groups -> {%s}",
		rt.phase, p.key, p.actorNumber, roomName(p.room), groupNames(p.groups))
	rt.reply(p, req.Code, 0, "")
}

func roomName(room *Room) string {
	if room == nil {
		return ""
	}
	return room.Name
}

func groupNames(groups map[string]bool) string {
	names := make([]string, 0, len(groups))
	for g := range groups {
		if g == defaultGroup {
			names = append(names, "0")
			continue
		}
		names = append(names, g)
	}
	sort.Strings(names)
	return strings.Join(names, ",")
}

func (rt *Realtime) raiseEvent(p *Peer, req OpRequest) {
	room := p.room
	code, ok := req.Params[ParamEventCode].(byte)
	if !ok {
		rt.reply(p, req.Code, CodeInvalidOperation, "missing event code")
		return
	}
	data := req.Raw[ParamEventData]
	cache, _ := req.Params[ParamEventCache].(byte)
	switch cache {
	case cacheAdd, cacheAddGlobal, cacheRemoveLeft:
		room.CacheEvent(bufferedEvent{Code: code, Sender: p.actorNumber, DataRaw: data, Cache: cache})
	case cacheRemove:
		room.DropCachedBy(code, p.actorNumber)
	}

	var targets Int32Array
	if v, ok := req.Params[ParamTargetActors].(Int32Array); ok {
		targets = v
	}
	receivers := receiverOthers
	if v, ok := req.Params[ParamReceivers].(byte); ok {
		receivers = v
	}
	group := groupKey(req.Params[ParamGroup])

	params := []Param{}
	if len(data) > 0 {
		params = append(params, Param{Key: ParamEventData, Raw: data})
	}
	reached := 0
	for _, slot := range room.Players {
		if slot.Inactive || slot.Peer == nil {
			continue
		}
		if len(targets) > 0 {
			if !targets.Contains(slot.Actor) {
				continue
			}
		} else {
			switch receivers {
			case receiverAll:
			case receiverMasterClient:
				if slot.Actor != room.Master {
					continue
				}
			default:
				if slot.Actor == p.actorNumber {
					continue
				}
			}
		}
		if !slot.Peer.inGroup(group) {
			continue
		}
		rt.srv.SendEvent(slot.Peer, code, p.actorNumber, params)
		reached++
	}
	shown := group
	if shown == defaultGroup {
		shown = "0"
	}
	rt.srv.Statf(fmt.Sprintf("room %q ev%d grp%s", room.Name, code, shown),
		"actor %d sent %d bytes to %d of %d listeners",
		p.actorNumber, len(data), reached, room.ActiveCount())
}

func (rt *Realtime) setProperties(p *Peer, req OpRequest) {
	room := p.room
	props, ok := req.Params[ParamProperties].(Hashtable)
	if !ok || len(props) == 0 {
		rt.reply(p, req.Code, CodeInvalidOperation, "missing properties")
		return
	}
	actorNr, _ := toInt32(req.Params[ParamActorNr])

	if actorNr > 0 {
		slot := room.Players[actorNr]
		if slot == nil || (actorNr != p.actorNumber) {
			rt.reply(p, req.Code, CodeOperationNotAllowed, "cannot set properties of another actor")
			return
		}
		for k, v := range props {
			k = normalizeKey(k)
			if b, isByte := k.(byte); isByte && b == byte(255) {
				if nick, isString := v.(string); isString {
					slot.Nick = nick
					p.nickname = nick
					continue
				}
			}
			slot.Props[k] = v
		}
		table := Hashtable{actorNr: props}
		rt.cluster.broadcastEvent(room, EventProps, 0, []Param{
			{Key: ParamProperties, Value: table},
			{Key: ParamPropsTargetActor, Value: actorNr},
		})
		rt.reply(p, req.Code, 0, "")
		return
	}

	room.ApplyRoomProps(props)
	rt.cluster.broadcastEvent(room, EventProps, 0, []Param{{Key: ParamProperties, Value: props}})
	rt.reply(p, req.Code, 0, "")
	rt.cluster.lobbyUpdateLocked(room)
}

func (c *Cluster) leaveRoomLocked(room *Room, p *Peer, inactive bool) {
	slot := room.Players[p.actorNumber]
	if slot == nil {
		return
	}
	wasMaster := room.Master == p.actorNumber
	if inactive {
		slot.Inactive = true
		slot.Peer = nil
	} else {
		room.RemovePlayer(p.actorNumber)
		if room.CleanupCacheOnLeave {
			room.DropCachedFrom(p.actorNumber)
		}
	}
	p.room = nil
	p.joined = false

	params := []Param{{Key: ParamIsInactive, Value: inactive}}
	if wasMaster && room.Master != 0 {
		params = append(params, Param{Key: ParamMasterClient, Value: room.Master})
	}
	c.broadcastEvent(room, EventLeave, p.actorNumber, params)
	c.log.Printf("game server: room %q actor %d left (inactive=%v, %d players left)",
		room.Name, p.actorNumber, inactive, room.ActiveCount())
	if room.ActiveCount() == 0 {
		delete(c.rooms, appKey(room.App, room.Name))
	}
	c.lobbyUpdateLocked(room)
}

func (c *Cluster) leaveRoom(p *Peer, inactive bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p.room == nil {
		return
	}
	c.leaveRoomLocked(p.room, p, inactive)
}

func (c *Cluster) broadcastEvent(room *Room, code byte, sender int32, params []Param) {
	if c.gameSrv == nil {
		return
	}
	for _, peer := range room.ActivePeers() {
		c.gameSrv.SendEvent(peer, code, sender, params)
	}
}

func (list Int32Array) Contains(actor int32) bool {
	for _, v := range list {
		if v == actor {
			return true
		}
	}
	return false
}
