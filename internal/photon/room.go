package photon

import "time"

type PlayerSlot struct {
	Actor    int32
	Peer     *Peer
	UserID   string
	Nick     string
	Props    Hashtable
	Inactive bool
}

type bufferedEvent struct {
	Code    byte
	Sender  int32
	DataRaw []byte
	Cache   byte
}

type Room struct {
	Name                string
	MaxPlayers          int32
	IsOpen              bool
	IsVisible           bool
	CleanupCacheOnLeave bool
	PropsForLobby       []string
	Custom              Hashtable
	Players             map[int32]*PlayerSlot
	nextActor           int32
	Master              int32
	Cached              []bufferedEvent
	HostAddr            string

	App       string
	Flags     int32
	Lobby     string
	Reserved  bool
	createdAt time.Time
}

func NewRoom(name string) *Room {
	return &Room{
		Name:                name,
		MaxPlayers:          0,
		IsOpen:              true,
		IsVisible:           true,
		CleanupCacheOnLeave: true,
		Custom:              Hashtable{},
		Players:             make(map[int32]*PlayerSlot),
		createdAt:           time.Now(),
	}
}

func (r *Room) Count() int {
	return len(r.Players)
}

func (r *Room) ActiveCount() int {
	n := 0
	for _, slot := range r.Players {
		if !slot.Inactive {
			n++
		}
	}
	return n
}

func (r *Room) IsFull() bool {
	return r.MaxPlayers > 0 && r.ActiveCount() >= int(r.MaxPlayers)
}

func (r *Room) unentered() bool { return r.Reserved && r.ActiveCount() == 0 }

func (r *Room) hasFreeSlotFor(userID string) bool {
	if userID == "" {
		return false
	}
	for _, slot := range r.Players {
		if slot.Inactive && slot.UserID == userID {
			return true
		}
	}
	return false
}

func (r *Room) AddPlayer(p *Peer, nick string, props Hashtable) *PlayerSlot {
	actor := int32(1)
	for r.Players[actor] != nil {
		actor++
	}
	if actor > r.nextActor {
		r.nextActor = actor
	}
	slot := &PlayerSlot{Actor: actor, Peer: p, Nick: nick, Props: props}
	r.Players[actor] = slot
	if actor == 1 || r.Master == 0 {
		r.Master = actor
	}
	return slot
}

func (r *Room) RemovePlayer(actor int32) (int32, bool) {
	delete(r.Players, actor)
	wasMaster := r.Master == actor
	newMaster := int32(0)
	for _, slot := range r.Players {
		if slot.Inactive {
			continue
		}
		if newMaster == 0 || slot.Actor < newMaster {
			newMaster = slot.Actor
		}
	}
	if wasMaster && newMaster != 0 {
		r.Master = newMaster
		return newMaster, true
	}
	if len(r.Players) == 0 {
		r.Master = 0
	}
	return r.Master, false
}

func (r *Room) Peers() []*Peer {
	out := make([]*Peer, 0, len(r.Players))
	for _, slot := range r.Players {
		out = append(out, slot.Peer)
	}
	return out
}

func (r *Room) ActivePeers() []*Peer {
	out := make([]*Peer, 0, len(r.Players))
	for _, slot := range r.Players {
		if !slot.Inactive {
			out = append(out, slot.Peer)
		}
	}
	return out
}

func (r *Room) GameProperties() Hashtable {
	props := Hashtable{
		RoomPropMaxPlayers:     r.MaxPlayers,
		RoomPropIsOpen:         r.IsOpen,
		RoomPropIsVisible:      r.IsVisible,
		RoomPropPlayerCount:    int32(r.ActiveCount()),
		RoomPropCleanupOnLeave: r.CleanupCacheOnLeave,
	}
	if r.Master != 0 {
		props[RoomPropMasterClient] = r.Master
	}
	if len(r.PropsForLobby) > 0 {
		props[RoomPropPropsInLobby] = append([]string(nil), r.PropsForLobby...)
	}
	for k, v := range r.Custom {
		if _, wellKnown := k.(byte); !wellKnown {
			props[k] = v
		}
	}
	return props
}

func (r *Room) LobbyProperties() Hashtable {
	full := r.GameProperties()
	out := Hashtable{}
	for k, v := range full {
		if _, wellKnown := k.(byte); wellKnown || len(r.PropsForLobby) == 0 {
			out[k] = v
			continue
		}
		for _, name := range r.PropsForLobby {
			if s, ok := k.(string); ok && s == name {
				out[k] = v
				break
			}
		}
	}
	return out
}

func (r *Room) ActorProperties() Hashtable {
	out := Hashtable{}
	for actor, slot := range r.Players {
		props := Hashtable{byte(255): slot.Nick}
		for k, v := range slot.Props {
			props[k] = v
		}
		out[actor] = props
	}
	return out
}

func (r *Room) ActorList() Int32Array {
	out := make(Int32Array, 0, len(r.Players))
	for actor, slot := range r.Players {
		if slot.Inactive {
			continue
		}
		out = append(out, actor)
	}
	return out
}

func propLookup(h Hashtable, key any) (any, bool) {
	if v, ok := h[key]; ok {
		return v, true
	}
	switch k := key.(type) {
	case byte:
		if v, ok := h[int32(k)]; ok {
			return v, true
		}
	case int32:
		if k >= 0 && k <= 255 {
			if v, ok := h[byte(k)]; ok {
				return v, true
			}
		}
	}
	return nil, false
}

func normalizeKey(key any) any {
	if k, ok := key.(int32); ok && k >= 0 && k <= 255 {
		return byte(k)
	}
	return key
}

func propSet(h Hashtable, key any, value any) {
	h[normalizeKey(key)] = value
}

func (r *Room) ApplyRoomProps(props Hashtable) {
	for key, value := range props {
		key = normalizeKey(key)
		switch key {
		case RoomPropMaxPlayers:
			if n, ok := toInt32(value); ok {
				r.MaxPlayers = n
			}
		case RoomPropIsOpen:
			if b, ok := value.(bool); ok {
				r.IsOpen = b
			}
		case RoomPropIsVisible:
			if b, ok := value.(bool); ok {
				r.IsVisible = b
			}
		case RoomPropPropsInLobby:
			if list, ok := value.([]string); ok {
				r.PropsForLobby = append([]string(nil), list...)
			}
		case RoomPropCleanupOnLeave:
			if b, ok := value.(bool); ok {
				r.CleanupCacheOnLeave = b
			}
		case RoomPropRemoved:
		default:
			if _, wellKnown := key.(byte); wellKnown {
				continue
			}
			propSet(r.Custom, key, value)
		}
	}
}

func toInt32(v any) (int32, bool) {
	switch n := v.(type) {
	case int32:
		return n, true
	case byte:
		return int32(n), true
	case int16:
		return int32(n), true
	case int:
		return int32(n), true
	}
	return 0, false
}

func (r *Room) Matches(expected Hashtable) bool {
	if !r.IsOpen || !r.IsVisible {
		return false
	}
	if expected == nil {
		return true
	}
	full := r.GameProperties()
	for k, want := range expected {
		got, ok := propLookup(full, k)
		if !ok || !sameScalar(got, want) {
			return false
		}
	}
	return true
}

func sameScalar(a, b any) bool {
	normalize := func(v any) any {
		switch n := v.(type) {
		case int:
			return int32(n)
		case int16:
			return int32(n)
		case byte:
			return int32(n)
		case bool:
			return n
		case string:
			return n
		default:
			return v
		}
	}
	return normalize(a) == normalize(b) && a != nil
}

func (r *Room) CacheEvent(ev bufferedEvent) {
	r.Cached = append(r.Cached, ev)
}

func (r *Room) DropCachedBy(code byte, sender int32) {
	kept := r.Cached[:0]
	for _, ev := range r.Cached {
		if ev.Code == code && ev.Sender == sender {
			continue
		}
		kept = append(kept, ev)
	}
	r.Cached = kept
}

func (r *Room) DropCachedFrom(actor int32) {
	kept := r.Cached[:0]
	for _, ev := range r.Cached {
		if ev.Sender == actor {
			continue
		}
		kept = append(kept, ev)
	}
	r.Cached = kept
}
