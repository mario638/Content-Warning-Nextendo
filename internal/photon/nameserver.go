package photon

import (
	"crypto/rand"
	"encoding/hex"
	"log"
	"sync"
)

const (
	OpGetRegions   byte = 220
	OpAuthenticate byte = 230
	OpInitCrypto   byte = 0
)

const (
	OpJoinRandomGame   byte = 225
	OpJoinGame         byte = 226
	OpCreateGame       byte = 227
	OpLeaveLobby       byte = 228
	OpJoinLobby        byte = 229
	OpAuthenticateOnce byte = 231
	OpGetGameList      byte = 217
	OpSettings         byte = 218
	OpRaiseEvent       byte = 253
	OpSetProperties    byte = 252
	OpGetProperties    byte = 251
	OpLeave            byte = 254
	OpChangeGroups     byte = 248

	ParamAddress          byte = 230
	ParamAppVersion       byte = 220
	ParamApplicationID    byte = 224
	ParamRegion           byte = 210
	ParamUserId           byte = 225
	ParamToken            byte = 221
	ParamAuthType         byte = 217
	ParamAuthGet          byte = 216
	ParamAuthPost         byte = 214
	ParamNickName         byte = 255
	ParamRoomName         byte = 255
	ParamActorNr          byte = 254
	ParamGameProperties   byte = 248
	ParamActorProperties  byte = 249
	ParamActorList        byte = 252
	ParamProperties       byte = 251
	ParamBroadcast        byte = 250
	ParamEventCode        byte = 244
	ParamEventData        byte = 245
	ParamEventCache       byte = 247
	ParamTargetActors     byte = 252
	ParamGroup            byte = 240
	ParamGroupsAdd        byte = 238
	ParamGroupsRemove     byte = 239
	ParamReceivers        byte = 246
	ParamGameList         byte = 222
	ParamRoomFlags        byte = 191
	ParamRoomOptions      byte = 191
	ParamPlugins          byte = 204
	ParamExpectedUsers    byte = 238
	ParamLobbyName        byte = 213
	ParamLobbyType        byte = 212
	ParamIsInactive       byte = 233
	ParamJoinMode         byte = 215
	ParamCleanupCache     byte = 241
	ParamMasterClient     byte = 203
	ParamPlayerProps      byte = 249
	ParamPropsTargetActor byte = 253

	EventJoin           byte = 255
	EventLeave          byte = 254
	EventProps          byte = 253
	EventGameList       byte = 230
	EventGameListUpdate byte = 229

	RoomPropMaxPlayers     byte = 255
	RoomPropIsOpen         byte = 253
	RoomPropIsVisible      byte = 254
	RoomPropPlayerCount    byte = 252
	RoomPropRemoved        byte = 251
	RoomPropPropsInLobby   byte = 250
	RoomPropCleanupOnLeave byte = 249
	RoomPropMasterClient   byte = 248
	RoomPropExpectedUsers  byte = 247
	RoomPropPlayerTTL      byte = 246
	RoomPropEmptyTTL       byte = 245

	CodeInvalidAuthentication int16 = 32767
	CodeGameIDExists          int16 = 32766
	CodeGameFull              int16 = 32765
	CodeGameClosed            int16 = 32764
	CodeNoRandomMatch         int16 = 32760
	CodeGameDoesNotExist      int16 = 32758
	CodeCustomAuthFailed      int16 = 32755
	CodeOperationNotAllowed   int16 = -3
	CodeInvalidOperation      int16 = -2
	CodeInternalError         int16 = -1
)

type Ticket struct {
	UserID   string
	Nickname string
	AppID    string
	Region   string
	RoomName string
}

type TokenStore struct {
	mu      sync.Mutex
	byToken map[string]Ticket
}

func NewTokenStore() *TokenStore {
	return &TokenStore{byToken: make(map[string]Ticket)}
}

func (t *TokenStore) Issue(ticket Ticket) ([]byte, error) {
	token := make([]byte, 16)
	if _, err := rand.Read(token); err != nil {
		return nil, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.byToken[hex.EncodeToString(token)] = ticket
	return token, nil
}

func (t *TokenStore) Lookup(token []byte) (Ticket, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	ticket, ok := t.byToken[hex.EncodeToString(token)]
	return ticket, ok
}

type NameServer struct {
	region     string
	masterAddr string
	srv        *Server
	tokens     *TokenStore
}

func NewNameServer(cfg Config, region, masterAddr string, tokens *TokenStore, logger *log.Logger) *NameServer {
	ns := &NameServer{region: region, masterAddr: masterAddr, tokens: tokens}
	ns.srv = NewServer(cfg, ns, logger)
	return ns
}

func (ns *NameServer) Server() *Server { return ns.srv }

func (ns *NameServer) Name() string { return "name server" }

func (ns *NameServer) OnInit(p *Peer, protocol, appID string) {}

func (ns *NameServer) OnEncryptionReady(p *Peer) {
	ns.srv.log.Printf("%s: encryption established", p.key)
}

func (ns *NameServer) OnDisconnect(p *Peer) {}

func (ns *NameServer) OnOperation(p *Peer, req OpRequest) error {
	switch req.Code {
	case OpGetRegions:
		appID, _ := req.Params[224].(string)
		ns.srv.log.Printf("%s: GetRegions appId=%q", p.key, appID)
		ns.srv.SendOperationResponse(p, OpGetRegions, 0, "", []Param{
			{Key: 210, Value: []string{ns.region}},
			{Key: 230, Value: []string{ns.masterAddr}},
		})
	case OpAuthenticate:
		ns.authenticate(p, req)
	default:
		ns.srv.log.Printf("%s: unhandled operation %d", p.key, req.Code)
		ns.srv.SendOperationResponse(p, req.Code, -2, "operation not supported on the name server", nil)
	}
	return nil
}

func (ns *NameServer) authenticate(p *Peer, req OpRequest) {
	if v, ok := req.Params[ParamApplicationID].(string); ok && v != "" {
		p.appID = v
	}
	if v, ok := req.Params[ParamAppVersion].(string); ok {
		p.appVersion = v
	}
	if v, ok := req.Params[ParamRegion].(string); ok {
		p.region = v
	}
	if v, ok := req.Params[ParamUserId].(string); ok {
		p.userID = v
	}
	authType := byte(0)
	if v, ok := req.Params[ParamAuthType].(byte); ok {
		authType = v
	}
	authParamBytes := 0
	for _, key := range []byte{ParamAuthPost, ParamAuthGet} {
		switch v := req.Params[key].(type) {
		case string:
			authParamBytes += len(v)
		case []byte:
			authParamBytes += len(v)
		}
	}
	token, err := ns.tokens.Issue(Ticket{UserID: p.userID, AppID: p.appID, Region: p.region})
	if err != nil {
		ns.srv.SendOperationResponse(p, OpAuthenticate, -1, "internal error", nil)
		return
	}
	ns.srv.log.Printf("%s: Authenticate appId=%q appVersion=%q region=%q userId=%q authType=%d authDataBytes=%d",
		p.key, p.appID, p.appVersion, p.region, p.userID, authType, authParamBytes)
	params := []Param{
		{Key: ParamAddress, Value: ns.masterAddr},
		{Key: ParamToken, Value: token},
	}
	if p.userID != "" {
		params = append(params, Param{Key: ParamUserId, Value: p.userID})
	}
	ns.srv.SendOperationResponse(p, OpAuthenticate, 0, "", params)
}

func (ns *NameServer) RegionHosts() (regions, addresses []string) {
	return []string{ns.region}, []string{ns.masterAddr}
}
