package server

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/gofrs/uuid/v5"
	"github.com/heroiclabs/nakama-common/api"
	"github.com/heroiclabs/nakama-common/runtime"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// equipSkipNK serves programmable streams and match labels, for the match
// lookup behind the item_equipped skip.
type equipSkipNK struct {
	runtime.NakamaModule
	streams map[string][]runtime.Presence
	users   map[string]runtime.PresenceMeta
	labels  map[string]*MatchLabel
}

func equipSkipStreamKey(mode uint8, subject, label string) string {
	return string(rune(mode)) + "|" + subject + "|" + label
}

func (m *equipSkipNK) StreamUserList(mode uint8, subject, subcontext, label string, includeHidden, includeNotHidden bool) ([]runtime.Presence, error) {
	return m.streams[equipSkipStreamKey(mode, subject, label)], nil
}

func (m *equipSkipNK) StreamUserGet(mode uint8, subject, subcontext, label, userID, sessionID string) (runtime.PresenceMeta, error) {
	return m.users[equipSkipStreamKey(mode, subject, label)+"|"+userID+"|"+sessionID], nil
}

func (m *equipSkipNK) MatchGet(ctx context.Context, id string) (*api.Match, error) {
	label, ok := m.labels[id]
	if !ok {
		return nil, nil
	}
	b, _ := json.Marshal(label)
	return &api.Match{MatchId: id, Label: wrapperspb.String(string(b))}, nil
}

// equipSkipPresence is a stream presence: its status carries the match ID.
type equipSkipPresence struct {
	status    string
	userID    uuid.UUID
	sessionID uuid.UUID
}

func (p equipSkipPresence) GetHidden() bool                   { return false }
func (p equipSkipPresence) GetPersistence() bool              { return false }
func (p equipSkipPresence) GetUsername() string               { return "" }
func (p equipSkipPresence) GetStatus() string                 { return p.status }
func (p equipSkipPresence) GetReason() runtime.PresenceReason { return runtime.PresenceReasonUnknown }
func (p equipSkipPresence) GetUserId() string                 { return p.userID.String() }
func (p equipSkipPresence) GetSessionId() string              { return p.sessionID.String() }
func (p equipSkipPresence) GetNodeId() string                 { return "testnode" }

// equipSkipRegistry resolves sessions from a fixed map.
type equipSkipRegistry struct {
	testSessionRegistry
	sessions map[uuid.UUID]Session
}

func (r *equipSkipRegistry) Get(id uuid.UUID) Session { return r.sessions[id] }

func equipSkipParamsSession(params *SessionParameters) *sessionWS {
	return &sessionWS{id: uuid.Must(uuid.NewV4()), ctx: context.WithValue(context.Background(), ctxSessionParametersKey{}, atomic.NewPointer(params))}
}

func TestGameServerSavesLoadouts(t *testing.T) {
	cases := []struct {
		label *MatchLabel
		want  bool
	}{
		{nil, false},
		{&MatchLabel{}, false},
		{&MatchLabel{GameServer: &GameServerPresence{}}, false},                                       // stock server
		{&MatchLabel{GameServer: &GameServerPresence{Features: []string{"other"}}}, false},            // stock server
		{&MatchLabel{GameServer: &GameServerPresence{NativeSupport: true}}, true},                     // nevr
		{&MatchLabel{GameServer: &GameServerPresence{Features: []string{"save_loadout"}}}, true},      // Echo-RS
		{&MatchLabel{GameServer: &GameServerPresence{Features: []string{"a", "save_loadout"}}}, true}, // Echo-RS
	}
	for i, c := range cases {
		if got := gameServerSavesLoadouts(c.label); got != c.want {
			t.Errorf("case %d: %v, want %v", i, got, c.want)
		}
	}
}

// The skip of the item_equipped equip finds the match through the sender's lobby session: the client sends remote
// logs on its login connection and plays on its lobby connection. Before, it looked only at the login session,
// found no match, and applied the guessed equip on top of the server's exact save.
func TestRemoteLogEquipSavedByServerFindsTheLobbySessionsMatch(t *testing.T) {
	m := &equipSkipNK{streams: map[string][]runtime.Presence{}, users: map[string]runtime.PresenceMeta{}, labels: map[string]*MatchLabel{}}
	matchID := MatchID{UUID: uuid.Must(uuid.NewV4()), Node: "testnode"}
	userID := uuid.Must(uuid.NewV4())

	params := &SessionParameters{}
	login := equipSkipParamsSession(params)
	lobby := &sessionWS{id: uuid.Must(uuid.NewV4()), ctx: login.ctx}
	params.lobbySession = lobby
	registry := &equipSkipRegistry{sessions: map[uuid.UUID]Session{login.id: login, lobby.id: lobby}}

	// The lobby session is in the match (its service presence, verified against the match stream).
	m.streams[equipSkipStreamKey(StreamModeService, lobby.id.String(), StreamLabelMatchService)] = []runtime.Presence{
		equipSkipPresence{status: matchID.String(), userID: userID, sessionID: lobby.id},
	}
	m.users[equipSkipStreamKey(StreamModeMatchAuthoritative, matchID.UUID.String(), matchID.Node)+"|"+userID.String()+"|"+lobby.id.String()] = equipSkipPresence{}

	if ids := remoteLogPlaySessionIDs(registry, login.id); len(ids) != 2 || ids[1] != lobby.id {
		t.Fatalf("play sessions = %v, want the login session then its lobby session", ids)
	}
	if ids := remoteLogPlaySessionIDs(registry, lobby.id); len(ids) != 1 {
		t.Fatalf("a lobby session's own play sessions = %v, want itself only", ids)
	}
	if ids := remoteLogPlaySessionIDs(nil, login.id); len(ids) != 1 {
		t.Fatalf("no registry: %v", ids)
	}

	ctx := context.Background()
	for _, c := range []struct {
		name  string
		label *MatchLabel
		want  bool
	}{
		{"echo-rs", &MatchLabel{GameServer: &GameServerPresence{Features: []string{GameServerFeatureSaveLoadout}}}, true},
		{"nevr", &MatchLabel{GameServer: &GameServerPresence{NativeSupport: true}}, true},
		{"stock", &MatchLabel{GameServer: &GameServerPresence{}}, false},
	} {
		m.labels[matchID.String()] = c.label
		if got := remoteLogEquipSavedByServer(ctx, m, registry, login.id); got != c.want {
			t.Errorf("%s via the login session: %v, want %v", c.name, got, c.want)
		}
		if got := remoteLogEquipSavedByServer(ctx, m, registry, lobby.id); got != c.want {
			t.Errorf("%s via the lobby session: %v, want %v", c.name, got, c.want)
		}
	}

	// A login session with no lobby session and no match: the equip applies.
	m.labels[matchID.String()] = &MatchLabel{GameServer: &GameServerPresence{NativeSupport: true}}
	alone := equipSkipParamsSession(&SessionParameters{})
	registry.sessions[alone.id] = alone
	if remoteLogEquipSavedByServer(ctx, m, registry, alone.id) {
		t.Fatal("a session in no match was treated as on a saving server")
	}
}
