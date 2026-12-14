// Package twin is the app twin/app.py writes on Python chanx: interop.py
// plays the cases in cases/ against it and fails on any frame that differs
// from what the Python twin answered.
package twin

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"go.chanx.dev/layers/v201"
	chanx "go.chanx.dev/v201"
	chanxhttp "go.chanx.dev/v201/nethttp"
)

type ChatPayload struct {
	Message string `json:"message"`
}

type ChatMessage struct {
	chanx.BaseMessage `action:"chat"`
	Payload           ChatPayload `json:"payload"`
}

type ChatNotificationPayload struct {
	Room    string `json:"room"`
	Message string `json:"message"`
}

type ChatNotification struct {
	chanx.BaseMessage `action:"chat_notification"`
	Payload           ChatNotificationPayload `json:"payload"`
}

type ReportPayload struct {
	Reason string `json:"reason"`
}

type ReportMessage struct {
	chanx.BaseMessage `action:"report"`
	Payload           ReportPayload `json:"payload"`
}

type ReportedMessage struct {
	chanx.BaseMessage `action:"reported"`
}

type AnnouncementPayload struct {
	Text string `json:"text"`
}

type AnnouncementEvent struct {
	chanx.BaseMessage `action:"announcement_event"`
	Payload           AnnouncementPayload `json:"payload"`
}

type AnnouncementMessage struct {
	chanx.BaseMessage `action:"announcement"`
	Payload           AnnouncementPayload `json:"payload"`
}

// Moderation is a mixin.
type Moderation struct{}

func (Moderation) HandleReport(ctx *chanx.Context, m ReportMessage) (ReportedMessage, error) {
	if strings.TrimSpace(m.Payload.Reason) == "" {
		return ReportedMessage{}, errors.New("empty reason")
	}
	return ReportedMessage{}, nil
}

type ChatConsumer struct{ Moderation }

func (ChatConsumer) Authenticate(ctx *chanx.Context, r *chanx.Request) (any, error) {
	if r.Query.Get("token") == "bad" {
		return nil, chanx.Unauthenticated("Unauthorized")
	}
	return "user", nil
}

func (ChatConsumer) Groups(conn *chanx.Conn) []string { return []string{"room." + conn.Param("room")} }

func (ChatConsumer) OnConnect(ctx *chanx.Context) error {
	return ctx.Push(AnnouncementMessage{Payload: AnnouncementPayload{Text: "welcome"}})
}

func (ChatConsumer) HandlePing(ctx *chanx.Context, _ chanx.PingMessage) (chanx.PongMessage, error) {
	return chanx.PongMessage{}, nil
}

func (ChatConsumer) HandleChat(ctx *chanx.Context, m ChatMessage) error {
	return ctx.Broadcast(ChatNotification{Payload: ChatNotificationPayload{Room: ctx.Conn.Param("room"), Message: m.Payload.Message}}, chanx.ExcludeSelf())
}

func (ChatConsumer) HandleAnnouncement(ctx *chanx.EventContext, e AnnouncementEvent) (AnnouncementMessage, error) {
	return AnnouncementMessage{Payload: e.Payload}, nil
}

func (ChatConsumer) Operations() map[string]chanx.Operation {
	return map[string]chanx.Operation{"HandleChat": {Replies: []chanx.Message{ChatNotification{}}}}
}

type PostPayload struct {
	Body   string `json:"body"`
	Author string `json:"author" default:"anonymous"`
	Likes  int    `json:"likes" default:"0"`
}

type PostMessage struct {
	chanx.BaseMessage `action:"post"`
	Payload           PostPayload `json:"payload"`
}

type EchoMessage struct {
	chanx.BaseMessage `action:"echo"`
	Payload           PostPayload `json:"payload"`
}

type PostedMessage struct {
	chanx.BaseMessage `action:"posted"`
	Payload           PostPayload `json:"payload"`
}

type RoomEvent struct {
	chanx.BaseMessage `action:"room_event"`
	Payload           PostPayload `json:"payload"`
}

type RosterPayload struct {
	Room    string `json:"room"`
	Members int    `json:"members"`
}

type RosterMessage struct {
	chanx.BaseMessage `action:"roster"`
	Payload           RosterPayload `json:"payload"`
}

type RoomTopic struct {
	chanx.BaseTopic `pattern:"room:{room_name}"`
}

func (RoomTopic) Passthrough() []chanx.Message { return []chanx.Message{RoomEvent{}} }

func (RoomTopic) Emits() []chanx.Message { return []chanx.Message{RosterMessage{}} }

func (RoomTopic) Authorize(ctx *chanx.Context, p chanx.Params) (bool, error) {
	return p["room_name"] != "secret", nil
}

func (RoomTopic) OnSubscribe(ctx *chanx.Context) error {
	return ctx.Send(RosterMessage{Payload: RosterPayload{Room: ctx.Params["room_name"], Members: 1}})
}

func (RoomTopic) HandlePost(ctx *chanx.Context, m PostMessage) error {
	return ctx.BroadcastTopic(RoomEvent{Payload: m.Payload})
}

func (RoomTopic) HandleEcho(ctx *chanx.Context, m EchoMessage) (PostedMessage, error) {
	return PostedMessage{Payload: m.Payload}, nil
}

type TopicHubConsumer struct{}

func (TopicHubConsumer) Topics() []chanx.TopicHandler { return []chanx.TopicHandler{&RoomTopic{}} }

func (TopicHubConsumer) HandlePing(ctx *chanx.Context, _ chanx.PingMessage) (chanx.PongMessage, error) {
	return chanx.PongMessage{}, nil
}

// New mounts the twin's sockets and HTTP endpoints.
func New(set layers.Set) (*chanx.Engine, http.Handler) {
	e := chanx.New(chanx.Config{Layers: set})
	e.Handle("/ws/chat/{room}", ChatConsumer{})
	e.Handle("/ws/topics", TopicHubConsumer{})
	e.Handle("/ws/topics/room/{room_name}", chanx.TopicConsumer(&RoomTopic{}))

	mux := http.NewServeMux()
	chanxhttp.Mount(mux, e, chanxhttp.AcceptOptions(&chanxhttp.CoderOptions{InsecureSkipVerify: true}))
	pub := e.Publisher()
	mux.HandleFunc("POST /announce/{room}", func(w http.ResponseWriter, r *http.Request) {
		var body AnnouncementPayload
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := pub.BroadcastEvent(r.Context(), AnnouncementEvent{Payload: body}, "room."+r.PathValue("room")); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	})
	mux.HandleFunc("POST /topic/{room}", func(w http.ResponseWriter, r *http.Request) {
		var body PostPayload
		chanx.ApplyDefaults(&body)
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var opts []chanx.BroadcastOption
		if s := r.URL.Query().Get("seq"); s != "" {
			n, _ := strconv.ParseInt(s, 10, 64)
			opts = append(opts, chanx.Seq(n))
		}
		if err := chanx.BroadcastTopic[RoomTopic](r.Context(), pub, "room:"+r.PathValue("room"), RoomEvent{Payload: body}, opts...); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	})
	return e, mux
}
