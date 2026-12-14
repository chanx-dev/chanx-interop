// client is the client driver on chanx-go's client (go.chanx.dev/v201/client): one
// connection, driven by the JSON lines twin/client.py documents.
//
// The Go client sends only messages declared as structs (the action is a struct tag),
// so the actions a case may send are declared below, each with a raw JSON payload.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	chanx "go.chanx.dev/v201"
	chanxclient "go.chanx.dev/v201/client"
)

const timeout = 5 * time.Second

type ping struct {
	chanx.BaseMessage `action:"ping"`
	Payload           json.RawMessage `json:"payload"`
}
type chat struct {
	chanx.BaseMessage `action:"chat"`
	Payload           json.RawMessage `json:"payload"`
}
type report struct {
	chanx.BaseMessage `action:"report"`
	Payload           json.RawMessage `json:"payload"`
}
type echo struct {
	chanx.BaseMessage `action:"echo"`
	Payload           json.RawMessage `json:"payload"`
}
type post struct {
	chanx.BaseMessage `action:"post"`
	Payload           json.RawMessage `json:"payload"`
}
type nope struct {
	chanx.BaseMessage `action:"nope"`
	Payload           json.RawMessage `json:"payload"`
}

func message(action string, payload json.RawMessage) (chanx.Message, error) {
	switch action {
	case "ping":
		return ping{Payload: payload}, nil
	case "chat":
		return chat{Payload: payload}, nil
	case "report":
		return report{Payload: payload}, nil
	case "echo":
		return echo{Payload: payload}, nil
	case "post":
		return post{Payload: payload}, nil
	case "nope":
		return nope{Payload: payload}, nil
	}
	return nil, fmt.Errorf("action %q is not declared in go/cmd/client", action)
}

type command struct {
	Op      string          `json:"op"`
	URL     string          `json:"url"`
	Action  string          `json:"action"`
	Payload json.RawMessage `json:"payload"`
	Topic   string          `json:"topic"`
	Quiet   float64         `json:"quiet"`
	Timeout float64         `json:"timeout"`
}

type result map[string]any

// event is what the application sees of a frame: action, payload, topic, seq. Values
// stay raw JSON, so a float such as 2.0 is passed on as the server wrote it.
func event(raw json.RawMessage) map[string]json.RawMessage {
	var f map[string]json.RawMessage
	_ = json.Unmarshal(raw, &f)
	out := map[string]json.RawMessage{"action": f["action"], "payload": f["payload"]}
	if out["payload"] == nil {
		out["payload"] = json.RawMessage("null")
	}
	for _, k := range []string{"topic", "seq"} {
		if v, ok := f[k]; ok && string(v) != "null" {
			out[k] = v
		}
	}
	return out
}

type driver struct {
	conn    *chanxclient.Conn
	mu      sync.Mutex
	inbox   []map[string]json.RawMessage
	arrived chan struct{}
	topics  map[string]*chanxclient.Topic
	done    chan struct{} // closed when the main inbox reports the connection's end
	code    int
}

func (d *driver) deliver(env chanxclient.Envelope) {
	d.mu.Lock()
	d.inbox = append(d.inbox, event(env.Raw))
	d.mu.Unlock()
	select {
	case d.arrived <- struct{}{}:
	default:
	}
}

// pump hands every frame of one queue to the inbox until the connection ends.
func (d *driver) pump(receive func(context.Context) (chanx.Message, chanxclient.Envelope, error), main bool) {
	for {
		_, env, err := receive(context.Background())
		var decode *chanxclient.DecodeError
		if err != nil && !errors.As(err, &decode) {
			if main {
				var ce *chanxclient.CloseError
				switch {
				case errors.As(err, &ce):
					d.code = ce.Code
				case errors.Is(err, chanxclient.ErrClosed):
					d.code = 1000
				}
				close(d.done)
			}
			return
		}
		d.deliver(env)
	}
}

func (d *driver) topic(name string) *chanxclient.Topic {
	if t, ok := d.topics[name]; ok {
		return t
	}
	t := d.conn.Topic(name)
	d.topics[name] = t
	go d.pump(t.Receive, false)
	return t
}

func answer(env chanxclient.Envelope, err error) result {
	var re *chanxclient.RequestError
	if errors.As(err, &re) {
		return result{"error": json.RawMessage(re.Payload)}
	}
	var decode *chanxclient.DecodeError
	if err != nil && !errors.As(err, &decode) {
		return result{"failed": err.Error()}
	}
	f := event(env.Raw)
	return result{"reply": map[string]json.RawMessage{"action": f["action"], "payload": f["payload"]}}
}

func (d *driver) run(c command) result {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	switch c.Op {
	case "connect":
		conn, err := chanxclient.Dial(ctx, c.URL, chanxclient.Channel{Name: "twin"})
		if err != nil {
			return result{"failed": err.Error()}
		}
		d.conn = conn
		go d.pump(conn.Receive, true)
		return result{"ok": true}
	case "send", "request":
		m, err := message(c.Action, c.Payload)
		if err != nil {
			return result{"failed": err.Error()}
		}
		if c.Op == "send" {
			if c.Topic != "" {
				err = d.topic(c.Topic).Send(ctx, m)
			} else {
				err = d.conn.Send(ctx, m)
			}
			if err != nil {
				return result{"failed": err.Error()}
			}
			return result{"ok": true}
		}
		if c.Topic != "" {
			_, env, err := d.topic(c.Topic).Request(ctx, m)
			return answer(env, err)
		}
		_, env, err := d.conn.Request(ctx, m)
		return answer(env, err)
	case "subscribe", "unsubscribe":
		t := d.topic(c.Topic)
		var err error
		if c.Op == "subscribe" {
			err = t.Subscribe(ctx)
		} else {
			err = t.Unsubscribe(ctx)
		}
		var re *chanxclient.RequestError
		if errors.As(err, &re) {
			return result{"error": json.RawMessage(re.Payload)}
		}
		if err != nil {
			return result{"failed": err.Error()}
		}
		return result{"ok": true}
	case "receive":
		quiet := time.Duration(orDefault(c.Quiet, 0.2) * float64(time.Second))
		for {
			select {
			case <-d.arrived:
				continue
			case <-time.After(quiet):
			}
			break
		}
		d.mu.Lock()
		frames := d.inbox
		d.inbox = nil
		d.mu.Unlock()
		if frames == nil {
			frames = []map[string]json.RawMessage{}
		}
		return result{"frames": frames}
	case "closed":
		select {
		case <-d.done:
			return result{"closed": d.code}
		case <-time.After(time.Duration(orDefault(c.Timeout, 2) * float64(time.Second))):
			return result{"open": true}
		}
	case "close":
		_ = d.conn.Close()
		return result{"ok": true}
	}
	return result{"failed": "unknown op " + c.Op}
}

func orDefault(v, def float64) float64 {
	if v == 0 {
		return def
	}
	return v
}

func main() {
	d := &driver{arrived: make(chan struct{}, 1), topics: map[string]*chanxclient.Topic{}, done: make(chan struct{})}
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 1<<20), 1<<20)
	out := json.NewEncoder(os.Stdout)
	for in.Scan() {
		var c command
		if err := json.Unmarshal(in.Bytes(), &c); err != nil {
			_ = out.Encode(result{"failed": err.Error()})
			continue
		}
		_ = out.Encode(d.run(c))
		if c.Op == "close" {
			return
		}
	}
	if err := in.Err(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
