// layerpeer drives the Go Redis layer from layers.py.
//
//	layerpeer -mode recv -group g -n 2   prints "READY <channel>", then one typed JSON line per message
//	layerpeer -mode send -group g -msg '{...}'      group_send
//	layerpeer -mode send -channel c -msg '{...}'    send
package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"go.chanx.dev/layers/redis/v201"
	"go.chanx.dev/layers/v201"
)

func main() {
	hosts := flag.String("hosts", "redis://localhost:6393", "comma-separated shard URLs")
	prefix := flag.String("prefix", "asgi", "key prefix")
	format := flag.String("format", "msgpack", "msgpack or json")
	keys := flag.String("keys", "", "comma-separated symmetric encryption keys")
	mode := flag.String("mode", "recv", "recv or send")
	group := flag.String("group", "", "group name")
	channel := flag.String("channel", "", "channel name (send)")
	msgJSON := flag.String("msg", "", "message JSON (send)")
	n := flag.Int("n", 1, "messages to receive")
	timeout := flag.Duration("timeout", 5*time.Second, "receive timeout")
	flag.Parse()

	var keyList []string
	if *keys != "" {
		keyList = strings.Split(*keys, ",")
	}
	layer, err := redis.NewPubSub(redis.PubSubOptions{
		Hosts: strings.Split(*hosts, ","), Prefix: *prefix,
		SerializerFormat: *format, SymmetricEncryptionKeys: keyList,
	})
	check(err)
	defer func() { _ = layer.Close() }()
	ctx := context.Background()

	switch *mode {
	case "recv":
		ch, err := layer.NewChannel(ctx, "specific.")
		check(err)
		if *group != "" {
			check(layer.GroupAdd(ctx, *group, ch))
		}
		fmt.Println("READY", ch)
		for range *n {
			rctx, cancel := context.WithTimeout(ctx, *timeout)
			msg, err := layer.Receive(rctx, ch)
			cancel()
			if err != nil {
				fmt.Println("TIMEOUT")
				os.Exit(2)
			}
			out, _ := json.Marshal(typed(msg))
			fmt.Println(string(out))
		}
	case "send":
		dec := json.NewDecoder(bytes.NewReader([]byte(*msgJSON)))
		dec.UseNumber()
		var msg layers.Message
		check(dec.Decode(&msg))
		msg = fromJSON(msg).(layers.Message)
		if *channel != "" {
			check(layer.Send(ctx, *channel, msg))
		} else {
			check(layer.GroupSend(ctx, *group, msg))
		}
		fmt.Println("SENT")
	}
}

// fromJSON restores the value types a JSON flag cannot carry: {"$f": x} is a float.
func fromJSON(v any) any {
	switch x := v.(type) {
	case map[string]any:
		if f, ok := x["$f"]; ok && len(x) == 1 {
			n, _ := f.(json.Number).Float64()
			return n
		}
		out := layers.Message{}
		for k, val := range x {
			out[k] = fromJSON(val)
		}
		return out
	case []any:
		for i := range x {
			x[i] = fromJSON(x[i])
		}
		return x
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		f, _ := x.Float64()
		return f
	}
	return v
}

// typed renders a value so ints and floats stay distinguishable in JSON.
func typed(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, val := range x {
			out[k] = typed(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = typed(val)
		}
		return out
	case float64:
		return map[string]any{"$f": x}
	case float32:
		return map[string]any{"$f": float64(x)}
	case []byte:
		return map[string]any{"$b": base64.StdEncoding.EncodeToString(x)}
	}
	return v
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
