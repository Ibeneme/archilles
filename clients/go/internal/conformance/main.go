// Run by test/features.test.js against a real server.
package main

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"time"

	archilles "github.com/Ibeneme/archilles/clients/go"
)

func check(what string, got, want any) {
	if !reflect.DeepEqual(got, want) {
		fmt.Printf("FAILED %s: %v\n", what, got)
		os.Exit(1)
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	must := func(d archilles.Data, err error) archilles.Data { check("error", err, nil); return d }
	transport := os.Args[1]
	c := archilles.Connect(os.Args[2], &archilles.Options{Transports: []string{transport}})
	c.On("question", func(d archilles.Data, reply func(any)) {
		var n int
		check("decode", d.Decode(&n), nil)
		reply(n + 1)
	})
	check("queue", c.Emit("echo", "queued before connecting"), nil)
	var text string
	check("json echo", must(c.Request(ctx, "echo", "é")).Decode(&text), nil)
	check("json echo", text, "é")
	all := make([]byte, 256)
	for i := range all {
		all[i] = byte(i)
	}
	check("binary echo", must(c.Request(ctx, "echo", append([]byte{}, all...))).Bytes, all)
	check("server request", string(must(c.Request(ctx, "ask me", nil)).JSON), "42")

	_, err := c.Request(ctx, "fail", nil)
	check("failing handler", err != nil && ctx.Err() == nil, true)
	_, err = c.Publish(ctx, "s", strings.Repeat("x", 70000))
	check("too large", err, archilles.ErrTooLarge)

	var mu sync.Mutex
	var saved, want []int64
	var live []string
	check("subscribe", c.Subscribe("s", 0, func(d archilles.Data, seq int64) {
		check("saved data", string(d.JSON), fmt.Sprint(seq))
		mu.Lock()
		saved = append(saved, seq)
		mu.Unlock()
	}), nil)
	for i := int64(1); i <= 20; i++ {
		seq, err := c.Publish(ctx, "s", i)
		check("publish error", err, nil)
		check("publish", seq, i)
		want = append(want, i)
	}
	c.On("m", func(d archilles.Data, _ func(any)) { mu.Lock(); live = append(live, string(d.JSON)); mu.Unlock() })
	if transport == "ws" {
		back := make(chan struct{}, 1)
		c.On("connect", func(archilles.Data, func(any)) { back <- struct{}{} })
		first := c.ID()
		check("cut", c.Emit("cut", nil), nil)
		<-back
		check("recovery", c.Recovered() && c.ID() == first, true)
		seq, err := c.Publish(ctx, "s", 21)
		check("publish after cut error", err, nil)
		check("publish after cut", seq, int64(21))
		want = append(want, 21)
	}
	must(c.Request(ctx, "echo", 1))
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	if transport == "ws" {
		check("missed messages", live, []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10"})
	}
	check("saved messages", saved, want)
	mu.Unlock()
	c.Close()
	fmt.Println("conformance ok")
}
