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
	c := archilles.Join(os.Args[2], &archilles.Options{Ways: []string{transport}})
	c.On("question", func(d archilles.Data, reply func(any)) {
		var n int
		check("decode", d.Decode(&n), nil)
		reply(n + 1)
	})
	check("queue", c.Send("echo", "queued before connecting"), nil)
	var text string
	check("json echo", must(c.Ask(ctx, "echo", "é")).Decode(&text), nil)
	check("json echo", text, "é")
	all := make([]byte, 256)
	for i := range all {
		all[i] = byte(i)
	}
	check("binary echo", must(c.Ask(ctx, "echo", append([]byte{}, all...))).Bytes, all)
	check("server request", string(must(c.Ask(ctx, "ask me", nil)).JSON), "42")

	_, err := c.Ask(ctx, "fail", nil)
	check("failing handler", err != nil && ctx.Err() == nil, true)
	_, err = c.Save(ctx, "s", strings.Repeat("x", 70000))
	check("too large", err, archilles.ErrTooLarge)

	var mu sync.Mutex
	var saved, want []int64
	var live []string
	check("subscribe", c.Follow("s", 0, func(d archilles.Data, seq int64) {
		check("saved data", string(d.JSON), fmt.Sprint(seq))
		mu.Lock()
		saved = append(saved, seq)
		mu.Unlock()
	}), nil)
	for i := int64(1); i <= 20; i++ {
		seq, err := c.Save(ctx, "s", i)
		check("publish error", err, nil)
		check("publish", seq, i)
		want = append(want, i)
	}
	c.On("m", func(d archilles.Data, _ func(any)) { mu.Lock(); live = append(live, string(d.JSON)); mu.Unlock() })
	if transport == "live" {
		back := make(chan struct{}, 1)
		c.OnJoin(func() { back <- struct{}{} })
		first := c.ID()
		check("cut", c.Send("cut", nil), nil)
		<-back
		check("recovery", c.Remembered() && c.ID() == first, true)
		seq, err := c.Save(ctx, "s", 21)
		check("publish after cut error", err, nil)
		check("publish after cut", seq, int64(21))
		want = append(want, 21)
	}
	must(c.Ask(ctx, "echo", 1))
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	if transport == "live" {
		check("missed messages", live, []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10"})
	}
	check("saved messages", saved, want)
	mu.Unlock()
	c.Leave()
	fmt.Println("conformance ok")
}
