// Package archilles is a client for Archilles servers: realtime rooms with
// reconnect, recovery, saved messages and an HTTP fallback.
package archilles

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	mrand "math/rand"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	ErrOffline  = errors.New("archilles: offline and too many messages are waiting")
	ErrRefused  = errors.New("archilles: refused by the server")
	ErrClosed   = errors.New("archilles: client closed")
	ErrTooLarge = errors.New("archilles: message is larger than the server allows")
)

const (
	pingEvery    = 20 * time.Second
	resyncEvery  = time.Minute // finds a saved message whose live copy was lost between servers
	retryPublish = 10 * time.Second
	openWithin   = 10 * time.Second
)

// Keys of handlers for what happens to the client itself.
const (
	joinKey    = "\x00join"
	dropKey    = "\x00drop"
	refusedKey = "\x00refused"
	directKey  = "\x00direct"
)

// Data is a received value: either JSON or, when Bytes is not nil, binary.
type Data struct {
	JSON  json.RawMessage
	Bytes []byte
}

// Decode unmarshals JSON data into v.
func (d Data) Decode(v any) error {
	if d.Bytes != nil {
		return errors.New("archilles: data is binary")
	}
	return json.Unmarshal(d.JSON, v)
}

// Handler receives an event. reply does nothing unless the server asked for an answer.
type Handler func(data Data, reply func(any))

// Options may be nil for the defaults.
type Options struct {
	MaxWaiting int      // messages kept while offline, default 64
	Ways       []string // default "live", then "http" when a live connection is blocked
}

type frame struct {
	binary bool
	body   []byte
}

type link interface {
	read(context.Context) (frame, error)
	write(context.Context, frame) error
	ping(context.Context) error
	close()
}

type stream struct {
	last, seen int64
	syncing    bool
	fn         func(Data, int64)
}

type saved struct {
	raw  frame
	sent time.Time
	done chan savedResult
}

type answer struct {
	data Data
	err  error
}

type savedResult struct {
	seq int64
	err error
}

// Client connects and reconnects on its own. It is safe for concurrent use.
// Handlers run one at a time, in order, on their own goroutine.
type Client struct {
	url    string
	opt    Options
	ctx    context.Context
	cancel context.CancelFunc

	mu         sync.Mutex
	id, token  string
	remembered bool
	received   int64
	nextAck    int64
	gap        time.Duration
	maxBytes   int // 0 when the server did not say
	handlers   map[string][]Handler
	acks       map[int64]chan answer
	streams    map[string]*stream
	outbox     map[string]*saved
	order      []string
	waiting    []frame
	out        []frame
	tasks      []func()
	outReady   chan struct{}
	taskReady  chan struct{}
	pumpReady  chan struct{}
}

// Join starts connecting in the background and returns at once.
func Join(url string, opt *Options) *Client {
	c := &Client{
		url: url, handlers: map[string][]Handler{}, acks: map[int64]chan answer{},
		streams: map[string]*stream{}, outbox: map[string]*saved{},
		outReady: make(chan struct{}, 1), taskReady: make(chan struct{}, 1), pumpReady: make(chan struct{}, 1),
	}
	if opt != nil {
		c.opt = *opt
	}
	if c.opt.MaxWaiting == 0 {
		c.opt.MaxWaiting = 64
	}
	if len(c.opt.Ways) == 0 {
		c.opt.Ways = []string{"live", "http"}
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	go c.runTasks()
	go c.run()
	return c
}

// ID is empty while offline.
func (c *Client) ID() string { c.mu.Lock(); defer c.mu.Unlock(); return c.id }

// Remembered reports whether the last reconnect kept rooms and missed messages.
func (c *Client) Remembered() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.remembered }

// On adds a handler for messages with this name.
func (c *Client) On(name string, fn Handler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handlers[name] = append(c.handlers[name], fn)
}

// OnJoin runs fn when connected, also after every reconnect.
func (c *Client) OnJoin(fn func()) { c.On(joinKey, func(Data, func(any)) { fn() }) }

// OnDrop runs fn when the connection drops. The client reconnects on its own.
func (c *Client) OnDrop(fn func()) { c.On(dropKey, func(Data, func(any)) { fn() }) }

// OnRefused runs fn when the server says no. The topic is empty when it refused the whole client.
func (c *Client) OnRefused(fn func(topic string)) {
	c.On(refusedKey, func(d Data, _ func(any)) {
		var topic string
		_ = json.Unmarshal(d.JSON, &topic)
		fn(topic)
	})
}

// OnDirect runs fn for a message from one person in the same room.
func (c *Client) OnDirect(fn func(from string, data Data)) {
	c.On(directKey, func(d Data, _ func(any)) {
		var m struct {
			From string
			Data json.RawMessage
		}
		_ = json.Unmarshal(d.JSON, &m)
		fn(m.From, Data{JSON: m.Data})
	})
}

// Send sends a message, or keeps it while offline. A []byte is sent as binary, anything else as JSON.
func (c *Client) Send(name string, data any) error {
	raw, err := encode(name, data)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.send(raw)
}

// Ask sends a message and waits for the answer or for ctx to end.
func (c *Client) Ask(ctx context.Context, name string, data any) (Data, error) {
	reply := make(chan answer, 1)
	c.mu.Lock()
	c.nextAck++
	ack := c.nextAck
	raw, err := encode(name, data, ack)
	if err == nil {
		c.acks[ack] = reply
		err = c.send(raw)
	}
	c.mu.Unlock()
	defer func() { c.mu.Lock(); delete(c.acks, ack); c.mu.Unlock() }()
	if err != nil {
		return Data{}, err
	}
	select {
	case a := <-reply:
		return a.data, a.err
	case <-ctx.Done():
		return Data{}, ctx.Err()
	case <-c.ctx.Done():
		return Data{}, ErrClosed
	}
}

// Follow calls fn for saved messages after number `after`, in order, then for live ones.
func (c *Client) Follow(name string, after int64, fn func(data Data, seq int64)) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.streams[name] != nil {
		return fmt.Errorf("archilles: already following %s", name)
	}
	c.streams[name] = &stream{last: after, seen: after, fn: fn}
	if c.id != "" {
		c.sync(name)
	}
	return nil
}

// Unfollow stops the messages of a topic.
func (c *Client) Unfollow(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.streams[name] != nil && c.id != "" {
		c.write(control(7, name))
	}
	delete(c.streams, name)
}

// Save returns the message number once the server has saved it, retrying until ctx ends.
func (c *Client) Save(ctx context.Context, stream string, data any) (int64, error) {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return c.SaveID(ctx, stream, data, hex.EncodeToString(b))
}

// SaveID is Save with your own id. The server never saves the same id twice in a stream.
func (c *Client) SaveID(ctx context.Context, stream string, data any, id string) (int64, error) {
	raw, err := json.Marshal([]any{6, stream, id, data})
	if err != nil {
		return 0, err
	}
	m := &saved{raw: frame{body: raw}, done: make(chan savedResult, 1)}
	c.mu.Lock()
	if c.outbox[id] != nil {
		c.mu.Unlock()
		return 0, fmt.Errorf("archilles: %s is already being saved", id)
	}
	c.outbox[id] = m
	c.order = append(c.order, id)
	c.mu.Unlock()
	signal(c.pumpReady)
	defer func() { c.mu.Lock(); c.forget(id); c.mu.Unlock() }()
	select {
	case r := <-m.done:
		return r.seq, r.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-c.ctx.Done():
		return 0, ErrClosed
	}
}

// Leave disconnects for good.
func (c *Client) Leave() { c.cancel() }

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// The functions below need c.mu.

func (c *Client) forget(id string) {
	delete(c.outbox, id)
	for i, v := range c.order {
		if v == id {
			c.order = append(c.order[:i:i], c.order[i+1:]...)
			return
		}
	}
}

func (c *Client) write(raw frame) {
	c.out = append(c.out, raw)
	signal(c.outReady)
}

func (c *Client) send(raw frame) error {
	switch {
	case c.ctx.Err() != nil:
		return ErrClosed
	case c.id != "":
		c.write(raw)
	case len(c.waiting) < c.opt.MaxWaiting:
		c.waiting = append(c.waiting, raw)
	default:
		return ErrOffline
	}
	return nil
}

func (c *Client) sync(name string) {
	c.streams[name].syncing = true
	c.write(control(5, name, c.streams[name].last))
}

func (c *Client) later(fn func()) {
	c.tasks = append(c.tasks, fn)
	signal(c.taskReady)
}

func (c *Client) fire(name string, data Data, reply func(any)) {
	if data.JSON == nil && data.Bytes == nil {
		data.JSON = json.RawMessage("null")
	}
	for _, fn := range c.handlers[name] {
		c.later(func() { fn(data, reply) })
	}
}

func (c *Client) runTasks() {
	for {
		c.mu.Lock()
		tasks := c.tasks
		c.tasks = nil
		c.mu.Unlock()
		for _, task := range tasks {
			task()
		}
		if len(tasks) > 0 {
			continue
		}
		select {
		case <-c.taskReady:
		case <-c.ctx.Done():
			return
		}
	}
}

func (c *Client) run() {
	for retry, pick := 0, 0; c.ctx.Err() == nil; retry++ {
		greeted := c.connection(c.opt.Ways[pick%len(c.opt.Ways)])
		if greeted {
			retry, pick = 0, 0
		} else {
			pick++ // never got through: try the other way
		}
		wait := min(10*time.Second, 250*time.Millisecond<<min(retry, 6))
		select {
		case <-time.After(time.Duration(float64(wait) * (0.5 + mrand.Float64()/2))):
		case <-c.ctx.Done():
		}
	}
}

func (c *Client) connection(transport string) (greeted bool) {
	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	var l link
	if transport == "http" {
		l = newPoll(c.url)
	} else {
		c.mu.Lock()
		url := c.url
		if c.token != "" {
			url = withControl(url, fmt.Sprintf("%s.%d", c.token, c.received))
		}
		c.mu.Unlock()
		dialing, stop := context.WithTimeout(ctx, openWithin)
		ws, err := dialWS(dialing, url)
		stop()
		if err != nil {
			return false
		}
		l = ws
	}
	defer l.close()
	opening := time.AfterFunc(openWithin, cancel)
	defer opening.Stop()
	for {
		raw, err := l.read(ctx)
		if err != nil {
			break
		}
		msg, err := decode(raw)
		if err != nil {
			log.Print("archilles: ", err)
			break
		}
		c.mu.Lock()
		if msg.kind == 0 && msg.name == "" {
			opening.Stop()
			greeted = true
			c.hello(ctx, cancel, l, msg, transport == "http")
		} else {
			c.received++
			c.receive(msg)
		}
		c.mu.Unlock()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.id != "" {
		c.id = ""
		c.fire(dropKey, Data{}, noReply)
	}
	return greeted
}

func (c *Client) hello(ctx context.Context, cancel func(), l link, msg message, polling bool) {
	var limit float64
	_ = json.Unmarshal(msg.at(1), &c.id)
	_ = json.Unmarshal(msg.at(2), &c.token)
	_ = json.Unmarshal(msg.at(3), &c.remembered)
	_ = json.Unmarshal(msg.at(4), &limit)
	c.maxBytes = 0
	if _, size, ok := strings.Cut(c.token, "-"); ok {
		c.maxBytes, _ = strconv.Atoi(size)
	}
	if !c.remembered {
		c.received = 1
	}
	if polling {
		c.token = ""
	}
	c.gap = time.Duration(2 / max(limit, 1) * float64(time.Second))
	c.out = nil
	c.fire(joinKey, Data{}, noReply)
	// After the handlers, so they can rejoin rooms before queued messages go out.
	c.later(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if ctx.Err() != nil || c.id == "" {
			return
		}
		for _, raw := range c.waiting {
			c.write(raw)
		}
		c.waiting = nil
		for _, m := range c.outbox {
			m.sent = time.Time{}
		}
		signal(c.pumpReady)
	})
	for name := range c.streams {
		c.sync(name)
	}
	go c.writer(ctx, cancel, l)
	go c.jobs(ctx, cancel, l)
}

func (c *Client) writer(ctx context.Context, cancel func(), l link) {
	for {
		c.mu.Lock()
		if ctx.Err() != nil {
			c.mu.Unlock()
			return
		}
		batch := c.out
		c.out = nil
		c.mu.Unlock()
		for _, raw := range batch {
			if l.write(ctx, raw) != nil {
				cancel()
				return
			}
		}
		if len(batch) > 0 {
			continue
		}
		select {
		case <-c.outReady:
		case <-ctx.Done():
			signal(c.outReady)
			return
		}
	}
}

func (c *Client) jobs(ctx context.Context, cancel func(), l link) {
	ping, resync := time.NewTicker(pingEvery), time.NewTicker(resyncEvery)
	defer ping.Stop()
	defer resync.Stop()
	pump := time.NewTimer(0)
	defer pump.Stop()
	var next time.Time // never faster than half the server's rate limit
	for {
		select {
		case <-ctx.Done():
			signal(c.pumpReady)
			return
		case <-ping.C:
			go func() {
				waiting, stop := context.WithTimeout(ctx, 15*time.Second)
				defer stop()
				if l.ping(waiting) != nil {
					cancel()
				}
			}()
		case <-resync.C:
			c.mu.Lock()
			for name := range c.streams {
				c.sync(name)
			}
			c.mu.Unlock()
		case <-c.pumpReady:
			pump.Reset(time.Until(next))
		case <-pump.C:
			wait, sent := c.pump()
			if sent {
				next = time.Now().Add(wait)
			}
			pump.Reset(wait)
		}
	}
}

// pump sends one unsaved message and says how long to wait before the next.
func (c *Client) pump() (wait time.Duration, sent bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.id == "" {
		return time.Second, false
	}
	for _, id := range c.order {
		// The server would hang up, and again after every reconnect.
		if m := c.outbox[id]; c.maxBytes > 0 && len(m.raw.body) > c.maxBytes {
			finish(m, savedResult{err: ErrTooLarge})
		} else if time.Since(m.sent) > retryPublish {
			m.sent = time.Now()
			c.write(m.raw)
			return c.gap, true
		}
	}
	return time.Second, false
}

func noReply(any) {}

func (c *Client) receive(msg message) {
	if msg.name != "" {
		reply := noReply
		if ack := msg.at(2); ack != nil {
			var once sync.Once
			reply = func(value any) {
				once.Do(func() {
					raw, err := encode(1, ack, value)
					if err != nil {
						log.Print("archilles: reply: ", err)
						return
					}
					c.mu.Lock()
					defer c.mu.Unlock()
					_ = c.send(raw)
				})
			}
		}
		c.fire(msg.name, msg.data(1), reply)
		return
	}
	switch msg.kind {
	case 1, 8:
		var ack int64
		_ = json.Unmarshal(msg.at(1), &ack)
		if ch := c.acks[ack]; ch != nil {
			delete(c.acks, ack)
			if msg.kind == 8 {
				var reason string
				_ = json.Unmarshal(msg.at(2), &reason)
				ch <- answer{err: errors.New("archilles: " + reason)}
			} else {
				ch <- answer{data: msg.data(2)}
			}
		}
	case 2:
		body, _ := json.Marshal(map[string]json.RawMessage{"from": msg.at(1), "data": msg.at(2)})
		c.fire(directKey, Data{JSON: body}, noReply)
	case 4:
		c.fire(refusedKey, Data{}, noReply)
		for _, m := range c.outbox {
			finish(m, savedResult{err: ErrRefused})
		}
		c.later(c.cancel)
	case 5:
		c.saved(msg)
	case 6:
		var id string
		var seq *int64
		_ = json.Unmarshal(msg.at(1), &id)
		_ = json.Unmarshal(msg.at(2), &seq)
		if m := c.outbox[id]; m != nil {
			c.forget(id)
			if seq == nil {
				finish(m, savedResult{err: ErrRefused})
			} else {
				finish(m, savedResult{seq: *seq})
			}
		}
	}
}

func finish(m *saved, r savedResult) {
	select {
	case m.done <- r:
	default:
	}
}

func (c *Client) saved(msg message) {
	var name string
	var prev *int64
	var rows [][2]json.RawMessage
	var more bool
	_ = json.Unmarshal(msg.at(1), &name)
	_ = json.Unmarshal(msg.at(2), &prev)
	_ = json.Unmarshal(msg.at(3), &rows)
	_ = json.Unmarshal(msg.at(4), &more)
	s := c.streams[name]
	if s == nil {
		return
	}
	if prev == nil {
		delete(c.streams, name)
		body, _ := json.Marshal(name)
		c.fire(refusedKey, Data{JSON: body}, noReply)
		return
	}
	number := func(row [2]json.RawMessage) (n int64) { _ = json.Unmarshal(row[0], &n); return }
	if len(rows) > 0 {
		s.seen = max(s.seen, number(rows[len(rows)-1]))
	}
	if *prev > s.last { // something is missing
		if !s.syncing {
			c.sync(name)
		}
		return
	}
	for _, row := range rows {
		if seq := number(row); seq > s.last {
			s.last = seq
			c.later(func() { s.fn(Data{JSON: row[1]}, seq) })
		}
	}
	if more || s.last < s.seen {
		c.sync(name)
	} else {
		s.syncing = false
	}
}

// message is a decoded frame: name for events, kind for everything else.
type message struct {
	name  string
	kind  int
	parts []json.RawMessage
	bytes []byte
}

func (m message) at(i int) json.RawMessage {
	if i < len(m.parts) {
		return m.parts[i]
	}
	return nil
}

func (m message) data(i int) Data { return Data{JSON: m.at(i), Bytes: m.bytes} }

func control(parts ...any) frame {
	raw, _ := json.Marshal(parts)
	return frame{body: raw}
}

// Bytes go after a 4-byte header length and the JSON array, which has null in their place.
func encode(parts ...any) (frame, error) {
	slot := 2
	if _, ok := parts[0].(string); ok {
		slot = 1
	}
	data, isBytes := parts[slot].([]byte)
	if isBytes {
		parts[slot] = nil
	}
	head, err := json.Marshal(parts)
	if err != nil || !isBytes {
		return frame{body: head}, err
	}
	raw := binary.BigEndian.AppendUint32(nil, uint32(len(head)))
	return frame{binary: true, body: append(append(raw, head...), data...)}, nil
}

func decode(raw frame) (m message, err error) {
	head := raw.body
	if raw.binary {
		if len(head) < 4 || uint64(len(head)) < 4+uint64(binary.BigEndian.Uint32(head)) {
			return m, errors.New("bad binary message")
		}
		end := 4 + int(binary.BigEndian.Uint32(head))
		m.bytes = append([]byte{}, head[end:]...)
		head = head[4:end]
	}
	if err = json.Unmarshal(head, &m.parts); err != nil {
		return m, err
	}
	if len(m.parts) == 0 {
		return m, errors.New("empty message")
	}
	if json.Unmarshal(m.parts[0], &m.name) != nil {
		err = json.Unmarshal(m.parts[0], &m.kind)
	}
	return m, err
}

func withControl(url, value string) string {
	if strings.Contains(url, "?") {
		return url + "&_oxi=" + value
	}
	return url + "?_oxi=" + value
}
