package archilles

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"
)

type wsLink struct{ conn *websocket.Conn }

func dialWS(ctx context.Context, url string) (*wsLink, error) {
	conn, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(-1)
	return &wsLink{conn}, nil
}

func (l *wsLink) read(ctx context.Context) (frame, error) {
	kind, body, err := l.conn.Read(ctx)
	return frame{binary: kind == websocket.MessageBinary, body: body}, err
}

func (l *wsLink) write(ctx context.Context, f frame) error {
	kind := websocket.MessageText
	if f.binary {
		kind = websocket.MessageBinary
	}
	return l.conn.Write(ctx, kind, f.body)
}

func (l *wsLink) ping(ctx context.Context) error { return l.conn.Ping(ctx) }
func (l *wsLink) close()                         { _ = l.conn.CloseNow() }

// pollLink is HTTP long-polling. Each poll says how many messages have arrived,
// so the server sends again whatever was lost with a failed response.
type pollLink struct {
	url      string
	token    string
	received int
	inbox    []json.RawMessage
}

var errGone = errors.New("archilles: session ended")

func newPoll(url string) *pollLink {
	if rest, ok := strings.CutPrefix(url, "ws"); ok {
		url = "http" + rest
	}
	return &pollLink{url: url}
}

func (l *pollLink) call(ctx context.Context, control string, body []byte, limit time.Duration) ([]json.RawMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	method := http.MethodGet
	if body != nil {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, withControl(l.url, control), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: HTTP %d", errGone, res.StatusCode)
	}
	var frames []json.RawMessage
	return frames, json.NewDecoder(res.Body).Decode(&frames)
}

func (l *pollLink) read(ctx context.Context) (frame, error) {
	for failures := 0; len(l.inbox) == 0; {
		control := "poll"
		if l.token != "" {
			control = fmt.Sprintf("%s.%d", l.token, l.received)
		}
		frames, err := l.call(ctx, control, nil, 30*time.Second)
		if err != nil {
			if failures++; l.token == "" || failures > 3 || errors.Is(err, errGone) || ctx.Err() != nil {
				return frame{}, err
			}
			select {
			case <-time.After(time.Second):
			case <-ctx.Done():
			}
			continue
		}
		failures = 0
		l.received += len(frames)
		l.inbox = frames
		if l.token == "" && len(frames) == 0 {
			return frame{}, errGone
		}
	}
	raw := l.inbox[0]
	l.inbox = l.inbox[1:]
	var text string
	if json.Unmarshal(raw, &text) == nil {
		if l.token == "" && strings.HasPrefix(text, "[0,") {
			var hello []any
			if err := json.Unmarshal([]byte(text), &hello); err != nil || len(hello) < 3 {
				return frame{}, errGone
			}
			l.token, _ = hello[2].(string)
		}
		return frame{body: []byte(text)}, nil
	}
	var wrapped struct{ B []byte }
	err := json.Unmarshal(raw, &wrapped)
	return frame{binary: true, body: wrapped.B}, err
}

func (l *pollLink) write(ctx context.Context, f frame) error {
	var item any = string(f.body)
	if f.binary {
		item = map[string]string{"b": base64.StdEncoding.EncodeToString(f.body)}
	}
	body, err := json.Marshal([]any{item})
	if err == nil {
		_, err = l.call(ctx, l.token, body, 15*time.Second)
	}
	return err
}

func (l *pollLink) ping(context.Context) error { return nil } // every poll already proves the connection works

func (l *pollLink) close() {
	if l.token != "" {
		_, _ = l.call(context.Background(), l.token+".close", []byte("[]"), 2*time.Second)
	}
}
