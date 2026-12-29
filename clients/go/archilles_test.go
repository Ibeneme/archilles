package archilles

import "testing"

// The token must not go to another host because the name contains "ws".
func TestPollAddress(t *testing.T) {
	for in, want := range map[string]string{
		"https://news.example/?token=x": "https://news.example/?token=x",
		"wss://ws.example/":             "https://ws.example/",
	} {
		if got := newPoll(in).url; got != want {
			t.Errorf("%s became %s", in, got)
		}
	}
}
