package memread

import (
	"bytes"
	"context"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"
)

func testCall(t *testing.T, list bool, input string, search func(Request) ([]Hit, error)) (string, error, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	done := make(chan error, 1)
	go func() {
		done <- Answer(ctx, b, b, fixture(), search)
		b.Close()
	}()
	client, err := Dial(ctx, scope, a, a)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	a.Close()
	var out bytes.Buffer
	err = client.Serve(ctx, list, strings.NewReader(input), &out)
	client.Close()
	return out.String(), err, <-done
}

func TestSignedSession(t *testing.T) {
	var observed []Request
	search := func(req Request) ([]Hit, error) {
		observed = append(observed, req)
		if req.Question == "Q" {
			return []Hit{{ID: "B", Text: "passage"}}, nil
		}
		return []Hit{}, nil
	}
	input := `{"rooms":["novels"],"question":"Q","limit":2}
{"question":"T","rooms":["novels","history"],"limit":1}
{"question":"F","flat":true,"limit":1}
`
	out, err, peer := testCall(t, false, input, search)
	if err != nil || peer != nil {
		t.Fatal(err, peer)
	}
	want := []Request{{"Q", []string{"B", "a"}, 2}, {"T", []string{"1", "B", "a"}, 1}, {"F", []string{"1", "B", "a"}, 1}}
	if !reflect.DeepEqual(observed, want) {
		t.Fatal("unexpected signed requests", observed)
	}
	if out != `{"hits":[{"id":"B","text":"passage"}],"candidates":2}
{"hits":[],"candidates":3}
{"hits":[],"candidates":3}
` {
		t.Fatal(out)
	}
	out, err, peer = testCall(t, true, "", search)
	if err != nil || peer != nil || len(observed) != 3 || out != `["history","novels"]`+"\n" {
		t.Fatal(err, peer, out)
	}
}

func TestSignedChunking(t *testing.T) {
	query := strings.Repeat("é", 5200)
	text := strings.Repeat("abc", 9000)
	out, err, peer := testCall(t, false, `{"question":"`+query+`","flat":true,"limit":1}`, func(req Request) ([]Hit, error) {
		if req.Question != query {
			return nil, errQuery
		}
		return []Hit{{ID: "B", Text: text}}, nil
	})
	if err != nil || peer != nil || !strings.Contains(out, text) {
		t.Fatal(err, peer)
	}
}

func TestSignedRejectForeignHit(t *testing.T) {
	out, err, peer := testCall(t, false, `{"question":"Q","rooms":["novels"],"limit":1}`, func(Request) ([]Hit, error) {
		return []Hit{{ID: "1", Text: "private"}}, nil
	})
	if out != "" || err == nil || peer != errReply {
		t.Fatal(err, peer, out)
	}
}

func TestStreamValidation(t *testing.T) {
	for _, q := range []string{
		"\n",
		`{"rooms":["novels"],"question":"private","limit":2,"ids":["1"]}`,
		`{"rooms":["novels"],"question":"private","limit":2,"scope":"other"}`,
		`{"rooms":["novels"],"rooms":["history"],"question":"private","limit":2}`,
		`{"rooms":["novels"],"Rooms":["history"],"question":"private","limit":2}`,
		`{"rooms":["novels"],"question":"private","limit":2,"flat":null}`,
		`{"rooms":["novels"],"question":"private","limit":2} {}`,
	} {
		if decode([]byte(q), new(Query)) {
			t.Fatal("accepted malformed selection")
		}
	}
	client := new(Client)
	if err := client.Serve(t.Context(), false, strings.NewReader(strings.Repeat("q", 513<<10)), io.Discard); err != errQuery {
		t.Fatal(err)
	}
}
