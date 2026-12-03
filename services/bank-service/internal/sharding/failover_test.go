package sharding

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func response(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}
}

func TestFailoverControllerRequestsPromotionOfSynchronousReplica(t *testing.T) {
	promoted, requested := false, false
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Path {
		case "/cluster":
			leader := "old"
			if promoted {
				leader = "new"
			}
			body, _ := json.Marshal(map[string]any{"members": []map[string]any{{"name": leader, "role": "leader", "state": "running", "lag": 0}, {"name": "new", "role": "sync_standby", "state": "streaming", "lag": 0}}})
			return response(http.StatusOK, string(body)), nil
		case "/primary":
			if promoted {
				return response(http.StatusOK, `{"state":"running"}`), nil
			}
			return response(http.StatusServiceUnavailable, "not primary"), nil
		case "/replica":
			return response(http.StatusOK, `{"state":"streaming"}`), nil
		case "/sync":
			return response(http.StatusOK, `{"state":"sync_standby"}`), nil
		case "/failover":
			var body map[string]string
			if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
				t.Errorf("decode failover body: %v", err)
			}
			if body["candidate"] != "new" || body["leader"] != "" {
				t.Errorf("unsafe failover body: %#v", body)
			}
			requested, promoted = true, true
			return response(http.StatusOK, "success"), nil
		default:
			return response(http.StatusNotFound, ""), nil
		}
	})}
	controller := &FailoverController{Client: client, PollInterval: time.Millisecond, KnownLeader: "old"}
	controller.OnPromoted = func(_ context.Context, old, next string) error {
		if old != "old" || next != "new" {
			t.Errorf("unexpected leaders %s -> %s", old, next)
		}
		return nil
	}
	result, err := controller.RunOnce(context.Background(), []PatroniNode{{Name: "old", URL: "http://old"}, {Name: "new", URL: "http://new"}})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Requested || result.NewPrimary != "new" || !requested || controller.lastLeader != "new" {
		t.Fatalf("unexpected result: %#v requested=%v", result, requested)
	}
}

func TestFailoverControllerNoticesPromotionBeforeItsRequest(t *testing.T) {
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/cluster" {
			return response(http.StatusOK, `{"members":[{"name":"new","role":"leader","state":"running"}]}`), nil
		}
		if req.URL.Path == "/primary" {
			return response(http.StatusOK, `{"state":"running"}`), nil
		}
		return response(http.StatusNotFound, ""), nil
	})}
	calls := 0
	controller := &FailoverController{Client: client, KnownLeader: "old", OnPromoted: func(context.Context, string, string) error { calls++; return nil }}
	nodes := []PatroniNode{{Name: "new", URL: "http://new"}}
	result, err := controller.RunOnce(context.Background(), nodes)
	if err != nil {
		t.Fatal(err)
	}
	if result.Requested || result.OldPrimary != "old" || result.NewPrimary != "new" || calls != 1 {
		t.Fatalf("promotion was not observed: %#v calls=%d", result, calls)
	}
	_, err = controller.RunOnce(context.Background(), nodes)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("callback repeated for same leader: %d", calls)
	}
}

func TestParseLagHandlesUnknownAndNumericRepresentations(t *testing.T) {
	if got, ok := parseLag(json.RawMessage(`0`)); !ok || got != 0 {
		t.Fatalf("numeric zero lag: %d %v", got, ok)
	}
	if got, ok := parseLag(json.RawMessage(`"12"`)); !ok || got != 12 {
		t.Fatalf("numeric string lag: %d %v", got, ok)
	}
	if _, ok := parseLag(json.RawMessage(`"unknown"`)); ok {
		t.Fatal("unknown lag must not qualify a failover candidate")
	}
}
