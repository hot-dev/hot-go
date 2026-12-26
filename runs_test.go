package hot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func runUpdate(status, result string) string {
	return `{"type":"run:update","run":{"run_id":"r1","status":"` + status + `","result":"` + result + `"}}`
}

func TestRunWaitReconnectsAndReturnsSucceededSnapshot(t *testing.T) {
	handler := &sseSequenceHandler{t: t, responses: [][]string{
		{runUpdate("running", "")},
		{runUpdate("succeeded", "done")},
	}}
	client := newTestClient(t, handler)
	run, err := client.Runs.Wait(context.Background(), "r1", nil)
	if err != nil {
		t.Fatal(err)
	}
	if run["status"] != "succeeded" || run["result"] != "done" {
		t.Fatalf("run = %#v", run)
	}
}

func TestRunWaitReturnsStructuredFailure(t *testing.T) {
	client := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeSSE(t, w, runUpdate("failed", "boom"))
	}))
	_, err := client.Runs.Wait(context.Background(), "r1", nil)
	var runErr *RunWaitError
	if !errors.As(err, &runErr) {
		t.Fatalf("err = %v, want *RunWaitError", err)
	}
	if runErr.Run["status"] != "failed" || runErr.Error() != "hot: boom" {
		t.Fatalf("run error = %#v (%v)", runErr.Run, runErr)
	}
}

func TestRunCancel(t *testing.T) {
	var seen []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		seen = append(seen, r.Method+" "+r.URL.Path+" "+strings.TrimSpace(string(body)))
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/runs/ended/cancel" {
			w.WriteHeader(http.StatusConflict)
			fmt.Fprint(w, `{"error":{"code":"run_not_active","message":"The run has already ended: succeeded"}}`)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprint(w, `{"data":{"run_id":"r1","status":"running"},"meta":{}}`)
	}))
	defer server.Close()
	client, err := NewClient(Config{Token: "token", BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	run, err := client.Runs.Cancel(ctx, "r1", nil)
	if err != nil || run["run_id"] != "r1" || run["status"] != "running" {
		t.Fatalf("run = %v, err = %v", run, err)
	}
	if _, err := client.Runs.Cancel(ctx, "r1", map[string]any{"reason": "Started by mistake"}); err != nil {
		t.Fatal(err)
	}
	_, err = client.Runs.Cancel(ctx, "ended", nil)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 409 || apiErr.Code != "run_not_active" {
		t.Fatalf("err = %v, want 409 run_not_active", err)
	}
	want := []string{
		"POST /v1/runs/r1/cancel",
		`POST /v1/runs/r1/cancel {"reason":"Started by mistake"}`,
		"POST /v1/runs/ended/cancel",
	}
	for i := range want {
		if strings.TrimSpace(seen[i]) != want[i] {
			t.Errorf("request %d = %q, want %q", i, seen[i], want[i])
		}
	}
}
