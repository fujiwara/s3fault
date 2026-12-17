package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fujiwara/s3fault"
)

func TestParseRule(t *testing.T) {
	for _, c := range []struct {
		spec  string
		fault string // of the fault, or of the delays for a rule that passes
		rate  float64
		ops   []string
	}{
		{spec: "SlowDown:1%", fault: "503 SlowDown", rate: 0.01},
		{spec: "InternalError:0.5", fault: "500 InternalError", rate: 0.5},
		{spec: "LostReply:0.5%:PutObject,DeleteObject", fault: "lost reply", rate: 0.005, ops: []string{"PutObject", "DeleteObject"}},
		{spec: "ConnError:100%", fault: "connection error", rate: 1},
		{spec: "Hang:1:GetObject", fault: "hang", rate: 1, ops: []string{"GetObject"}},
		{spec: "HangReply:1%", fault: "hang after the reply", rate: 0.01},
		{spec: "Status=429/TooManyRequests:2%", fault: "429 TooManyRequests", rate: 0.02},
		{spec: "TruncateBody=100:1%:GetObject", fault: "body truncated at 100", rate: 0.01, ops: []string{"GetObject"}},
		{spec: "TruncateRequestBody=0:1%", fault: "request body truncated at 0", rate: 0.01},
		{spec: "Delay=2s:1%", fault: "2s/0s", rate: 0.01},
		{spec: "DelayReply=300ms:10%:UploadPart", fault: "0s/300ms", rate: 0.1, ops: []string{"UploadPart"}},
	} {
		r, err := parseRule(c.spec)
		if err != nil {
			t.Errorf("%s: %v", c.spec, err)
			continue
		}
		got := r.fault.String()
		if r.passes {
			got = r.delay.String() + "/" + r.replyDelay.String()
		}
		if got != c.fault || r.rate != c.rate || strings.Join(r.ops, ",") != strings.Join(c.ops, ",") {
			t.Errorf("%s: got %q at %v for %v", c.spec, got, r.rate, r.ops)
		}
	}
	for _, spec := range []string{
		"", "SlowDown", "SlowDown:", "SlowDown:0", "SlowDown:101%", "SlowDown:-1%", "SlowDown:x", "SlowDown:1%:", "SlowDown:1%:PutObject,",
		"SlowDown:1%:PutObject:more", "Nothing:1%", "SlowDown=1:1%", "Status:1%", "Status=503:1%", "Status=x/Code:1%", "Status=99/Code:1%",
		"TruncateBody:1%", "TruncateBody=-1:1%", "TruncateBody=x:1%", "Delay:1%", "Delay=0s:1%", "Delay=fast:1%", "DelayReply=:1%",
	} {
		if r, err := parseRule(spec); err == nil {
			t.Errorf("%q: no error, got %+v", spec, r)
		}
	}
}

func TestNewProxyErrors(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"-target", "127.0.0.1:9000"},
		{"-target", "ftp://127.0.0.1"},
		{"-target", "http://127.0.0.1:9000", "extra"},
		{"-target", "http://127.0.0.1:9000", "-delay", "-1s"},
		{"-target", "http://127.0.0.1:9000", "-fault", "Nothing:1%"},
	} {
		if _, err := newProxy(args, io.Discard, io.Discard); err == nil {
			t.Errorf("%v: no error", args)
		}
	}
}

func TestVersion(t *testing.T) {
	var out bytes.Buffer
	if _, err := newProxy([]string{"-version"}, &out, io.Discard); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("err=%v, want flag.ErrHelp", err)
	}
	if !regexp.MustCompile(`^s3fault \S+\n$`).MatchString(out.String()) {
		t.Errorf("printed %q", out.String())
	}
	version = "1.2.3"
	defer func() { version = "" }()
	if got := versionString(); got != "v1.2.3" {
		t.Errorf("version %q", got)
	}
}

// target is a stand-in for an S3 server that counts what reaches it.
type target struct {
	*httptest.Server
	mu   sync.Mutex
	seen map[string]int // by method
}

func newTarget(t *testing.T) *target {
	tg := &target{seen: make(map[string]int)}
	tg.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		tg.mu.Lock()
		tg.seen[r.Method]++
		tg.mu.Unlock()
		io.WriteString(w, "from the target")
	}))
	t.Cleanup(tg.Close)
	return tg
}

func (tg *target) count(method string) int {
	tg.mu.Lock()
	defer tg.mu.Unlock()
	return tg.seen[method]
}

// start runs a proxy for the target with more arguments and returns its URL
// and what it logs.
func start(t *testing.T, tg *target, args ...string) (*proxy, string, *bytes.Buffer) {
	t.Helper()
	var logs bytes.Buffer
	p, err := newProxy(append([]string{"-target", tg.URL, "-seed", "1"}, args...), io.Discard, &logs)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(p.faults.Handler(p.target))
	t.Cleanup(srv.Close)
	return p, srv.URL, &logs
}

func do(t *testing.T, method, url string) (int, string, error) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader("body"))
	if err != nil {
		t.Fatal(err)
	}
	// A client of its own, so that no request is sent again on another
	// connection after one broke.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body), err
}

func TestProxyPasses(t *testing.T) {
	tg := newTarget(t)
	p, url, logs := start(t, tg)
	status, body, err := do(t, "GET", url+"/bucket/key")
	if err != nil || status != 200 || body != "from the target" {
		t.Fatalf("got %d %q, %v", status, body, err)
	}
	if logs.Len() != 0 {
		t.Errorf("logged %q", logs)
	}
	if got := p.summary(); got != "1 requests" {
		t.Errorf("summary %q", got)
	}
}

func TestProxyFaults(t *testing.T) {
	tg := newTarget(t)
	p, url, logs := start(t, tg,
		"-fault", "SlowDown:100%:PutObject",
		"-fault", "LostReply:100%:DeleteObject",
		"-fault", "Status=429/TooManyRequests:100%:HeadObject",
		"-fault", "InternalError:100%:PutObject", // never reached
	)
	if status, body, err := do(t, "PUT", url+"/bucket/key"); err != nil || status != 503 || !strings.Contains(body, "<Code>SlowDown</Code>") {
		t.Errorf("PUT: got %d %q, %v", status, body, err)
	}
	if status, _, err := do(t, "HEAD", url+"/bucket/key"); err != nil || status != 429 {
		t.Errorf("HEAD: got %d, %v", status, err)
	}
	if status, _, err := do(t, "DELETE", url+"/bucket/key"); err == nil {
		t.Errorf("DELETE: got %d, want a broken connection", status)
	}
	if status, _, err := do(t, "GET", url+"/bucket/key"); err != nil || status != 200 {
		t.Errorf("GET: got %d, %v", status, err)
	}
	// The lost reply was one for a request that the target did get.
	if tg.count("PUT") != 0 || tg.count("HEAD") != 0 || tg.count("DELETE") != 1 || tg.count("GET") != 1 {
		t.Errorf("the target saw %v", tg.seen)
	}
	want := "4 requests\n  1 DeleteObject: LostReply:100%:DeleteObject\n  1 HeadObject: Status=429/TooManyRequests:100%:HeadObject\n  1 PutObject: SlowDown:100%:PutObject"
	if got := p.summary(); got != want {
		t.Errorf("summary:\n%s\nwant:\n%s", got, want)
	}
	for _, line := range []string{"PutObject bucket/key: 503 SlowDown", "DeleteObject bucket/key: lost reply", "HeadObject bucket/key: 429 TooManyRequests"} {
		if !strings.Contains(logs.String(), line) {
			t.Errorf("no %q in the log:\n%s", line, logs)
		}
	}
}

func TestProxyQuiet(t *testing.T) {
	tg := newTarget(t)
	p, url, logs := start(t, tg, "-quiet", "-fault", "SlowDown:100%")
	if status, _, err := do(t, "GET", url+"/bucket/key"); err != nil || status != 503 {
		t.Errorf("got %d, %v", status, err)
	}
	if logs.Len() != 0 {
		t.Errorf("logged %q", logs)
	}
	if got := p.summary(); !strings.Contains(got, "1 GetObject: SlowDown:100%") {
		t.Errorf("summary %q", got)
	}
}

func TestProxyDelays(t *testing.T) {
	tg := newTarget(t)
	_, url, _ := start(t, tg, "-delay", "40ms", "-delay-reply", "40ms",
		"-fault", "Delay=100ms:100%:PutObject", "-fault", "DelayReply=100ms:100%:DeleteObject")
	for method, want := range map[string]time.Duration{"GET": 80 * time.Millisecond, "PUT": 180 * time.Millisecond, "DELETE": 180 * time.Millisecond} {
		begin := time.Now()
		status, _, err := do(t, method, url+"/bucket/key")
		took := time.Since(begin)
		if err != nil || status != 200 {
			t.Errorf("%s: got %d, %v", method, status, err)
		}
		if took < want {
			t.Errorf("%s took %s, want at least %s", method, took, want)
		}
	}
}

// The delays for every request apply to those that meet a fault too.
func TestProxyDelaysFaults(t *testing.T) {
	tg := newTarget(t)
	_, url, logs := start(t, tg, "-delay", "40ms", "-delay-reply", "60ms",
		"-fault", "SlowDown:100%:PutObject", "-fault", "LostReply:100%:DeleteObject", "-fault", "TruncateBody=4:100%:GetObject")
	const want = 100 * time.Millisecond

	begin := time.Now()
	if status, _, err := do(t, "PUT", url+"/bucket/key"); err != nil || status != 503 || time.Since(begin) < want {
		t.Errorf("PUT: got %d, %v after %s", status, err, time.Since(begin))
	}
	begin = time.Now()
	if status, _, err := do(t, "DELETE", url+"/bucket/key"); err == nil || time.Since(begin) < want {
		t.Errorf("DELETE: got %d, %v after %s, want a broken connection", status, err, time.Since(begin))
	}
	begin = time.Now()
	if status, body, err := do(t, "GET", url+"/bucket/key"); err == nil || body != "from" || time.Since(begin) < want {
		t.Errorf("GET: got %d %q, %v after %s, want a body that breaks off", status, body, err, time.Since(begin))
	}
	if tg.count("PUT") != 0 || tg.count("DELETE") != 1 || tg.count("GET") != 1 {
		t.Errorf("the target saw %d PUT, %d DELETE, %d GET", tg.count("PUT"), tg.count("DELETE"), tg.count("GET"))
	}
	for _, line := range []string{
		"PutObject bucket/key: 503 SlowDown after 100ms",
		"DeleteObject bucket/key: lost reply, reply held for 60ms after 40ms",
		"GetObject bucket/key: body truncated at 4, reply held for 60ms after 40ms",
	} {
		if !strings.Contains(logs.String(), line) {
			t.Errorf("no %q in the log:\n%s", line, logs)
		}
	}
}

// decisions returns which of n requests meet a fault.
func decisions(t *testing.T, seed string, n int) string {
	p, err := newProxy([]string{"-target", "http://127.0.0.1:1", "-seed", seed, "-quiet", "-fault", "SlowDown:30%"}, io.Discard, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for range n {
		if p.decide(s3fault.Request{Op: s3fault.PutObject}).String() == "pass" {
			b.WriteByte('.')
		} else {
			b.WriteByte('x')
		}
	}
	return b.String()
}

func TestSeedAndRate(t *testing.T) {
	const n = 2000
	a, b, other := decisions(t, "7", n), decisions(t, "7", n), decisions(t, "8", n)
	if a != b {
		t.Error("the same seed gave other decisions")
	}
	if a == other {
		t.Error("another seed gave the same decisions")
	}
	if hits := strings.Count(a, "x"); hits < n*25/100 || hits > n*35/100 {
		t.Errorf("%d of %d requests failed at a rate of 30%%", hits, n)
	}
}

func TestServe(t *testing.T) {
	tg := newTarget(t)
	var logs syncBuffer
	p, err := newProxy([]string{"-target", tg.URL, "-listen", "127.0.0.1:0", "-fault", "HangReply:100%:DeleteObject"}, io.Discard, &logs)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.serve(ctx) }()

	addr := regexp.MustCompile(`listening on (http://[0-9.:]+) for ` + regexp.QuoteMeta(tg.URL) + `, seed [1-9]`)
	var url string
	for range 500 {
		if m := addr.FindStringSubmatch(logs.String()); m != nil {
			url = m[1]
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if url == "" {
		t.Fatalf("no address in the log: %q", logs.String())
	}
	if status, body, err := do(t, "GET", url+"/bucket/key"); err != nil || status != 200 || body != "from the target" {
		t.Fatalf("got %d %q, %v", status, body, err)
	}
	// A request that hangs does not keep the proxy from ending.
	go func() {
		req, _ := http.NewRequest("DELETE", url+"/bucket/key", nil)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	for tg.count("DELETE") == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the proxy did not end")
	}
	if !strings.Contains(logs.String(), "2 requests\n  1 DeleteObject: HangReply:100%:DeleteObject") {
		t.Errorf("no summary in the log: %q", logs.String())
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
