package s3fault_test

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/fujiwara/s3fault"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// answer is a server that answers every request with 200 and a body.
func answer(body string, sent *int) roundTripFunc {
	return func(req *http.Request) (*http.Response, error) {
		if sent != nil {
			*sent++
		}
		if req.Body != nil {
			_, _ = io.Copy(io.Discard, req.Body)
			req.Body.Close()
		}
		return &http.Response{
			Status: "200 OK", StatusCode: http.StatusOK,
			Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
			Header:        http.Header{},
			Body:          io.NopCloser(strings.NewReader(body)),
			ContentLength: int64(len(body)),
			Request:       req,
		}, nil
	}
}

// TestClassify checks what hand-made requests are taken for. The requests of
// a real SDK client are tested in the sdktest module.
func TestClassify(t *testing.T) {
	type want struct {
		op, bucket, key string
		conditional     bool
	}
	tests := []struct {
		name   string
		method string
		url    string
		header http.Header
		opts   []s3fault.Option
		want   want
	}{
		{name: "service", method: "GET", url: "http://127.0.0.1:9000/",
			want: want{op: s3fault.ListBuckets}},
		{name: "path-style bucket", method: "GET", url: "http://127.0.0.1:9000/b?list-type=2&prefix=p%2F",
			want: want{op: s3fault.ListObjectsV2, bucket: "b"}},
		{name: "path-style bucket sub-resource", method: "PUT", url: "http://127.0.0.1:9000/b?versioning",
			want: want{op: "PutBucketVersioning", bucket: "b"}},
		{name: "path-style object", method: "PUT", url: "http://127.0.0.1:9000/b/dir/a%20key",
			want: want{op: s3fault.PutObject, bucket: "b", key: "dir/a key"}},
		{name: "conditional", method: "PUT", url: "http://127.0.0.1:9000/b/k",
			header: http.Header{"If-None-Match": {"*"}},
			want:   want{op: s3fault.PutObject, bucket: "b", key: "k", conditional: true}},
		{name: "copy", method: "PUT", url: "http://127.0.0.1:9000/b/k",
			header: http.Header{"X-Amz-Copy-Source": {"b/src"}},
			want:   want{op: s3fault.CopyObject, bucket: "b", key: "k"}},
		{name: "part", method: "PUT", url: "http://127.0.0.1:9000/b/k?partNumber=2&uploadId=u",
			want: want{op: s3fault.UploadPart, bucket: "b", key: "k"}},
		{name: "part copy", method: "PUT", url: "http://127.0.0.1:9000/b/k?partNumber=2&uploadId=u",
			header: http.Header{"X-Amz-Copy-Source": {"b/src"}},
			want:   want{op: s3fault.UploadPartCopy, bucket: "b", key: "k"}},
		{name: "complete", method: "POST", url: "http://127.0.0.1:9000/b/k?uploadId=u",
			want: want{op: s3fault.CompleteMultipartUpload, bucket: "b", key: "k"}},
		{name: "abort", method: "DELETE", url: "http://127.0.0.1:9000/b/k?uploadId=u",
			want: want{op: s3fault.AbortMultipartUpload, bucket: "b", key: "k"}},
		{name: "object sub-resource", method: "GET", url: "http://127.0.0.1:9000/b/k?tagging",
			want: want{op: "GetObjectTagging", bucket: "b", key: "k"}},
		{name: "delete objects", method: "POST", url: "http://127.0.0.1:9000/b?delete",
			want: want{op: s3fault.DeleteObjects, bucket: "b"}},
		{name: "unknown", method: "PATCH", url: "http://127.0.0.1:9000/b/k",
			want: want{op: "PATCH", bucket: "b", key: "k"}},
		{name: "virtual-hosted on AWS", method: "GET", url: "https://b.s3.ap-northeast-1.amazonaws.com/dir/k",
			want: want{op: s3fault.GetObject, bucket: "b", key: "dir/k"}},
		{name: "dual-stack on AWS", method: "HEAD", url: "https://my.bucket.s3.dualstack.us-east-1.amazonaws.com/k",
			want: want{op: s3fault.HeadObject, bucket: "my.bucket", key: "k"}},
		{name: "path-style on AWS", method: "GET", url: "https://s3.ap-northeast-1.amazonaws.com/b/k",
			want: want{op: s3fault.GetObject, bucket: "b", key: "k"}},
		{name: "virtual-hosted on a named endpoint", method: "DELETE", url: "https://b.storage.example.test:8443/k",
			opts: []s3fault.Option{s3fault.WithEndpointHost("storage.example.test")},
			want: want{op: s3fault.DeleteObject, bucket: "b", key: "k"}},
		{name: "path-style on a named endpoint", method: "GET", url: "https://storage.example.test/b/k",
			opts: []s3fault.Option{s3fault.WithEndpointHost("storage.example.test")},
			want: want{op: s3fault.GetObject, bucket: "b", key: "k"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			faults := s3fault.New(answer("", nil), tt.opts...)
			var seen []s3fault.Request
			faults.SetHook(func(r s3fault.Request) s3fault.Fault {
				seen = append(seen, r)
				return s3fault.Pass
			})
			req, err := http.NewRequest(tt.method, tt.url, nil)
			if err != nil {
				t.Fatal(err)
			}
			maps.Copy(req.Header, tt.header)
			resp, err := faults.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if len(seen) != 1 {
				t.Fatalf("%d requests", len(seen))
			}
			got := want{op: seen[0].Op, bucket: seen[0].Bucket, key: seen[0].Key, conditional: seen[0].Conditional}
			if got != tt.want {
				t.Errorf("got %+v\nwant %+v", got, tt.want)
			}
			if seen[0].HTTP != req {
				t.Error("the hook did not get the HTTP request")
			}
		})
	}
}

func TestFaults(t *testing.T) {
	const body = "0123456789"
	newRequest := func(ctx context.Context, method string) *http.Request {
		req, err := http.NewRequestWithContext(ctx, method, "http://127.0.0.1:1/bucket/key", nil)
		if err != nil {
			t.Fatal(err)
		}
		return req
	}
	var sent int
	faults := s3fault.New(answer(body, &sent))
	do := func(f s3fault.Fault, method string) (*http.Response, error) {
		sent = 0
		faults.SetHook(func(s3fault.Request) s3fault.Fault { return f })
		return faults.RoundTrip(newRequest(context.Background(), method))
	}
	read := func(resp *http.Response) (string, error) {
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		return string(b), err
	}

	t.Run("Pass", func(t *testing.T) {
		resp, err := do(s3fault.Pass, http.MethodGet)
		if err != nil || sent != 1 {
			t.Fatalf("err=%v sent=%d", err, sent)
		}
		if got, err := read(resp); got != body || err != nil {
			t.Errorf("body %q, %v", got, err)
		}
	})
	t.Run("ConnError", func(t *testing.T) {
		_, err := do(s3fault.ConnError, http.MethodPut)
		if !errors.Is(err, s3fault.ErrInjected) || sent != 0 {
			t.Errorf("err=%v sent=%d, want an injected error and no request", err, sent)
		}
	})
	t.Run("LostReply", func(t *testing.T) {
		_, err := do(s3fault.LostReply, http.MethodPut)
		if !errors.Is(err, s3fault.ErrInjected) || sent != 1 {
			t.Errorf("err=%v sent=%d, want an injected error and one request", err, sent)
		}
	})
	t.Run("Status", func(t *testing.T) {
		resp, err := do(s3fault.Status(http.StatusForbidden, "AccessDenied", "no <entry> & no exit"), http.MethodGet)
		if err != nil || sent != 0 {
			t.Fatalf("err=%v sent=%d", err, sent)
		}
		got, _ := read(resp)
		if resp.StatusCode != http.StatusForbidden || !strings.Contains(got, "<Code>AccessDenied</Code>") ||
			!strings.Contains(got, "no &lt;entry&gt; &amp; no exit") {
			t.Errorf("status %d, body %s", resp.StatusCode, got)
		}
		resp, err = do(s3fault.SlowDown, http.MethodHead)
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := read(resp); resp.StatusCode != http.StatusServiceUnavailable || got != "" {
			t.Errorf("HEAD: status %d, body %q, want 503 without a body", resp.StatusCode, got)
		}
	})
	t.Run("TruncateBody", func(t *testing.T) {
		resp, err := do(s3fault.TruncateBody(4), http.MethodGet)
		if err != nil || sent != 1 {
			t.Fatalf("err=%v sent=%d", err, sent)
		}
		if got, err := read(resp); got != body[:4] || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("body %q, %v, want %q and io.ErrUnexpectedEOF", got, err, body[:4])
		}
	})
	t.Run("Delay", func(t *testing.T) {
		start := time.Now()
		resp, err := do(s3fault.Delay(50*time.Millisecond), http.MethodGet)
		if err != nil || sent != 1 || time.Since(start) < 50*time.Millisecond {
			t.Fatalf("err=%v sent=%d after %s", err, sent, time.Since(start))
		}
		resp.Body.Close()

		faults.SetHook(func(s3fault.Request) s3fault.Fault { return s3fault.ConnError.After(time.Minute) })
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		sent = 0
		_, err = faults.RoundTrip(newRequest(ctx, http.MethodGet))
		if !errors.Is(err, context.DeadlineExceeded) || sent != 0 {
			t.Errorf("err=%v sent=%d, want the deadline of the request", err, sent)
		}
	})
	t.Run("AfterReply", func(t *testing.T) {
		start := time.Now()
		_, err := do(s3fault.LostReply.AfterReply(50*time.Millisecond), http.MethodPut)
		if !errors.Is(err, s3fault.ErrInjected) || sent != 1 || time.Since(start) < 50*time.Millisecond {
			t.Errorf("LostReply: err=%v sent=%d after %s", err, sent, time.Since(start))
		}
		start = time.Now()
		resp, err := do(s3fault.TruncateBody(4).AfterReply(50*time.Millisecond), http.MethodGet)
		if err != nil || sent != 1 || time.Since(start) < 50*time.Millisecond {
			t.Fatalf("TruncateBody: err=%v sent=%d after %s", err, sent, time.Since(start))
		}
		if got, err := read(resp); got != body[:4] || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("TruncateBody: body %q, %v", got, err)
		}
		// Nothing is sent, so there is no reply to wait for.
		start = time.Now()
		resp, err = do(s3fault.SlowDown.AfterReply(time.Minute), http.MethodGet)
		if err != nil || sent != 0 || time.Since(start) > 10*time.Second {
			t.Fatalf("SlowDown: err=%v sent=%d after %s", err, sent, time.Since(start))
		}
		resp.Body.Close()
		if got, want := s3fault.LostReply.AfterReply(time.Second).After(time.Minute).String(), "lost reply, reply held for 1s after 1m0s"; got != want {
			t.Errorf("String: %q, want %q", got, want)
		}

		// The caller gives up during the wait: the server has seen the request.
		faults.SetHook(func(s3fault.Request) s3fault.Fault { return s3fault.LostReply.AfterReply(time.Minute) })
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		sent = 0
		_, err = faults.RoundTrip(newRequest(ctx, http.MethodPut))
		if !errors.Is(err, context.DeadlineExceeded) || sent != 1 {
			t.Errorf("err=%v sent=%d, want the deadline of the request", err, sent)
		}
	})
	t.Run("DelayReply", func(t *testing.T) {
		start := time.Now()
		resp, err := do(s3fault.DelayReply(50*time.Millisecond), http.MethodGet)
		if err != nil || sent != 1 || time.Since(start) < 50*time.Millisecond {
			t.Fatalf("err=%v sent=%d after %s", err, sent, time.Since(start))
		}
		if got, err := read(resp); got != body || err != nil {
			t.Errorf("body %q, %v", got, err)
		}

		// The caller gives up, but the server has seen the request.
		faults.SetHook(func(s3fault.Request) s3fault.Fault { return s3fault.DelayReply(time.Minute) })
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		sent = 0
		_, err = faults.RoundTrip(newRequest(ctx, http.MethodPut))
		if !errors.Is(err, context.DeadlineExceeded) || sent != 1 {
			t.Errorf("err=%v sent=%d, want the deadline of the request and one request", err, sent)
		}
	})
	t.Run("Hang", func(t *testing.T) {
		for _, tt := range []struct {
			fault    s3fault.Fault
			wantSent int
		}{{s3fault.Hang, 0}, {s3fault.HangReply, 1}} {
			faults.SetHook(func(s3fault.Request) s3fault.Fault { return tt.fault })
			sent = 0
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() {
				_, err := faults.RoundTrip(newRequest(ctx, http.MethodPut))
				done <- err
			}()
			select {
			case err := <-done:
				t.Errorf("%s: returned %v before the request was canceled", tt.fault, err)
			case <-time.After(50 * time.Millisecond):
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) || sent != tt.wantSent {
					t.Errorf("%s: err=%v sent=%d, want context.Canceled and %d sent", tt.fault, err, sent, tt.wantSent)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("%s: did not return after the request was canceled", tt.fault)
			}
		}
	})
}

func TestFailNextAndCount(t *testing.T) {
	faults := s3fault.New(answer("", nil))
	faults.FailNext(s3fault.PutObject, 2, s3fault.ConnError)
	do := func(method string) error {
		req, _ := http.NewRequest(method, "http://127.0.0.1:1/bucket/key", nil)
		resp, err := faults.RoundTrip(req)
		if err == nil {
			resp.Body.Close()
		}
		return err
	}
	if err := do(http.MethodGet); err != nil {
		t.Errorf("GET: %v", err)
	}
	for i, want := range []bool{true, true, false} {
		if err := do(http.MethodPut); (err != nil) != want {
			t.Errorf("PUT %d: %v", i, err)
		}
	}
	if p, g := faults.Count(s3fault.PutObject), faults.Count(s3fault.GetObject); p != 3 || g != 1 {
		t.Errorf("counted %d PutObject and %d GetObject, want 3 and 1", p, g)
	}
	faults.ResetCounts()
	if n := faults.Count(s3fault.PutObject); n != 0 {
		t.Errorf("%d after the reset", n)
	}
	for _, f := range []s3fault.Fault{s3fault.Pass, s3fault.ConnError, s3fault.LostReply, s3fault.SlowDown, s3fault.TruncateBody(1), s3fault.Delay(time.Second), s3fault.DelayReply(time.Second), s3fault.Hang, s3fault.HangReply, s3fault.TruncateRequestBody(1)} {
		if f.String() == "" {
			t.Errorf("%#v has no description", f)
		}
	}
}

// TestHookCallsTransport checks that a hook can use the Transport it is
// installed on.
func TestHookCallsTransport(t *testing.T) {
	faults := s3fault.New(answer("", nil))
	do := func(method string) error {
		req, _ := http.NewRequest(method, "http://127.0.0.1:1/bucket/key", nil)
		done := make(chan error, 1)
		go func() {
			resp, err := faults.RoundTrip(req)
			if err == nil {
				resp.Body.Close()
			}
			done <- err
		}()
		select {
		case err := <-done:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("the request did not return: the hook is blocked")
			return nil
		}
	}

	// Fail PutObject from the second request on.
	faults.SetHook(func(r s3fault.Request) s3fault.Fault {
		if r.Op == s3fault.PutObject && faults.Count(s3fault.PutObject) >= 2 {
			return s3fault.ConnError
		}
		return s3fault.Pass
	})
	for i, want := range []bool{false, true, true} {
		if err := do(http.MethodPut); (err != nil) != want {
			t.Errorf("PUT %d: %v", i, err)
		}
	}

	// A hook that replaces itself and resets the counts.
	faults.SetHook(func(r s3fault.Request) s3fault.Fault {
		faults.ResetCounts()
		faults.FailNext(s3fault.GetObject, 1, s3fault.ConnError)
		return s3fault.Pass
	})
	if err := do(http.MethodPut); err != nil {
		t.Errorf("PUT: %v", err)
	}
	if n := faults.Count(s3fault.PutObject); n != 0 {
		t.Errorf("%d PutObject after the reset in the hook", n)
	}
	if err := do(http.MethodGet); !errors.Is(err, s3fault.ErrInjected) {
		t.Errorf("GET: %v, want the fault that the hook installed", err)
	}
	faults.SetHook(func(s3fault.Request) s3fault.Fault {
		faults.SetHook(nil)
		return s3fault.ConnError
	})
	if err := do(http.MethodGet); !errors.Is(err, s3fault.ErrInjected) {
		t.Errorf("GET: %v", err)
	}
	if err := do(http.MethodGet); err != nil {
		t.Errorf("GET after the hook removed itself: %v", err)
	}
}

// TestDo checks the Transport as an HTTP client, on top of an HTTP client.
func TestDo(t *testing.T) {
	var sent int
	base := &http.Client{Transport: answer("ok", &sent)}
	var faults s3fault.Doer = s3fault.NewWithClient(base)
	faults.(*s3fault.Transport).FailNext(s3fault.GetObject, 1, s3fault.ConnError)
	do := func() (*http.Response, error) {
		req, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:1/bucket/key", nil)
		return faults.Do(req)
	}
	if _, err := do(); !errors.Is(err, s3fault.ErrInjected) || sent != 0 {
		t.Errorf("err=%v sent=%d, want an injected error and no request", err, sent)
	}
	resp, err := do()
	if err != nil || sent != 1 {
		t.Fatalf("err=%v sent=%d", err, sent)
	}
	defer resp.Body.Close()
	if b, _ := io.ReadAll(resp.Body); string(b) != "ok" {
		t.Errorf("body %q", b)
	}

	// A nil client is the default transport, as for New.
	if s3fault.NewWithClient(nil) == nil {
		t.Error("no Transport for a nil client")
	}
}

func TestAttempt(t *testing.T) {
	tests := []struct {
		header, id string
		want       int
	}{
		{header: "attempt=1; max=3", id: "abc", want: 1},
		{header: "ttl=20260101T000000Z; attempt=2; max=3", id: "abc", want: 2},
		{header: "attempt=12", want: 12},
		{header: "max=3"},
		{header: "attempt=x; max=3"},
		{header: "attempt=-1"},
		{},
	}
	for _, tt := range tests {
		faults := s3fault.New(answer("", nil))
		var got s3fault.Request
		faults.SetHook(func(r s3fault.Request) s3fault.Fault {
			got = r
			return s3fault.ConnError
		})
		req, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:1/bucket/key", nil)
		if tt.header != "" {
			req.Header.Set("Amz-Sdk-Request", tt.header)
		}
		if tt.id != "" {
			req.Header.Set("Amz-Sdk-Invocation-Id", tt.id)
		}
		_, _ = faults.RoundTrip(req)
		if got.Attempt != tt.want || got.InvocationID != tt.id {
			t.Errorf("%q: attempt %d of %q, want %d of %q", tt.header, got.Attempt, got.InvocationID, tt.want, tt.id)
		}
	}
}

func TestRequests(t *testing.T) {
	do := func(faults *s3fault.Transport, method, path string) {
		req, _ := http.NewRequest(method, "http://127.0.0.1:1"+path, nil)
		req.Header.Set("Amz-Sdk-Request", "attempt=2; max=3")
		if resp, err := faults.RoundTrip(req); err == nil {
			resp.Body.Close()
		}
	}
	faults := s3fault.New(answer("", nil))
	do(faults, http.MethodGet, "/")
	faults.FailNext(s3fault.PutObject, 1, s3fault.LostReply)
	do(faults, http.MethodPut, "/bucket/key")
	do(faults, http.MethodPut, "/bucket/key")
	do(faults, http.MethodGet, "/bucket?list-type=2")

	got := faults.Requests()
	want := []string{
		"ListBuckets (attempt 2): pass",
		"PutObject bucket/key (attempt 2): lost reply",
		"PutObject bucket/key (attempt 2): pass",
		"ListObjectsV2 bucket (attempt 2): pass",
	}
	if len(got) != len(want) {
		t.Fatalf("%d records, want %d: %v", len(got), len(want), got)
	}
	for i, r := range got {
		if r.String() != want[i] {
			t.Errorf("record %d: %q, want %q", i, r, want[i])
		}
		if r.Request.HTTP != nil {
			t.Errorf("record %d keeps the HTTP request", i)
		}
	}
	if got[1].Fault != s3fault.LostReply || got[1].Request.Key != "key" {
		t.Errorf("record 1: %+v", got[1])
	}

	// The list is a copy, and ResetCounts empties it.
	got[0].Request.Op = "changed"
	if op := faults.Requests()[0].Request.Op; op != s3fault.ListBuckets {
		t.Errorf("the history was changed through its copy: %s", op)
	}
	faults.ResetCounts()
	if n := len(faults.Requests()); n != 0 {
		t.Errorf("%d records after the reset", n)
	}

	limited := s3fault.New(answer("", nil), s3fault.WithHistoryLimit(2))
	for _, key := range []string{"a", "b", "c"} {
		do(limited, http.MethodGet, "/bucket/"+key)
	}
	got = limited.Requests()
	if len(got) != 2 || got[0].Request.Key != "b" || got[1].Request.Key != "c" {
		t.Errorf("with a limit of 2: %v, want b and c", got)
	}
	none := s3fault.New(answer("", nil), s3fault.WithHistoryLimit(0))
	do(none, http.MethodGet, "/bucket/a")
	if n := len(none.Requests()); n != 0 || none.Count(s3fault.GetObject) != 1 {
		t.Errorf("with a limit of 0: %d records and %d counted, want 0 and 1", n, none.Count(s3fault.GetObject))
	}
}

func TestTruncateRequestBody(t *testing.T) {
	const body = "0123456789"
	var got string
	var sent int
	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		// A base that does not mind a broken body, to see what it was given.
		if req.Body != nil {
			b, _ := io.ReadAll(req.Body)
			got = string(b)
		}
		return answer("", &sent)(req)
	})
	faults := s3fault.New(base)
	put := func(f s3fault.Fault, body io.Reader) (*http.Request, error) {
		got, sent = "", 0
		faults.SetHook(func(s3fault.Request) s3fault.Fault { return f })
		req, err := http.NewRequest(http.MethodPut, "http://127.0.0.1:1/bucket/key", body)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := faults.RoundTrip(req)
		if err == nil {
			resp.Body.Close()
		}
		return req, err
	}

	original := io.NopCloser(strings.NewReader(body))
	req, err := put(s3fault.TruncateRequestBody(4), original)
	if !errors.Is(err, s3fault.ErrInjected) || sent != 1 || got != body[:4] {
		t.Errorf("err=%v sent=%d body=%q, want an injected error, one request and %q", err, sent, got, body[:4])
	}
	if req.Body != original {
		t.Error("the request of the caller was changed")
	}
	// A body that is not longer than the cut is whole.
	for _, n := range []int64{int64(len(body)), 100} {
		if _, err := put(s3fault.TruncateRequestBody(n), strings.NewReader(body)); err != nil || got != body {
			t.Errorf("cut at %d: err=%v body=%q, want the whole body", n, err, got)
		}
	}
	if _, err := put(s3fault.TruncateRequestBody(0), strings.NewReader(body)); !errors.Is(err, s3fault.ErrInjected) || got != "" {
		t.Errorf("cut at 0: err=%v body=%q, want an injected error and no body", err, got)
	}
	// Without a body there is nothing to cut.
	if _, err := put(s3fault.TruncateRequestBody(0), nil); err != nil || sent != 1 {
		t.Errorf("no body: err=%v sent=%d", err, sent)
	}
	if _, err := put(s3fault.TruncateRequestBody(0), http.NoBody); err != nil || sent != 1 {
		t.Errorf("http.NoBody: err=%v sent=%d", err, sent)
	}
}

// TestTruncateRequestBodyOnTheWire checks what a server sees of a request
// that is cut, with a real transport.
func TestTruncateRequestBodyOnTheWire(t *testing.T) {
	const size, cut = 1 << 20, 1 << 19
	type seen struct {
		n   int64
		err error
	}
	requests := make(chan seen, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, err := io.Copy(io.Discard, r.Body)
		requests <- seen{n, err}
	}))
	defer server.Close()

	faults := s3fault.New(server.Client().Transport)
	faults.FailNext(s3fault.UploadPart, 1, s3fault.TruncateRequestBody(cut))
	client := &http.Client{Transport: faults}
	put := func() error {
		req, err := http.NewRequest(http.MethodPut, server.URL+"/bucket/key?partNumber=1&uploadId=u", strings.NewReader(strings.Repeat("x", size)))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err == nil {
			resp.Body.Close()
		}
		return err
	}

	if err := put(); !errors.Is(err, s3fault.ErrInjected) {
		t.Errorf("err=%v, want an injected error", err)
	}
	select {
	case s := <-requests:
		if s.err == nil || s.n > cut {
			t.Errorf("the server read %d bytes, err=%v, want at most %d and an error", s.n, s.err, cut)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the server did not see the request")
	}
	// The next one is whole.
	if err := put(); err != nil {
		t.Errorf("second request: %v", err)
	}
	if s := <-requests; s.err != nil || s.n != size {
		t.Errorf("the server read %d bytes, err=%v, want %d", s.n, s.err, size)
	}
}

func TestHandler(t *testing.T) {
	const body = "0123456789"
	type seen struct{ host, uri string }
	requests := make(chan seen, 8)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		requests <- seen{r.Host, r.RequestURI}
		_, _ = io.WriteString(w, body)
	}))
	defer upstream.Close()
	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	faults := s3fault.New(nil)
	proxy := httptest.NewServer(faults.Handler(target))
	defer proxy.Close()
	proxyHost := strings.TrimPrefix(proxy.URL, "http://")

	get := func(f s3fault.Fault) (status int, got string, err error) {
		faults.SetHook(func(s3fault.Request) s3fault.Fault { return f })
		// A connection of its own, so that the client does not send the
		// request again on another one when the proxy drops it.
		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		resp, err := client.Get(proxy.URL + "/bucket/a%20key?versionId=v")
		if err != nil {
			return 0, "", err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b), err
	}
	sent := func() int {
		n := 0
		for {
			select {
			case s := <-requests:
				n++
				if s.host != proxyHost || s.uri != "/bucket/a%20key?versionId=v" {
					t.Errorf("the target saw %s on %s, want the request as it was sent to %s", s.uri, s.host, proxyHost)
				}
			default:
				return n
			}
		}
	}

	if status, got, err := get(s3fault.Pass); status != http.StatusOK || got != body || err != nil || sent() != 1 {
		t.Errorf("Pass: %d %q, %v", status, got, err)
	}
	if r := faults.Requests(); len(r) != 1 || r[0].String() != "GetObject bucket/a key: pass" {
		t.Errorf("the proxy saw %v", r)
	}
	if status, got, err := get(s3fault.SlowDown); status != http.StatusServiceUnavailable || !strings.Contains(got, "<Code>SlowDown</Code>") || err != nil || sent() != 0 {
		t.Errorf("SlowDown: %d %q, %v", status, got, err)
	}
	// A broken connection is one for the client of the proxy, not a 502.
	if status, _, err := get(s3fault.ConnError); err == nil || sent() != 0 {
		t.Errorf("ConnError: status %d, want an error and no request to the target", status)
	}
	if status, _, err := get(s3fault.LostReply); err == nil || sent() != 1 {
		t.Errorf("LostReply: status %d, want an error and one request to the target", status)
	}
	if status, got, err := get(s3fault.TruncateBody(4)); status != http.StatusOK || got != body[:4] || err == nil || sent() != 1 {
		t.Errorf("TruncateBody: %d %q, %v, want 200 and a body that breaks after %q", status, got, err, body[:4])
	}

	// A target that cannot be reached is a bad gateway.
	upstream.Close()
	if status, _, err := get(s3fault.Pass); status != http.StatusBadGateway || err != nil {
		t.Errorf("without the target: %d, %v, want 502", status, err)
	}
}
