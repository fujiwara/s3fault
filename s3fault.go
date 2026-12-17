// Package s3fault injects failures into the HTTP requests of an S3 client.
//
// A Transport is an http.RoundTripper to put under the HTTP client of an S3
// SDK. It sits below the SDK, so the SDK's own retries, its multipart
// uploads and its error handling run as they do against a failing S3, while
// the requests that are let through go to a real server:
//
//	faults := s3fault.New(http.DefaultTransport)
//	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
//		o.HTTPClient = &http.Client{Transport: faults}
//	})
//	faults.FailNext(s3fault.PutObject, 1, s3fault.LostReply)
//
// The package depends on the standard library only, and recognizes requests
// by their method, query and headers, so it works with any client that
// speaks the S3 REST API.
package s3fault

import (
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type kind int

const (
	kindPass kind = iota
	kindConnError
	kindLostReply
	kindStatus
	kindTruncate
	kindHang
	kindHangReply
	kindTruncateRequest
)

// Fault is what happens to a request. The zero value lets it pass.
type Fault struct {
	kind       kind
	delay      time.Duration
	replyDelay time.Duration
	status     int
	code       string
	message    string
	truncate   int64
}

var (
	// Pass sends the request.
	Pass = Fault{}

	// ConnError fails the request before it is sent, as a connection
	// that cannot be made does. The server does not see the request.
	ConnError = Fault{kind: kindConnError}

	// LostReply sends the request, lets the server act on it, and fails
	// it then, as a connection that breaks before the response arrives
	// does.
	LostReply = Fault{kind: kindLostReply}

	// Hang does not send the request and does not return until the
	// request is canceled. It returns the error of the context then. It
	// shows whether a call ends when its caller goes away. A request
	// whose context is never done hangs for ever.
	Hang = Fault{kind: kindHang}

	// HangReply is Hang after the request was sent and the server has
	// answered: the server has done what was asked, and the caller never
	// learns so.
	HangReply = Fault{kind: kindHangReply}

	// SlowDown answers 503 SlowDown without sending the request, as S3
	// does when it throttles.
	SlowDown = Status(http.StatusServiceUnavailable, "SlowDown", "Please reduce your request rate.")

	// InternalError answers 500 InternalError without sending the
	// request.
	InternalError = Status(http.StatusInternalServerError, "InternalError", "We encountered an internal error. Please try again.")
)

// Status answers with an HTTP status and an S3 error of the given code and
// message, without sending the request.
//
// The status may be 200: S3 can answer CompleteMultipartUpload, CopyObject
// and UploadPartCopy with 200 OK and an error in the body.
func Status(status int, code, message string) Fault {
	return Fault{kind: kindStatus, status: status, code: code, message: message}
}

// Delay sends the request after waiting for d. A caller that gives up
// during the wait has not reached the server: see DelayReply for the other
// case.
func Delay(d time.Duration) Fault {
	return Pass.After(d)
}

// DelayReply sends the request at once, and holds the response back for d
// after the server has answered. A caller that gives up during the wait gets
// the error of its context, while the server has done what was asked: a
// timeout of a call that succeeded.
func DelayReply(d time.Duration) Fault {
	return Fault{replyDelay: d}
}

// TruncateBody sends the request and cuts the body of the response after n
// bytes, as a connection that breaks in the middle of a download does.
// Reading past that point fails with io.ErrUnexpectedEOF.
func TruncateBody(n int64) Fault {
	return Fault{kind: kindTruncate, truncate: n}
}

// TruncateRequestBody sends the request with its body cut after n bytes, as
// a connection that breaks in the middle of an upload does, and fails it
// with an error that wraps ErrInjected. The server sees at most a request
// that is not whole. A request whose body has no more than n bytes passes.
func TruncateRequestBody(n int64) Fault {
	return Fault{kind: kindTruncateRequest, truncate: n}
}

// After returns the fault preceded by a wait of d. The wait ends early, with
// the error of the context, when the request is canceled.
func (f Fault) After(d time.Duration) Fault {
	f.delay = d
	return f
}

// AfterReply returns the fault with its outcome held back for d after the
// server has answered, as DelayReply does for a request that passes:
// LostReply.AfterReply(d) loses the reply of a server that took d to give
// it. A fault that does not send the request (ConnError, Status, Hang) has
// no reply to wait for, and is not changed by it; see After. The wait ends
// early, with the error of the context, when the request is canceled.
func (f Fault) AfterReply(d time.Duration) Fault {
	f.replyDelay = d
	return f
}

// String describes the fault.
func (f Fault) String() string {
	var s string
	switch f.kind {
	case kindConnError:
		s = "connection error"
	case kindLostReply:
		s = "lost reply"
	case kindStatus:
		s = fmt.Sprintf("%d %s", f.status, f.code)
	case kindTruncate:
		s = fmt.Sprintf("body truncated at %d", f.truncate)
	case kindTruncateRequest:
		s = fmt.Sprintf("request body truncated at %d", f.truncate)
	case kindHang:
		s = "hang"
	case kindHangReply:
		s = "hang after the reply"
	default:
		s = "pass"
	}
	if f.replyDelay > 0 {
		s = fmt.Sprintf("%s, reply held for %s", s, f.replyDelay)
	}
	if f.delay > 0 {
		s = fmt.Sprintf("%s after %s", s, f.delay)
	}
	return s
}

// Operations, named as in the S3 API. The list is not complete: see
// Request.Op for the names of the others.
const (
	ListBuckets = "ListBuckets"

	CreateBucket            = "CreateBucket"
	HeadBucket              = "HeadBucket"
	DeleteBucket            = "DeleteBucket"
	ListObjects             = "ListObjects"
	ListObjectsV2           = "ListObjectsV2"
	ListObjectVersions      = "ListObjectVersions"
	ListMultipartUploads    = "ListMultipartUploads"
	DeleteObjects           = "DeleteObjects"
	PutObject               = "PutObject"
	CopyObject              = "CopyObject"
	GetObject               = "GetObject"
	HeadObject              = "HeadObject"
	DeleteObject            = "DeleteObject"
	GetObjectAttributes     = "GetObjectAttributes"
	RestoreObject           = "RestoreObject"
	SelectObjectContent     = "SelectObjectContent"
	CreateMultipartUpload   = "CreateMultipartUpload"
	UploadPart              = "UploadPart"
	UploadPartCopy          = "UploadPartCopy"
	ListParts               = "ListParts"
	CompleteMultipartUpload = "CompleteMultipartUpload"
	AbortMultipartUpload    = "AbortMultipartUpload"
)

// Request describes a request to S3.
type Request struct {
	// Op is the operation, named as in the S3 API: PutObject,
	// GetBucketVersioning, PutObjectTagging and so on. For a request
	// this package does not recognize, it is the HTTP method.
	Op string

	// Bucket is the bucket, empty for requests on the service.
	Bucket string

	// Key is the object key, empty for requests on a bucket.
	Key string

	// Conditional says whether the request carries If-Match or
	// If-None-Match.
	Conditional bool

	// Attempt says which attempt of a call of the SDK the request is: 1
	// for the first, 2 for the first retry. It is read from the
	// Amz-Sdk-Request header that the AWS SDKs send, and is 0 without it.
	Attempt int

	// InvocationID is the same for all attempts of one call of the SDK.
	// It is the Amz-Sdk-Invocation-Id header, and is empty without it.
	InvocationID string

	// HTTP is the request itself. A hook must not read its body or
	// change it.
	HTTP *http.Request
}

// ErrInjected is the error of the requests that ConnError, LostReply and
// TruncateRequestBody fail.
var ErrInjected = errors.New("s3fault: injected connection failure")

// Transport is an http.RoundTripper that fails requests as its hook says.
type Transport struct {
	base         http.RoundTripper
	endpointHost string

	// hookMu is held while the hook runs, so that it is called one
	// request at a time. mu is not held then, so the hook may call the
	// methods of the Transport.
	hookMu sync.Mutex

	mu           sync.Mutex
	hook         func(Request) Fault
	counts       map[string]int
	history      []Record
	historyLimit int // negative: no limit
}

// Option configures a Transport.
type Option func(*Transport)

// WithEndpointHost names the host of the S3 endpoint, without a port, for
// servers other than AWS that are addressed in virtual-hosted style. A
// request to bucket.host is then read as one to that bucket; requests to
// other hosts are read as path-style.
//
// Without it, virtual-hosted requests are recognized by the host names of
// AWS, and all others are read as path-style: /bucket/key.
func WithEndpointHost(host string) Option {
	return func(t *Transport) { t.endpointHost = strings.ToLower(host) }
}

// WithHistoryLimit makes Requests keep only the last n requests, and none
// when n is 0. Without it all requests are kept until ResetCounts, which
// suits a test but not a Transport that lives long.
func WithHistoryLimit(n int) Option {
	return func(t *Transport) { t.historyLimit = max(n, 0) }
}

// New wraps a transport. A nil base is http.DefaultTransport.
func New(base http.RoundTripper, opts ...Option) *Transport {
	if base == nil {
		base = http.DefaultTransport
	}
	t := &Transport{base: base, counts: make(map[string]int), historyLimit: -1}
	for _, opt := range opts {
		opt(t)
	}
	return t
}

// Doer is an HTTP client as an SDK takes it: something with the Do method of
// *http.Client, such as aws.HTTPClient of the AWS SDK for Go v2.
type Doer interface {
	Do(*http.Request) (*http.Response, error)
}

type doerTransport struct{ client Doer }

func (d doerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return d.client.Do(req)
}

// NewWithClient wraps an HTTP client instead of a transport, for a program
// that has a client already, with a dialer and timeouts of its own. The
// requests that are let through are sent with its Do method. A nil client
// is http.DefaultTransport.
func NewWithClient(client Doer, opts ...Option) *Transport {
	if client == nil {
		return New(nil, opts...)
	}
	return New(doerTransport{client}, opts...)
}

// SetHook installs the function that decides what happens to each request.
// It is called once per HTTP request, so once per attempt of the SDK, and
// one call at a time. Nil lets every request pass.
//
// The hook may call Count, Requests, ResetCounts, SetHook and FailNext of the
// Transport. Count already includes the request the hook is called for. A
// hook must not send a request through the same Transport and wait for it:
// that request would wait for the hook to return.
func (t *Transport) SetHook(hook func(Request) Fault) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.hook = hook
}

// FailNext makes the next n requests of an operation meet a fault, and lets
// all others pass. It replaces the hook.
func (t *Transport) FailNext(op string, n int, fault Fault) {
	t.SetHook(func(r Request) Fault {
		if r.Op != op || n <= 0 {
			return Pass
		}
		n--
		return fault
	})
}

// Count returns how many HTTP requests of an operation were seen, whether
// they were sent or not.
func (t *Transport) Count(op string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.counts[op]
}

// ResetCounts sets all counts to zero and empties the list of Requests.
func (t *Transport) ResetCounts() {
	t.mu.Lock()
	defer t.mu.Unlock()
	clear(t.counts)
	t.history = nil
}

// Record is a request that a Transport saw and the fault it met.
type Record struct {
	// Request is the request as the hook saw it, but without HTTP.
	Request Request

	// Fault is what the hook answered, Pass without a hook.
	Fault Fault
}

// String describes the record in a line, such as
// "PutObject bucket/key (attempt 2): lost reply".
func (r Record) String() string {
	s := r.Request.Op
	if target := r.Request.target(); target != "" {
		s += " " + target
	}
	if r.Request.Attempt > 0 {
		s += fmt.Sprintf(" (attempt %d)", r.Request.Attempt)
	}
	return s + ": " + r.Fault.String()
}

// Requests returns the requests seen since the last ResetCounts, in the
// order in which the hook was asked about them, whether they were sent or
// not. It is what to print when a test fails.
//
// The request that a hook is being called for is not in the list yet.
func (t *Transport) Requests() []Record {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.history)
}

func (t *Transport) record(r Request, f Fault) {
	if t.historyLimit == 0 {
		return
	}
	r.HTTP = nil
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.historyLimit > 0 && len(t.history) >= t.historyLimit {
		t.history = slices.Delete(t.history, 0, len(t.history)-t.historyLimit+1)
	}
	t.history = append(t.history, Record{Request: r, Fault: f})
}

// Do is RoundTrip under the name an SDK asks for, so that a Transport can be
// given as the HTTP client itself (aws.HTTPClient). Unlike the Do of an
// http.Client it does not follow redirects and has no cookies or timeout.
func (t *Transport) Do(req *http.Request) (*http.Response, error) {
	return t.RoundTrip(req)
}

// RoundTrip implements http.RoundTripper.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	r := t.classify(req)
	fault := t.decide(r)

	if err := wait(req, fault.delay); err != nil {
		closeBody(req)
		return nil, err
	}
	switch fault.kind {
	case kindConnError:
		closeBody(req)
		return nil, fmt.Errorf("%w: %s %s was not sent", ErrInjected, r.Op, r.target())
	case kindStatus:
		closeBody(req)
		return errorResponse(req, fault), nil
	case kindHang:
		closeBody(req)
		<-req.Context().Done()
		return nil, req.Context().Err()
	}

	var cut *cutState
	if fault.kind == kindTruncateRequest && req.Body != nil && req.Body != http.NoBody {
		cut = &cutState{
			limit: fault.truncate,
			err:   fmt.Errorf("%w: the body of %s %s was cut after %d bytes", ErrInjected, r.Op, r.target(), fault.truncate),
		}
		// A RoundTripper must not change the request it is given.
		req = req.Clone(req.Context())
		req.Body = cut.wrap(req.Body)
		if getBody := req.GetBody; getBody != nil {
			req.GetBody = func() (io.ReadCloser, error) {
				body, err := getBody()
				if err != nil {
					return nil, err
				}
				return cut.wrap(body), nil
			}
		}
	}
	resp, err := t.base.RoundTrip(req)
	if cut != nil && cut.done.Load() {
		// Whatever the base made of the broken body, the request failed.
		if err == nil {
			resp.Body.Close()
		}
		return nil, cut.err
	}
	if err != nil {
		return nil, err
	}
	// The server has answered, so it has done what was asked.
	if err := wait(req, fault.replyDelay); err != nil {
		resp.Body.Close()
		return nil, err
	}
	switch fault.kind {
	case kindLostReply:
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return nil, fmt.Errorf("%w: the reply to %s %s was lost", ErrInjected, r.Op, r.target())
	case kindHangReply:
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		<-req.Context().Done()
		return nil, req.Context().Err()
	case kindTruncate:
		resp.Body = &truncatedBody{body: resp.Body, left: fault.truncate}
	}
	return resp, nil
}

// wait sleeps for d. It ends early, with the error of the context, when the
// request is canceled.
func wait(req *http.Request, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-req.Context().Done():
		return req.Context().Err()
	}
}

// Handler returns a reverse proxy that sends the requests it receives to the
// S3 server at target, through the Transport. It puts the faults between a
// program that cannot be given a Transport, such as a built binary, and its
// storage server: serve the handler, and give its address to the program as
// the endpoint of S3.
//
// The Host header of a request is passed on as it is, because it is part of
// the signature. The server at target must therefore not mind being called
// by the name of the proxy, which a local S3 compatible server does not.
//
// A fault that is a broken connection in a Transport (ConnError, LostReply,
// TruncateBody, TruncateRequestBody) is one for the client of the proxy
// too: the handler closes the connection without an answer, or in the
// middle of it. A request that fails on the way to the target for another
// reason is answered with 502 Bad Gateway.
func (t *Transport) Handler(target *url.URL) http.Handler {
	return &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			r.Out.Host = r.In.Host
		},
		Transport: t,
		// Pass on what there is of a response at once, so that one which
		// breaks reaches the client as far as it went.
		FlushInterval: -1,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if errors.Is(err, ErrInjected) {
				// Makes the server drop the connection, and log nothing.
				panic(http.ErrAbortHandler)
			}
			if r.Context().Err() == nil {
				log.Printf("s3fault: proxy error: %v", err)
			}
			w.WriteHeader(http.StatusBadGateway)
		},
	}
}

// decide counts the request, asks the hook what happens to it, and records
// the answer.
func (t *Transport) decide(r Request) Fault {
	t.hookMu.Lock()
	defer t.hookMu.Unlock()
	t.mu.Lock()
	t.counts[r.Op]++
	hook := t.hook
	t.mu.Unlock()
	fault := Pass
	if hook != nil {
		fault = hook(r)
	}
	t.record(r, fault)
	return fault
}

func (r Request) target() string {
	if r.Key == "" {
		return r.Bucket
	}
	return r.Bucket + "/" + r.Key
}

func closeBody(req *http.Request) {
	if req.Body != nil {
		req.Body.Close()
	}
}

func errorResponse(req *http.Request, f Fault) *http.Response {
	var body string
	if req.Method != http.MethodHead {
		var b strings.Builder
		b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n<Error><Code>")
		xmlEscape(&b, f.code)
		b.WriteString("</Code><Message>")
		xmlEscape(&b, f.message)
		b.WriteString("</Message><RequestId>s3fault</RequestId></Error>")
		body = b.String()
	}
	return &http.Response{
		Status:     strconv.Itoa(f.status) + " " + http.StatusText(f.status),
		StatusCode: f.status,
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header: http.Header{
			"Content-Type":     {"application/xml"},
			"Content-Length":   {strconv.Itoa(len(body))},
			"X-Amz-Request-Id": {"s3fault"},
		},
		Body:          io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}
}

func xmlEscape(b *strings.Builder, s string) {
	strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").WriteString(b, s) //nolint:errcheck
}

// truncatedBody ends a response body early with an error.
type truncatedBody struct {
	body io.ReadCloser
	left int64
}

func (b *truncatedBody) Read(p []byte) (int, error) {
	if b.left <= 0 {
		return 0, io.ErrUnexpectedEOF
	}
	if int64(len(p)) > b.left {
		p = p[:b.left]
	}
	n, err := b.body.Read(p)
	b.left -= int64(n)
	return n, err
}

func (b *truncatedBody) Close() error { return b.body.Close() }

// cutState is shared by the bodies of one request that is cut: the transport
// may ask for the body again to send the request on another connection.
type cutState struct {
	limit int64
	err   error
	done  atomic.Bool // the body was cut
}

func (c *cutState) wrap(body io.ReadCloser) io.ReadCloser {
	return &cutBody{body: body, left: c.limit, state: c}
}

// cutBody fails a request body after some bytes, unless it ends there.
type cutBody struct {
	body  io.ReadCloser
	left  int64
	state *cutState
}

func (b *cutBody) Read(p []byte) (int, error) {
	if b.state.done.Load() {
		return 0, b.state.err
	}
	if len(p) == 0 {
		return 0, nil
	}
	if b.left <= 0 {
		// A body that ends here is whole: nothing is cut.
		var one [1]byte
		for {
			n, err := b.body.Read(one[:])
			if n > 0 {
				b.state.done.Store(true)
				return 0, b.state.err
			}
			if err != nil {
				return 0, err
			}
		}
	}
	if int64(len(p)) > b.left {
		p = p[:b.left]
	}
	n, err := b.body.Read(p)
	b.left -= int64(n)
	return n, err
}

func (b *cutBody) Close() error { return b.body.Close() }

// awsVirtualHost matches the virtual-hosted names of AWS:
// bucket.s3.region.amazonaws.com and its variants.
var awsVirtualHost = regexp.MustCompile(`^(.+)\.s3[.-]([a-z0-9-]+\.)*amazonaws\.com(\.cn)?$`)

// split finds the bucket and the key of a request.
func (t *Transport) split(req *http.Request) (bucket, key string) {
	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.ToLower(host)
	path := strings.TrimPrefix(req.URL.Path, "/")
	if t.endpointHost != "" {
		if b, ok := strings.CutSuffix(host, "."+t.endpointHost); ok {
			return b, path
		}
	} else if m := awsVirtualHost.FindStringSubmatch(host); m != nil {
		return m[1], path
	}
	bucket, key, _ = strings.Cut(path, "/")
	return bucket, key
}

// Sub-resources of a bucket, with the name the API gives them.
var bucketResources = map[string]string{
	"accelerate":        "BucketAccelerateConfiguration",
	"acl":               "BucketAcl",
	"cors":              "BucketCors",
	"encryption":        "BucketEncryption",
	"lifecycle":         "BucketLifecycleConfiguration",
	"location":          "BucketLocation",
	"logging":           "BucketLogging",
	"notification":      "BucketNotificationConfiguration",
	"object-lock":       "ObjectLockConfiguration",
	"ownershipControls": "BucketOwnershipControls",
	"policy":            "BucketPolicy",
	"policyStatus":      "BucketPolicyStatus",
	"publicAccessBlock": "PublicAccessBlock",
	"replication":       "BucketReplication",
	"requestPayment":    "BucketRequestPayment",
	"tagging":           "BucketTagging",
	"versioning":        "BucketVersioning",
	"website":           "BucketWebsite",
}

// Sub-resources of an object.
var objectResources = map[string]string{
	"acl":        "ObjectAcl",
	"legal-hold": "ObjectLegalHold",
	"retention":  "ObjectRetention",
	"tagging":    "ObjectTagging",
	"torrent":    "ObjectTorrent",
}

var verbs = map[string]string{
	http.MethodGet:    "Get",
	http.MethodPut:    "Put",
	http.MethodDelete: "Delete",
}

func resourceOp(method string, q map[string][]string, resources map[string]string) string {
	verb, ok := verbs[method]
	if !ok {
		return ""
	}
	for name := range q {
		if r, ok := resources[name]; ok {
			return verb + r
		}
	}
	return ""
}

// sdkAttempt reads the attempt from an Amz-Sdk-Request header, such as
// "ttl=20260101T000000Z; attempt=2; max=3". It is 0 when there is none.
func sdkAttempt(header string) int {
	for field := range strings.SplitSeq(header, ";") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(field), "attempt="); ok {
			if n, err := strconv.Atoi(v); err == nil && n > 0 {
				return n
			}
			return 0
		}
	}
	return 0
}

func (t *Transport) classify(req *http.Request) Request {
	q := req.URL.Query()
	r := Request{
		Op:           req.Method,
		Conditional:  req.Header.Get("If-None-Match") != "" || req.Header.Get("If-Match") != "",
		Attempt:      sdkAttempt(req.Header.Get("Amz-Sdk-Request")),
		InvocationID: req.Header.Get("Amz-Sdk-Invocation-Id"),
		HTTP:         req,
	}
	r.Bucket, r.Key = t.split(req)
	has := func(name string) bool { _, ok := q[name]; return ok }
	copies := req.Header.Get("X-Amz-Copy-Source") != ""
	var op string
	switch {
	case r.Bucket == "":
		if req.Method == http.MethodGet {
			op = ListBuckets
		}
	case r.Key == "":
		switch req.Method {
		case http.MethodGet:
			switch {
			case has("uploads"):
				op = ListMultipartUploads
			case has("versions"):
				op = ListObjectVersions
			case q.Get("list-type") == "2":
				op = ListObjectsV2
			default:
				if op = resourceOp(req.Method, q, bucketResources); op == "" {
					op = ListObjects
				}
			}
		case http.MethodHead:
			op = HeadBucket
		case http.MethodPut:
			if op = resourceOp(req.Method, q, bucketResources); op == "" {
				op = CreateBucket
			}
		case http.MethodDelete:
			if op = resourceOp(req.Method, q, bucketResources); op == "" {
				op = DeleteBucket
			}
		case http.MethodPost:
			if has("delete") {
				op = DeleteObjects
			}
		}
	default:
		switch req.Method {
		case http.MethodGet:
			switch {
			case has("uploadId"):
				op = ListParts
			case has("attributes"):
				op = GetObjectAttributes
			default:
				if op = resourceOp(req.Method, q, objectResources); op == "" {
					op = GetObject
				}
			}
		case http.MethodHead:
			op = HeadObject
		case http.MethodPut:
			switch {
			case has("partNumber") && copies:
				op = UploadPartCopy
			case has("partNumber"):
				op = UploadPart
			default:
				if op = resourceOp(req.Method, q, objectResources); op == "" {
					op = PutObject
					if copies {
						op = CopyObject
					}
				}
			}
		case http.MethodDelete:
			switch {
			case has("uploadId"):
				op = AbortMultipartUpload
			default:
				if op = resourceOp(req.Method, q, objectResources); op == "" {
					op = DeleteObject
				}
			}
		case http.MethodPost:
			switch {
			case has("uploads"):
				op = CreateMultipartUpload
			case has("uploadId"):
				op = CompleteMultipartUpload
			case has("restore"):
				op = RestoreObject
			case has("select"):
				op = SelectObjectContent
			}
		}
	}
	if op != "" {
		r.Op = op
	}
	return r
}
