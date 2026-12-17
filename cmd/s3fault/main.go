// Command s3fault is a reverse proxy to put in front of an S3 compatible
// server. It makes the server slow, and fails a share of the requests:
//
//	s3fault -listen 127.0.0.1:9001 -target http://127.0.0.1:9000 \
//		-delay-reply 50ms -fault SlowDown:1% -fault LostReply:0.5%:PutObject,DeleteObject
//
// The program under test gets the address of the proxy as its S3 endpoint.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime/debug"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/fujiwara/s3fault"
)

// version is set by the linker for a release.
var version = ""

// versionString is the version of a release, or else what the Go tool
// recorded for a build with go install.
func versionString() string {
	if version != "" {
		return "v" + strings.TrimPrefix(version, "v")
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		return info.Main.Version
	}
	return "(devel)"
}

const usage = `Usage: s3fault -target URL [flags]

s3fault is a reverse proxy to put in front of an S3 compatible server. It
makes the server slow and fails a share of the requests.

A -fault is FAULT:RATE or FAULT:RATE:OPERATIONS. It may be given more than
once; a request meets the first one that applies to its operation and whose
turn it is.

  FAULT       ConnError              the request is not sent, the connection breaks
              LostReply              the server acts, the connection breaks before the response
              SlowDown               503 SlowDown, the request is not sent
              InternalError          500 InternalError, the request is not sent
              Status=STATUS/CODE     that HTTP status with that S3 error code, the request is not sent
              Hang                   the request is not sent and never answered
              HangReply              the server acts, the response never comes
              TruncateBody=N         the response body breaks off after N bytes
              TruncateRequestBody=N  the request body breaks off after N bytes
              Delay=DURATION         the request is sent later, on top of -delay
              DelayReply=DURATION    the response is held back, on top of -delay-reply
  RATE        the share of the requests, as 1% or 0.01
  OPERATIONS  names of the S3 API, separated by commas, such as
              PutObject,UploadPart; without them, all requests

Flags:
`

// rule is one -fault.
type rule struct {
	spec  string
	fault s3fault.Fault
	// The delays a Delay or DelayReply rule adds.
	delay, replyDelay time.Duration
	passes            bool // a rule that only delays
	unsent            bool // the fault does not send the request
	rate              float64
	ops               []string // empty: all
}

func parseRule(spec string) (rule, error) {
	r := rule{spec: spec}
	parts := strings.Split(spec, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return r, fmt.Errorf("fault %q: want FAULT:RATE or FAULT:RATE:OPERATIONS", spec)
	}
	name, arg, hasArg := strings.Cut(parts[0], "=")
	needArg := func() error {
		if !hasArg || arg == "" {
			return fmt.Errorf("fault %q: %s needs a value, as in %s=...", spec, name, name)
		}
		return nil
	}
	size := func() (int64, error) {
		if err := needArg(); err != nil {
			return 0, err
		}
		n, err := strconv.ParseInt(arg, 10, 64)
		if err != nil || n < 0 {
			return 0, fmt.Errorf("fault %q: %q is not a number of bytes", spec, arg)
		}
		return n, nil
	}
	duration := func() (time.Duration, error) {
		if err := needArg(); err != nil {
			return 0, err
		}
		d, err := time.ParseDuration(arg)
		if err != nil || d <= 0 {
			return 0, fmt.Errorf("fault %q: %q is not a duration", spec, arg)
		}
		return d, nil
	}
	var err error
	switch name {
	case "ConnError":
		r.fault = s3fault.ConnError
		r.unsent = true
	case "LostReply":
		r.fault = s3fault.LostReply
	case "SlowDown":
		r.fault = s3fault.SlowDown
		r.unsent = true
	case "InternalError":
		r.fault = s3fault.InternalError
		r.unsent = true
	case "Hang":
		r.fault = s3fault.Hang
		r.unsent = true
	case "HangReply":
		r.fault = s3fault.HangReply
	case "Status":
		if err := needArg(); err != nil {
			return r, err
		}
		status, code, ok := strings.Cut(arg, "/")
		n, err := strconv.Atoi(status)
		if !ok || code == "" || err != nil || n < 200 || n > 599 {
			return r, fmt.Errorf("fault %q: want Status=STATUS/CODE, as in Status=503/ServiceUnavailable", spec)
		}
		r.fault = s3fault.Status(n, code, "Injected by s3fault.")
		r.unsent = true
	case "TruncateBody":
		var n int64
		if n, err = size(); err != nil {
			return r, err
		}
		r.fault = s3fault.TruncateBody(n)
	case "TruncateRequestBody":
		var n int64
		if n, err = size(); err != nil {
			return r, err
		}
		r.fault = s3fault.TruncateRequestBody(n)
	case "Delay":
		if r.delay, err = duration(); err != nil {
			return r, err
		}
		r.passes = true
	case "DelayReply":
		if r.replyDelay, err = duration(); err != nil {
			return r, err
		}
		r.passes = true
	default:
		return r, fmt.Errorf("fault %q: unknown fault %q", spec, name)
	}
	if hasArg && !r.passes && !slices.Contains([]string{"Status", "TruncateBody", "TruncateRequestBody"}, name) {
		return r, fmt.Errorf("fault %q: %s takes no value", spec, name)
	}

	rate := parts[1]
	if s, ok := strings.CutSuffix(rate, "%"); ok {
		r.rate, err = strconv.ParseFloat(s, 64)
		r.rate /= 100
	} else {
		r.rate, err = strconv.ParseFloat(rate, 64)
	}
	if err != nil || !(r.rate > 0 && r.rate <= 1) {
		return r, fmt.Errorf("fault %q: the rate %q is not within 0 and 100%%", spec, rate)
	}

	if len(parts) == 3 {
		for op := range strings.SplitSeq(parts[2], ",") {
			if op == "" {
				return r, fmt.Errorf("fault %q: empty operation", spec)
			}
			r.ops = append(r.ops, op)
		}
	}
	return r, nil
}

func (r rule) applies(op string) bool {
	return len(r.ops) == 0 || slices.Contains(r.ops, op)
}

type rules []rule

func (rs *rules) String() string { return "" }

func (rs *rules) Set(spec string) error {
	r, err := parseRule(spec)
	if err != nil {
		return err
	}
	*rs = append(*rs, r)
	return nil
}

// proxy is the configured proxy.
type proxy struct {
	listen     string
	target     *url.URL
	delay      time.Duration
	replyDelay time.Duration
	rules      rules
	seed       uint64
	quiet      bool
	logger     *log.Logger

	faults *s3fault.Transport

	mu       sync.Mutex
	rng      *rand.Rand
	requests int
	injected map[string]int // by "operation: fault"
}

// newProxy reads the command line. It returns flag.ErrHelp when there is
// nothing to serve: after -help and -version.
func newProxy(args []string, stdout, stderr io.Writer) (*proxy, error) {
	p := &proxy{logger: log.New(stderr, "s3fault: ", log.LstdFlags), injected: make(map[string]int)}
	fs := flag.NewFlagSet("s3fault", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, usage)
		fs.PrintDefaults()
	}
	var target, endpointHost string
	fs.StringVar(&p.listen, "listen", "127.0.0.1:9001", "address to listen on; port 0 picks a free one")
	fs.StringVar(&target, "target", "", "URL of the S3 compatible server (required)")
	fs.DurationVar(&p.delay, "delay", 0, "wait this long before sending each request")
	fs.DurationVar(&p.replyDelay, "delay-reply", 0, "hold the outcome of each request back this long after the server answered")
	fs.Var(&p.rules, "fault", "a fault as FAULT:RATE[:OPERATIONS]; may be repeated")
	fs.Uint64Var(&p.seed, "seed", 0, "seed of the random choices; 0 picks one and logs it")
	fs.StringVar(&endpointHost, "endpoint-host", "", "host name of the endpoint, for requests in virtual-hosted style (bucket.host)")
	fs.BoolVar(&p.quiet, "quiet", false, "do not log each fault")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if *showVersion {
		fmt.Fprintln(stdout, "s3fault", versionString())
		return nil, flag.ErrHelp
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if target == "" {
		return nil, errors.New("-target is required")
	}
	u, err := url.Parse(target)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("-target %q is not an http or https URL", target)
	}
	p.target = u
	if p.delay < 0 || p.replyDelay < 0 {
		return nil, errors.New("a delay must not be negative")
	}
	if p.seed == 0 {
		p.seed = rand.Uint64() | 1
	}
	p.rng = rand.New(rand.NewPCG(p.seed, p.seed))

	opts := []s3fault.Option{s3fault.WithHistoryLimit(0)}
	if endpointHost != "" {
		opts = append(opts, s3fault.WithEndpointHost(endpointHost))
	}
	p.faults = s3fault.New(nil, opts...)
	p.faults.SetHook(p.decide)
	return p, nil
}

// decide is the hook: what happens to a request.
func (p *proxy) decide(r s3fault.Request) s3fault.Fault {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.requests++
	delay, replyDelay := p.delay, p.replyDelay
	for _, rule := range p.rules {
		if !rule.applies(r.Op) || p.rng.Float64() >= rule.rate {
			continue
		}
		fault := rule.fault
		switch {
		case rule.passes:
			fault = s3fault.DelayReply(replyDelay + rule.replyDelay)
			delay += rule.delay
		case rule.unsent:
			// There is no reply of the server to hold back. The answer
			// takes as long as one would.
			delay += replyDelay
		default:
			fault = fault.AfterReply(replyDelay)
		}
		fault = fault.After(delay)
		p.injected[r.Op+": "+rule.spec]++
		if !p.quiet {
			p.logger.Print(s3fault.Record{Request: r, Fault: fault})
		}
		return fault
	}
	return s3fault.DelayReply(replyDelay).After(delay)
}

// summary lists how often each fault was injected.
func (p *proxy) summary() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var b strings.Builder
	fmt.Fprintf(&b, "%d requests", p.requests)
	keys := make([]string, 0, len(p.injected))
	for k := range p.injected {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(&b, "\n  %d %s", p.injected[k], k)
	}
	return b.String()
}

// serve runs the proxy until the context is done.
func (p *proxy) serve(ctx context.Context) error {
	l, err := net.Listen("tcp", p.listen)
	if err != nil {
		return err
	}
	p.logger.Printf("listening on http://%s for %s, seed %d", l.Addr(), p.target, p.seed)
	srv := &http.Server{Handler: p.faults.Handler(p.target), ErrorLog: p.logger}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(l) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}
	// Requests that hang, by a fault or not, do not hold the end up.
	shutdown, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		srv.Close()
	}
	p.logger.Print(p.summary())
	return nil
}

func main() {
	p, err := newProxy(os.Args[1:], os.Stdout, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		os.Exit(0)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "s3fault:", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := p.serve(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "s3fault:", err)
		os.Exit(1)
	}
}
