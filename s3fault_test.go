package s3fault_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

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

// TestClassify sends the requests of a real SDK client through the
// transport and checks what they are taken for, in each style of
// addressing.
func TestClassify(t *testing.T) {
	const bucket, key = "my-bucket", "dir/a key+with%odd chars/ü"
	b, k := aws.String(bucket), aws.String(key)
	src := aws.String(bucket + "/source")
	id := aws.String("upload-id")
	ctx := context.Background()

	calls := []struct {
		op          string
		onBucket    bool
		onService   bool
		conditional bool
		call        func(c *s3.Client) error
	}{
		{op: "ListBuckets", onService: true, call: func(c *s3.Client) error {
			_, err := c.ListBuckets(ctx, &s3.ListBucketsInput{})
			return err
		}},
		{op: "CreateBucket", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: b})
			return err
		}},
		{op: "HeadBucket", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: b})
			return err
		}},
		{op: "DeleteBucket", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: b})
			return err
		}},
		{op: "ListObjects", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.ListObjects(ctx, &s3.ListObjectsInput{Bucket: b, Prefix: aws.String("p/")})
			return err
		}},
		{op: "ListObjectsV2", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: b, Prefix: aws.String("p/")})
			return err
		}},
		{op: "ListObjectVersions", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: b})
			return err
		}},
		{op: "ListMultipartUploads", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: b})
			return err
		}},
		{op: "DeleteObjects", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: b, Delete: &types.Delete{Objects: []types.ObjectIdentifier{{Key: k}}}})
			return err
		}},
		{op: "GetBucketLocation", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.GetBucketLocation(ctx, &s3.GetBucketLocationInput{Bucket: b})
			return err
		}},
		{op: "GetBucketVersioning", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: b})
			return err
		}},
		{op: "PutBucketVersioning", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: b, VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}})
			return err
		}},
		{op: "GetBucketLifecycleConfiguration", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.GetBucketLifecycleConfiguration(ctx, &s3.GetBucketLifecycleConfigurationInput{Bucket: b})
			return err
		}},
		{op: "DeleteBucketPolicy", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.DeleteBucketPolicy(ctx, &s3.DeleteBucketPolicyInput{Bucket: b})
			return err
		}},
		{op: "GetPublicAccessBlock", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.GetPublicAccessBlock(ctx, &s3.GetPublicAccessBlockInput{Bucket: b})
			return err
		}},
		{op: "GetObjectLockConfiguration", onBucket: true, call: func(c *s3.Client) error {
			_, err := c.GetObjectLockConfiguration(ctx, &s3.GetObjectLockConfigurationInput{Bucket: b})
			return err
		}},
		{op: "PutObject", call: func(c *s3.Client) error {
			_, err := c.PutObject(ctx, &s3.PutObjectInput{Bucket: b, Key: k, Body: strings.NewReader("x")})
			return err
		}},
		{op: "PutObject", conditional: true, call: func(c *s3.Client) error {
			_, err := c.PutObject(ctx, &s3.PutObjectInput{Bucket: b, Key: k, Body: strings.NewReader("x"), IfNoneMatch: aws.String("*")})
			return err
		}},
		{op: "CopyObject", call: func(c *s3.Client) error {
			_, err := c.CopyObject(ctx, &s3.CopyObjectInput{Bucket: b, Key: k, CopySource: src})
			return err
		}},
		{op: "GetObject", call: func(c *s3.Client) error {
			_, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: b, Key: k, VersionId: aws.String("v")})
			return err
		}},
		{op: "GetObject", conditional: true, call: func(c *s3.Client) error {
			_, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: b, Key: k, IfMatch: aws.String(`"etag"`)})
			return err
		}},
		{op: "HeadObject", call: func(c *s3.Client) error {
			_, err := c.HeadObject(ctx, &s3.HeadObjectInput{Bucket: b, Key: k})
			return err
		}},
		{op: "DeleteObject", call: func(c *s3.Client) error {
			_, err := c.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: b, Key: k})
			return err
		}},
		{op: "GetObjectAttributes", call: func(c *s3.Client) error {
			_, err := c.GetObjectAttributes(ctx, &s3.GetObjectAttributesInput{Bucket: b, Key: k, ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesEtag}})
			return err
		}},
		{op: "GetObjectTagging", call: func(c *s3.Client) error {
			_, err := c.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: b, Key: k})
			return err
		}},
		{op: "PutObjectTagging", call: func(c *s3.Client) error {
			_, err := c.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: b, Key: k, Tagging: &types.Tagging{TagSet: []types.Tag{{Key: aws.String("a"), Value: aws.String("b")}}}})
			return err
		}},
		{op: "DeleteObjectTagging", call: func(c *s3.Client) error {
			_, err := c.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: b, Key: k})
			return err
		}},
		{op: "GetObjectAcl", call: func(c *s3.Client) error {
			_, err := c.GetObjectAcl(ctx, &s3.GetObjectAclInput{Bucket: b, Key: k})
			return err
		}},
		{op: "RestoreObject", call: func(c *s3.Client) error {
			_, err := c.RestoreObject(ctx, &s3.RestoreObjectInput{Bucket: b, Key: k})
			return err
		}},
		{op: "CreateMultipartUpload", call: func(c *s3.Client) error {
			_, err := c.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: b, Key: k})
			return err
		}},
		{op: "UploadPart", call: func(c *s3.Client) error {
			_, err := c.UploadPart(ctx, &s3.UploadPartInput{Bucket: b, Key: k, UploadId: id, PartNumber: aws.Int32(1), Body: strings.NewReader("x")})
			return err
		}},
		{op: "UploadPartCopy", call: func(c *s3.Client) error {
			_, err := c.UploadPartCopy(ctx, &s3.UploadPartCopyInput{Bucket: b, Key: k, UploadId: id, PartNumber: aws.Int32(1), CopySource: src})
			return err
		}},
		{op: "ListParts", call: func(c *s3.Client) error {
			_, err := c.ListParts(ctx, &s3.ListPartsInput{Bucket: b, Key: k, UploadId: id})
			return err
		}},
		{op: "CompleteMultipartUpload", conditional: true, call: func(c *s3.Client) error {
			_, err := c.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: b, Key: k, UploadId: id, IfNoneMatch: aws.String("*")})
			return err
		}},
		{op: "AbortMultipartUpload", call: func(c *s3.Client) error {
			_, err := c.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: b, Key: k, UploadId: id})
			return err
		}},
	}

	styles := []struct {
		name    string
		options func(*s3.Options)
		opts    []s3fault.Option
	}{
		{name: "path-style on a custom endpoint", options: func(o *s3.Options) {
			o.BaseEndpoint = aws.String("http://127.0.0.1:7070")
			o.UsePathStyle = true
		}},
		{name: "virtual-hosted on a custom endpoint", options: func(o *s3.Options) {
			o.BaseEndpoint = aws.String("https://storage.example.test:8443")
		}, opts: []s3fault.Option{s3fault.WithEndpointHost("storage.example.test")}},
		{name: "path-style on a custom endpoint that is named", options: func(o *s3.Options) {
			o.BaseEndpoint = aws.String("https://storage.example.test")
			o.UsePathStyle = true
		}, opts: []s3fault.Option{s3fault.WithEndpointHost("storage.example.test")}},
		{name: "virtual-hosted on AWS", options: func(o *s3.Options) {}},
		{name: "path-style on AWS", options: func(o *s3.Options) { o.UsePathStyle = true }},
		{name: "dual-stack on AWS", options: func(o *s3.Options) {
			o.EndpointOptions.UseDualStackEndpoint = aws.DualStackEndpointStateEnabled
		}},
	}
	for _, style := range styles {
		t.Run(style.name, func(t *testing.T) {
			faults := s3fault.New(answer("", nil), style.opts...)
			var seen []s3fault.Request
			faults.SetHook(func(r s3fault.Request) s3fault.Fault {
				seen = append(seen, r)
				return s3fault.Pass
			})
			client := s3.New(s3.Options{
				Region:           "ap-northeast-1",
				Credentials:      aws.AnonymousCredentials{},
				HTTPClient:       &http.Client{Transport: faults},
				RetryMaxAttempts: 1,
			}, style.options)
			for _, c := range calls {
				seen = seen[:0]
				// The empty answer is not a valid response for
				// every operation; only the request matters.
				_ = c.call(client)
				if len(seen) != 1 {
					t.Errorf("%s: %d requests", c.op, len(seen))
					continue
				}
				want := s3fault.Request{Op: c.op, Bucket: bucket, Key: key, Conditional: c.conditional}
				if c.onBucket || c.onService {
					want.Key = ""
				}
				if c.onService {
					want.Bucket = ""
				}
				got := seen[0]
				if got.HTTP == nil {
					t.Errorf("%s: no HTTP request", c.op)
				}
				got.HTTP = nil
				if got != want {
					t.Errorf("%s:\n got %+v\nwant %+v", c.op, got, want)
				}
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
	for _, f := range []s3fault.Fault{s3fault.Pass, s3fault.ConnError, s3fault.LostReply, s3fault.SlowDown, s3fault.TruncateBody(1), s3fault.Delay(time.Second)} {
		if f.String() == "" {
			t.Errorf("%#v has no description", f)
		}
	}
}
