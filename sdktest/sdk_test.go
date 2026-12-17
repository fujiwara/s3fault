// Package sdktest tests s3fault with the AWS SDK for Go v2. It is a module of
// its own, so that the SDK is not a requirement of s3fault itself.
package sdktest

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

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
				if got.Attempt != 1 || got.InvocationID == "" {
					t.Errorf("%s: attempt %d of invocation %q, want 1 of some", c.op, got.Attempt, got.InvocationID)
				}
				got.Attempt, got.InvocationID = 0, ""
				if got != want {
					t.Errorf("%s:\n got %+v\nwant %+v", c.op, got, want)
				}
			}
		})
	}
}

// TestAsHTTPClient gives the Transport to the SDK as its HTTP client, on
// top of an HTTP client of the SDK's kind.
func TestAsHTTPClient(t *testing.T) {
	var sent int
	var base aws.HTTPClient = &http.Client{Transport: answer("", &sent)}
	faults := s3fault.NewWithClient(base)
	client := s3.New(s3.Options{
		Region:       "ap-northeast-1",
		Credentials:  aws.AnonymousCredentials{},
		HTTPClient:   faults,
		BaseEndpoint: aws.String("http://127.0.0.1:7070"),
		UsePathStyle: true,
	})
	faults.FailNext(s3fault.DeleteObject, 1, s3fault.ConnError)
	_, err := client.DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: aws.String("b"), Key: aws.String("k")})
	if err != nil {
		t.Errorf("DeleteObject: %v, want the SDK to retry", err)
	}
	if n := faults.Count(s3fault.DeleteObject); n != 2 || sent != 1 {
		t.Errorf("%d attempts, %d sent, want 2 and 1", n, sent)
	}
}

// TestFirstAttemptFails fails the first attempt of every call, which a
// caller of the SDK should not notice.
func TestFirstAttemptFails(t *testing.T) {
	var sent int
	faults := s3fault.New(answer("", &sent))
	var seen []s3fault.Request
	faults.SetHook(func(r s3fault.Request) s3fault.Fault {
		seen = append(seen, r)
		if r.Attempt == 1 {
			return s3fault.ConnError
		}
		return s3fault.Pass
	})
	client := s3.New(s3.Options{
		Region:       "ap-northeast-1",
		Credentials:  aws.AnonymousCredentials{},
		HTTPClient:   faults,
		BaseEndpoint: aws.String("http://127.0.0.1:7070"),
		UsePathStyle: true,
	})
	ctx := context.Background()
	b, k := aws.String("b"), aws.String("k")
	if _, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: b, Key: k, Body: strings.NewReader("x")}); err != nil {
		t.Errorf("PutObject: %v", err)
	}
	if _, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: b, Key: k}); err != nil {
		t.Errorf("DeleteObject: %v", err)
	}
	if len(seen) != 4 || sent != 2 {
		t.Fatalf("%d requests, %d sent, want 4 and 2", len(seen), sent)
	}
	for i, r := range seen {
		if want := i%2 + 1; r.Attempt != want {
			t.Errorf("request %d (%s): attempt %d, want %d", i, r.Op, r.Attempt, want)
		}
	}
	if seen[0].InvocationID == "" || seen[0].InvocationID != seen[1].InvocationID {
		t.Errorf("the attempts of PutObject have invocations %q and %q", seen[0].InvocationID, seen[1].InvocationID)
	}
	if seen[1].InvocationID == seen[2].InvocationID {
		t.Errorf("two calls share the invocation %q", seen[1].InvocationID)
	}
}

// TestTruncatedUploadIsRetried cuts the body of an UploadPart, which the
// SDK takes for a connection that broke.
func TestTruncatedUploadIsRetried(t *testing.T) {
	var sent int
	faults := s3fault.New(answer("", &sent))
	client := s3.New(s3.Options{
		Region:       "ap-northeast-1",
		Credentials:  aws.AnonymousCredentials{},
		HTTPClient:   faults,
		BaseEndpoint: aws.String("http://127.0.0.1:7070"),
		UsePathStyle: true,
	})
	faults.FailNext(s3fault.UploadPart, 1, s3fault.TruncateRequestBody(3))
	_, err := client.UploadPart(context.Background(), &s3.UploadPartInput{
		Bucket: aws.String("b"), Key: aws.String("k"), UploadId: aws.String("u"), PartNumber: aws.Int32(1),
		Body: strings.NewReader("0123456789"),
	})
	if err != nil {
		t.Errorf("UploadPart: %v, want the SDK to retry\n%v", err, faults.Requests())
	}
	if n := faults.Count(s3fault.UploadPart); n != 2 || sent != 2 {
		t.Errorf("%d attempts, %d sent, want 2 and 2\n%v", n, sent, faults.Requests())
	}
}

// TestErrorIn200 answers 200 OK with an error in the body, as S3 can for
// the operations that take long, and checks that the SDK reads it as an
// error.
func TestErrorIn200(t *testing.T) {
	ctx := context.Background()
	b, k := aws.String("b"), aws.String("k")
	calls := []struct {
		op     string
		answer string
		call   func(c *s3.Client) error
	}{
		{op: s3fault.CompleteMultipartUpload,
			answer: `<CompleteMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><ETag>"etag"</ETag></CompleteMultipartUploadResult>`,
			call: func(c *s3.Client) error {
				_, err := c.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: b, Key: k, UploadId: aws.String("u")})
				return err
			}},
		{op: s3fault.CopyObject,
			answer: `<CopyObjectResult><ETag>"etag"</ETag></CopyObjectResult>`,
			call: func(c *s3.Client) error {
				_, err := c.CopyObject(ctx, &s3.CopyObjectInput{Bucket: b, Key: k, CopySource: aws.String("b/source")})
				return err
			}},
		{op: s3fault.UploadPartCopy,
			answer: `<CopyPartResult><ETag>"etag"</ETag></CopyPartResult>`,
			call: func(c *s3.Client) error {
				_, err := c.UploadPartCopy(ctx, &s3.UploadPartCopyInput{Bucket: b, Key: k, UploadId: aws.String("u"), PartNumber: aws.Int32(1), CopySource: aws.String("b/source")})
				return err
			}},
	}
	for _, c := range calls {
		t.Run(c.op, func(t *testing.T) {
			var sent int
			faults := s3fault.New(answer(c.answer, &sent))
			newClient := func(attempts int) *s3.Client {
				return s3.New(s3.Options{
					Region:           "ap-northeast-1",
					Credentials:      aws.AnonymousCredentials{},
					HTTPClient:       faults,
					BaseEndpoint:     aws.String("http://127.0.0.1:7070"),
					UsePathStyle:     true,
					RetryMaxAttempts: attempts,
				})
			}
			fault := s3fault.Status(http.StatusOK, "InternalError", "We encountered an internal error. Please try again.")

			// Without retries, the caller gets the error of the body.
			faults.FailNext(c.op, 1, fault)
			err := c.call(newClient(1))
			var apiErr smithy.APIError
			if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "InternalError" {
				t.Errorf("err=%v, want an API error with the code InternalError", err)
			}

			// With retries, the SDK sends the request again.
			faults.ResetCounts()
			faults.FailNext(c.op, 1, fault)
			if err := c.call(newClient(3)); err != nil {
				t.Errorf("err=%v, want the SDK to retry", err)
			}
			if n := faults.Count(c.op); n != 2 {
				t.Errorf("%d attempts, want 2\n%v", n, faults.Requests())
			}
		})
	}
}

// TestProxy puts the faults in a reverse proxy between the SDK and a server.
func TestProxy(t *testing.T) {
	var hosts []string
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		hosts = append(hosts, r.Host)
		mu.Unlock()
	}))
	defer server.Close()
	target, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	faults := s3fault.New(nil)
	proxy := httptest.NewServer(faults.Handler(target))
	defer proxy.Close()

	client := s3.New(s3.Options{
		Region:       "ap-northeast-1",
		Credentials:  aws.AnonymousCredentials{},
		BaseEndpoint: aws.String(proxy.URL),
		UsePathStyle: true,
	})
	for _, fault := range []s3fault.Fault{s3fault.ConnError, s3fault.LostReply, s3fault.SlowDown, s3fault.TruncateRequestBody(3)} {
		faults.ResetCounts()
		hosts = nil
		faults.FailNext(s3fault.PutObject, 1, fault)
		_, err := client.PutObject(context.Background(), &s3.PutObjectInput{
			Bucket: aws.String("b"), Key: aws.String("dir/a key"), Body: strings.NewReader("0123456789"),
		})
		if err != nil {
			t.Errorf("%s: %v, want the SDK to retry", fault, err)
		}
		got := faults.Requests()
		if len(got) != 2 || got[0].Fault != fault || got[1].Request.Attempt != 2 ||
			got[1].Request.Op != s3fault.PutObject || got[1].Request.Bucket != "b" || got[1].Request.Key != "dir/a key" {
			t.Errorf("%s: the proxy saw %v", fault, got)
		}
		// The signature covers the Host header, so the target must get
		// the one that the client sent.
		mu.Lock()
		for _, host := range hosts {
			if want := strings.TrimPrefix(proxy.URL, "http://"); host != want {
				t.Errorf("%s: the target saw the host %s, want %s", fault, host, want)
			}
		}
		mu.Unlock()
	}
}
