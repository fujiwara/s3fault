# s3fault

Fault injection for S3 clients in Go tests.

`s3fault.Transport` is an `http.RoundTripper` to put under the HTTP client of an S3 SDK. It fails, delays, or drops the replies of the requests you choose, and lets the others through to a real server.

It sits below the SDK, so the SDK's own retries, its multipart uploads and its error handling run as they do against a failing S3. A mock of the SDK's interface cannot show you that.

The package imports the standard library only. It recognizes requests by method, query and headers, so it does not tie you to a version of an SDK.

## Usage

```go
import (
	"net/http"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/fujiwara/s3fault"
)

func TestLostReply(t *testing.T) {
	faults := s3fault.New(http.DefaultTransport)
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.HTTPClient = &http.Client{Transport: faults}
	})

	// The next PutObject reaches the server, but its reply is lost.
	faults.FailNext(s3fault.PutObject, 1, s3fault.LostReply)

	_, err := client.PutObject(ctx, &s3.PutObjectInput{ /* ... */ })
	// The SDK has sent the request again. What did your code see?

	if n := faults.Count(s3fault.PutObject); n != 2 {
		t.Errorf("%d attempts, want 2", n)
	}
}
```

A `Transport` also has the `Do` method that an SDK asks of its HTTP client, and can wrap a client that the program has already:

```go
s3.NewFromConfig(cfg, func(o *s3.Options) {
	faults = s3fault.NewWithClient(o.HTTPClient) // or s3fault.New(transport)
	o.HTTPClient = faults
})
```

Point the client at any S3 compatible server for the requests that pass: a local one in a container is enough.

## Faults

| Fault | The server sees the request | The client gets |
| --- | --- | --- |
| `Pass` | yes | the response |
| `ConnError` | no | an error that wraps `ErrInjected` |
| `LostReply` | yes | an error that wraps `ErrInjected` |
| `Status(status, code, message)` | no | that status with an S3 error body |
| `SlowDown` | no | `503 SlowDown` |
| `InternalError` | no | `500 InternalError` |
| `TruncateBody(n)` | yes | the response, whose body fails with `io.ErrUnexpectedEOF` after n bytes |
| `TruncateRequestBody(n)` | at most n bytes of its body | an error that wraps `ErrInjected` |
| `Delay(d)` | yes, after d | the response |
| `DelayReply(d)` | yes, at once | the response, d after the server answered |
| `Hang` | no | nothing until the request is canceled, then the error of its context |
| `HangReply` | yes | nothing until the request is canceled, then the error of its context |

`fault.After(d)` puts a delay before any fault, and `fault.AfterReply(d)` one after the server has answered, for the faults that send the request: `LostReply.AfterReply(d)` loses the reply of a server that took d to give it. The delays end early, with the error of the context, when the request is canceled.

S3 can answer `CompleteMultipartUpload`, `CopyObject` and `UploadPartCopy` with `200 OK` and an error in the body, when it fails after it has sent the status. `Status` with 200 makes that answer:

```go
faults.FailNext(s3fault.CompleteMultipartUpload, 1,
	s3fault.Status(http.StatusOK, "InternalError", "We encountered an internal error. Please try again."))
```

The AWS SDK for Go v2 reads it as the error `InternalError` and sends the request again. A client that looks at the status only takes it for a success.

`Hang` shows whether a call ends when its caller goes away:

```go
faults.FailNext(s3fault.UploadPartCopy, 1, s3fault.Hang)
ctx, cancel := context.WithCancel(ctx)
go copyLargeObject(ctx, client) // must return soon after cancel()
```

`Delay` and `DelayReply` differ in what the server has seen when the caller gives up. With `Delay` the request was never sent. With `DelayReply` the server has done what was asked and the caller reports a timeout, as for a `CompleteMultipartUpload` or a `CopyObject` that succeeded too late:

```go
faults.FailNext(s3fault.CompleteMultipartUpload, 1, s3fault.DelayReply(time.Minute))
ctx, cancel := context.WithTimeout(ctx, time.Second)
defer cancel()
_, err := client.CompleteMultipartUpload(ctx, input)
// err is a timeout, and the object is there.
```

## Choosing requests

`FailNext(op, n, fault)` applies a fault to the next n requests of an operation.

For anything else, install a hook. It is called once per HTTP request, which is once per attempt of the SDK:

```go
faults.SetHook(func(r s3fault.Request) s3fault.Fault {
	if r.Op == s3fault.UploadPart && r.HTTP.URL.Query().Get("partNumber") == "2" {
		return s3fault.ConnError
	}
	if r.Conditional && strings.HasPrefix(r.Key, "locks/") {
		return s3fault.LostReply
	}
	return s3fault.Pass
})
```

With the AWS SDKs, a `Request` also tells which attempt of a call it is. Failing every first attempt is a fault that the callers of the SDK should not notice, so a whole test suite can run under it:

```go
faults.SetHook(func(r s3fault.Request) s3fault.Fault {
	if r.Attempt == 1 {
		return s3fault.ConnError
	}
	return s3fault.Pass
})
```

A `Request` has the operation named as in the S3 API (`PutObject`, `CompleteMultipartUpload`, `GetBucketVersioning`, ...), the bucket, the key, whether it carries `If-Match` or `If-None-Match`, the attempt and the invocation ID that the AWS SDKs send (`Amz-Sdk-Request` and `Amz-Sdk-Invocation-Id`; `0` and empty for other clients), and the `*http.Request` itself. A request that is not recognized has its HTTP method as the operation.

`Count(op)` tells how many HTTP requests of an operation were seen, sent or not.

`Requests()` returns the requests in the order they came, each with the fault it met. Print it when a test fails:

```go
t.Errorf("the upload failed: %v\n%v", err, faults.Requests())
// [CreateMultipartUpload bucket/key (attempt 1): pass UploadPart bucket/key (attempt 1): lost reply ...]
```

`ResetCounts()` empties both. All requests are kept until then; for a `Transport` that lives long, set `WithHistoryLimit(n)`.

A hook may call `Count`, `Requests`, `ResetCounts`, `SetHook` and `FailNext`. The count includes the request the hook is called for:

```go
// Fail UploadPart from the second request on.
faults.SetHook(func(r s3fault.Request) s3fault.Fault {
	if r.Op == s3fault.UploadPart && faults.Count(s3fault.UploadPart) >= 2 {
		return s3fault.ConnError
	}
	return s3fault.Pass
})
```

## As a proxy

A `Transport` is in the process of the client. To put the faults between a built program and its storage server, as in a chaos run, serve it as a reverse proxy and give the address of the proxy to the program as its S3 endpoint:

```go
target, _ := url.Parse("http://127.0.0.1:9000") // the S3 compatible server
faults := s3fault.New(nil, s3fault.WithHistoryLimit(1000))
faults.SetHook(func(r s3fault.Request) s3fault.Fault {
	if r.Op == s3fault.PutObject && rand.IntN(10) == 0 {
		return s3fault.LostReply
	}
	return s3fault.Pass
})
log.Fatal(http.ListenAndServe("127.0.0.1:9001", faults.Handler(target)))
```

The faults that break a connection (`ConnError`, `LostReply`, `TruncateBody`, `TruncateRequestBody`) break the connection of the client of the proxy too, instead of answering `502`.

The `Host` header is passed on as the client sent it, because it is signed. The target is therefore called by the name of the proxy, which a local S3 compatible server accepts and AWS does not.

### The command

`cmd/s3fault` is that proxy as a program, for tests that are not written in Go, or that run a built binary: it makes the server slow and fails a share of the requests.

Binaries for Linux, macOS and Windows are attached to the [releases](https://github.com/fujiwara/s3fault/releases). With Go:

```console
$ go install github.com/fujiwara/s3fault/cmd/s3fault@latest
```

```console
$ s3fault -listen 127.0.0.1:9001 -target http://127.0.0.1:9000 \
    -delay-reply 50ms \
    -fault SlowDown:1% \
    -fault LostReply:0.5%:PutObject,DeleteObject
s3fault: 2026/12/17 17:02:39 listening on http://127.0.0.1:9001 for http://127.0.0.1:9000, seed 14212295164593505055
s3fault: 2026/12/17 17:02:41 GetObject bucket/key (attempt 1): 503 SlowDown
```

- `-delay` and `-delay-reply` apply to every request, whether it meets a fault or not: the first waits before the request is sent, the second holds the outcome back after the server has acted, which is the latency of a distant S3. An answer that the proxy makes up without asking the server, such as `SlowDown`, comes after both.
- `-fault FAULT:RATE[:OPERATIONS]` may be repeated. A request meets the first one that applies to its operation and whose turn it is. Without operations it applies to all requests.

| `FAULT` | |
|---|---|
| `ConnError`, `LostReply`, `SlowDown`, `InternalError`, `Hang`, `HangReply` | as in the package |
| `Status=STATUS/CODE` | `Status(STATUS, CODE, ...)`, such as `Status=429/TooManyRequests` |
| `TruncateBody=N`, `TruncateRequestBody=N` | the body breaks off after `N` bytes |
| `Delay=DURATION`, `DelayReply=DURATION` | a request that passes, later than the others by that much |

Every fault is logged, unless `-quiet` is given, and the proxy logs how often it injected each when it ends (on `SIGINT` or `SIGTERM`). `-seed` repeats the random choices of a run; which request gets which still depends on the order in which they arrive.

## Addressing

Path-style requests (`/bucket/key`) and the virtual-hosted names of AWS (`bucket.s3.region.amazonaws.com`) are recognized as they are. For another server that is addressed in virtual-hosted style, name its host:

```go
faults := s3fault.New(base, s3fault.WithEndpointHost("storage.example.com"))
```

## Limitations

- Not every sub-resource of a bucket is known. An unknown one on a GET of a bucket is taken for `ListObjects`.
- Faults are per request. There is no model of a connection: `TruncateRequestBody` breaks an upload in the middle and `TruncateBody` a download, but a fault cannot hit, say, all the requests on one connection.
- The tests run against the AWS SDK for Go v2. Other clients should work, as only the REST API is looked at, but are not tested. Those tests are in a module of their own (`sdktest`), so s3fault does not add the SDK, or any version of it, to the requirements of your module.

## License

MIT
