# Changelog

## [v0.0.3](https://github.com/fujiwara/s3fault/compare/v0.0.2...v0.0.3) - 2026-12-17

- Add the s3fault command: a proxy with delays and faults at a rate by @fujiwara in https://github.com/fujiwara/s3fault/pull/24
- Release binaries of the s3fault command by @fujiwara in https://github.com/fujiwara/s3fault/pull/26

## [v0.0.2](https://github.com/fujiwara/s3fault/compare/v0.0.1...v0.0.2) - 2026-12-17

- Keep the AWS SDK out of the main module's go.mod by @fujiwara in https://github.com/fujiwara/s3fault/pull/13
- Call the hook without the mutex held by @fujiwara in https://github.com/fujiwara/s3fault/pull/15
- Add Do, and NewWithClient for a base that has Do by @fujiwara in https://github.com/fujiwara/s3fault/pull/16
- Tell the hook which attempt of the SDK a request is by @fujiwara in https://github.com/fujiwara/s3fault/pull/17
- Keep a history of the requests seen by @fujiwara in https://github.com/fujiwara/s3fault/pull/18
- Add DelayReply: a reply that is late after the server has acted by @fujiwara in https://github.com/fujiwara/s3fault/pull/19
- Add Hang and HangReply: wait until the request is canceled by @fujiwara in https://github.com/fujiwara/s3fault/pull/20
- Add TruncateRequestBody: cut the request body after n bytes by @fujiwara in https://github.com/fujiwara/s3fault/pull/21
- README: an error in a 200 response by @fujiwara in https://github.com/fujiwara/s3fault/pull/22
- Add Handler: serve a Transport as a reverse proxy by @fujiwara in https://github.com/fujiwara/s3fault/pull/23

## [v0.0.1](https://github.com/fujiwara/s3fault/commits/v0.0.1) - 2026-12-17

- Add tagpr to cut releases by @fujiwara in https://github.com/fujiwara/s3fault/pull/1
