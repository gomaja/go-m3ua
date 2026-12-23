module github.com/gomaja/go-m3ua

go 1.26

require (
	github.com/gomaja/go-ctxsync v0.0.0-20261223062723-79a9e45dd342
	github.com/gomaja/go-pointcode v0.0.0-20261223025027-e7cf7a7d9bc4
	github.com/gomaja/go-sctp v0.0.0-20261223064617-7f657bb482d7
	github.com/google/go-cmp v0.7.0
)

retract [v1.0.0, v1.3.1] // superseded: go get github.com/gomaja/go-m3ua@main
