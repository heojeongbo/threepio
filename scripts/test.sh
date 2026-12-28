#!/bin/sh
# Check formatting and dependencies, vet, run the tests under the race detector,
# and hold coverage at 100%.
set -eu

cd "$(dirname "$0")/.."

# go vet does not check formatting, and this script is the only gate.
unformatted=$(gofmt -l .)
if [ -n "${unformatted}" ]; then
	echo "not gofmt'd:" >&2
	echo "${unformatted}" >&2
	exit 1
fi

# Whoever uses this gets no dependency with it: only the tests have one.
foreign=$(go list -deps -f '{{if not .Standard}}{{.ImportPath}}{{end}}' ./... | grep -v "^$(go list -m)" || true)
if [ -n "${foreign}" ]; then
	echo "not the standard library:" >&2
	echo "${foreign}" >&2
	exit 1
fi

go vet ./...
# A package counts as covered by whichever test runs it: the drivers are tested
# through the node, and the conformance suite through drivers.
go test -race -covermode=atomic -coverpkg=./... -coverprofile=cover.out ./...

# Concurrency bugs do not show up in a single run. Re-run without coverage,
# which is cheap because the build is already warm.
go test -race -count="${THREEPIO_TEST_COUNT:-5}" ./...

total=$(go tool cover -func=cover.out | awk '/^total:/ { print $NF }')
echo "coverage: ${total}"
if [ "${total}" != "100.0%" ]; then
	go tool cover -func=cover.out | grep -v '100.0%$' >&2
	echo "coverage must be 100.0%" >&2
	exit 1
fi
