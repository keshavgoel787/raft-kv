.PHONY: test race run lint gif

test:
	go test ./...

race:
	go test -race -count=3 ./...

run:
	go run ./cmd/raftkv -nodes 3

lint:
	go vet ./...
	test -z "$$(gofmt -l .)"

gif:
	scripts/demo/record.sh
