.PHONY: test race run clean-data bench lint gif

test:
	go test ./...

race:
	go test -race -count=3 ./...

run:
	go run ./cmd/raftkv -nodes 3 -data-dir .data

clean-data:
	rm -rf .data

bench:
	go run ./cmd/raftbench

lint:
	go vet ./...
	test -z "$$(gofmt -l .)"

gif:
	scripts/demo/record.sh
