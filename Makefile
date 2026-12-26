.PHONY: test race run clean-data lint gif

test:
	go test ./...

race:
	go test -race -count=3 ./...

run:
	go run ./cmd/raftkv -nodes 3 -data-dir .data

clean-data:
	rm -rf .data

lint:
	go vet ./...
	test -z "$$(gofmt -l .)"

gif:
	scripts/demo/record.sh
