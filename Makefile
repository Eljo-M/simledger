.PHONY: build test test-race fuzz ablation bench clean fmt vet

BINARY := simledger

build:
	go build -o $(BINARY) ./cmd/simledger

test:
	go test -v ./...

test-race:
	go test -v -race ./...

fuzz: build
	./$(BINARY) fuzz --seeds 2000 --fault-profile nemesis

ablation: build
	./$(BINARY) ablation --seeds 200

bench: build
	./$(BINARY) bench --nodes 3 --ops 6000 --batch 32

fmt:
	gofmt -s -w .

vet:
	go vet ./...

clean:
	rm -f $(BINARY)
	rm -rf .simledger-bench-*
