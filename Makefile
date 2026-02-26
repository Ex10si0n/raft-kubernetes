PKGNAME     := rk8s
MKARGS      := -timeout 120s
BUILD_DIR   := build
WORKER_BIN  := $(BUILD_DIR)/rk8s-worker
RKCTL_BIN   := $(BUILD_DIR)/rkctl

$(shell mkdir -p $(BUILD_DIR))

.PHONY: all install-docker fix-docker-permission test-docker

$(WORKER_BIN):                                          \
		src/rk8s/runtime/worker/main.go               \
		$(shell go list -f '{{.Dir}}/*.go' ./src/rk8s/runtime/... )
	@echo "→ building rk8s-worker → $@"
	go build -o $@ ./src/rk8s/runtime/worker

$(RKCTL_BIN):                                           \
		src/rk8s/rkctl/main.go                         \
		$(shell go list -f '{{.Dir}}/*.go' ./src/rk8s/rkctl/... )
	@echo "→ building rkctl → $@"
	@go build -o $@ ./src/rk8s/rkctl

final: worker
	# install docker
	curl -fsSL https://get.docker.com/rootless | sh
	# test docker
	@echo "[INFO] Testing Docker access without sudo..."
	docker version > /dev/null && echo "[✓] Docker is usable without sudo" || echo "[x] Docker not usable without sudo"
	# run test
	go test -tags=integration ./src/rk8s/... -v $(MKARGS) -race

# Fix docker.sock permission
fix-docker-permission:
	sudo chown root:docker /var/run/docker.sock || true
	sudo chmod 660 /var/run/docker.sock || true

all: worker
	# install docker
	sudo apt -y install uidmap
	sudo apt -y install iptables
	curl -fsSL https://get.docker.com/rootless | sh
	# export + test + run in same shell
	PATH=/home/ubuntu/bin:$$PATH DOCKER_HOST=unix:///run/user/1000/docker.sock \
		docker version > /dev/null && echo "[✓] Docker is usable without sudo" || echo "[x] Docker not usable without sudo"
	PATH=/home/ubuntu/bin:$$PATH DOCKER_HOST=unix:///run/user/1000/docker.sock \
		go test -tags=integration ./src/rk8s/... -v $(MKARGS) -race

## Build the worker binary
build: worker rkctl
worker: $(WORKER_BIN)
rkctl:  $(RKCTL_BIN)

## Run cluster on local machine (dockerd needed)
local-spin-up:
	lsof -i tcp:7001,7002,7003 | awk 'NR!=1 {print $2}' | xargs kill -9
	./build/rk8s-worker --id 0 \
		--control-addr 127.0.0.1:7001 \
		--raft-addr 127.0.0.1:7002 \
		--cluster 0:127.0.0.1:7002:127.0.0.1:7001,1:127.0.0.1:8002:127.0.0.1:8001,2:127.0.0.1:9002:127.0.0.1:9001 &

	lsof -i tcp:8001,8002,8003 | awk 'NR!=1 {print $2}' | xargs kill -9
	./build/rk8s-worker --id 1 \
		--control-addr 127.0.0.1:8001 \
		--raft-addr 127.0.0.1:8002 \
		--cluster 0:127.0.0.1:7002:127.0.0.1:7001,1:127.0.0.1:8002:127.0.0.1:8001,2:127.0.0.1:9002:127.0.0.1:9001 &

	lsof -i tcp:9001,9002,9003 | awk 'NR!=1 {print $2}' | xargs kill -9
	./build/rk8s-worker --id 1 \
		--control-addr 127.0.0.1:9001 \
		--raft-addr 127.0.0.1:9002 \
		--cluster 0:127.0.0.1:7002:127.0.0.1:7001,1:127.0.0.1:8002:127.0.0.1:8001,2:127.0.0.1:9002:127.0.0.1:9001 &

## Check the local cluster health
local-health:
	@echo "─ node 0 ─" ; \
	curl -s http://127.0.0.1:7001/health | jq . ; \
	echo "─ node 1 ─" ; \
	curl -s http://127.0.0.1:8001/health | jq . ; \
	echo "─ node 2 ─" ; \
	curl -s http://127.0.0.1:9001/health | jq .

## Kill all local cluster processes
local-kill:
	lsof -i tcp:7001,7002,7003 | awk 'NR!=1 {print $$2}' | xargs kill -9
	lsof -i tcp:8001,8002,8003 | awk 'NR!=1 {print $$2}' | xargs kill -9
	lsof -i tcp:9001,9002,9003 | awk 'NR!=1 {print $$2}' | xargs kill -9

## Apply service for local cluster
local-apply-svc:
	curl -X POST 127.0.0.1:7001/svc/apply \
		 -H 'Content-Type: application/json' \
		 -d @src/rk8s/test/nginx-svc.json

## Delete service for local cluster
local-delete-svc:
	curl -X POST http://127.0.0.1:7001/svc/delete \
		 -H "Content-Type: application/json" \
		 -d '{"type":"service","name":"echo"}'

## Get service for local cluster
local-get-svc:
	curl "127.0.0.1:7001/svc/get?name=echo"
	curl "127.0.0.1:8001/svc/get?name=echo"
	curl "127.0.0.1:9001/svc/get?name=echo"

## Get service logs for local cluster
local-get-svc-logs:
	curl "127.0.0.1:7001/svc/logs?name=echo"
	curl "127.0.0.1:8001/svc/logs?name=echo"
	curl "127.0.0.1:9001/svc/logs?name=echo"

## Apply service for cluster (different machines)
cluster-apply-svc:
	curl -X POST raft-peer-1.orb.local:7001/svc/apply \
		 -H 'Content-Type: application/json' \
		 -d @src/rk8s/test/nginx-svc.json

## Delete service for cluster (different machines)
cluster-delete-svc:
	curl -X POST raft-peer-1.orb.local:7001/svc/delete \
		 -H "Content-Type: application/json" \
		 -d '{"type":"service","name":"echo"}'

## Get service for cluster (different machines)
cluster-get-svc:
	curl "raft-peer-1.orb.local:7001/svc/get?name=echo"

## Get service logs for cluster (different machines)
cluster-get-svc-logs:
	curl "raft-peer-1.orb.local:7001/svc/logs?name=echo"

docs:
	go list ./src/rk8s/... | xargs -L1 go doc -u -all > $(PKGNAME)-doc.txt

clean:
	@rm -f $(WORKER_BIN) $(RKCTL_BIN)
	@rm -rf $(BUILD_DIR) $(PKGNAME)-doc.txt
