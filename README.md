# RaftK8s

RaftK8s is a from‑scratch container‑orchestration platform that borrows Kubernetes’ core ideas
but embeds its own **Raft** consensus group instead of etcd.  
Each cluster machine is both

* a **Raft peer** – replicating the ground‑truth “desired state” log, and
* a **node agent** – converting that state into local `docker`commands.

## Project Goals

| Goal                    | Delivered Feature                                                                                                                                           |
|-------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Reliability**         | Strong consistency via multi‑node *Raft* replication                                                                                                        |
| **Simplicity**          | Exactly **8 FSM commands**: `SvcApply/Delete/Get/Log`, `DeployApply/Delete/Get/Log`                                                                         |
| **Basic orchestration** | “Service” object with `replica=n` so every node runs *n* identical containers                                                                               |
| **Batch rollout**       | “Deploy” object that expands into multiple `Service`s in one atomic log entry                                                                               |
| **RK Control CLI**      | `rkctl` – a kubectl‑like CLI supporting `apply`, `delete`, `get`, `logs`                                                                                    |
| **Docker Runtime**      | A lightweight **agent** on each node watches the local FSM snapshot and issues `docker pull / run / stop / rm` to reconcile reality with the desired state. |
| **Automation**          | Once an object is applied, the system is fully automated—replicas are started, restarted, and garbage‑collected without further user input.                 |

## System Behavior

| Aspect                | Description                                                                                             |
|-----------------------|---------------------------------------------------------------------------------------------------------|
| **Interaction**       | Users control system through `rkctl` (kubectl-like CLI)                                                 |
| **Control-plane API** | Single HTTP+JSON REST API exposed by any Raft node; followers proxy requests to Raft leader             |
| **Consensus**         | Each node runs a Raft peer; all state mutations go through Raft log and are applied to FSM on each node |

## Implementation Outline

| Layer                       | Technology / Library                                                            |
|-----------------------------|---------------------------------------------------------------------------------|
| **Language**                | **Go**                                                                          |
| **Consensus**               | current `raft` implementation                                                   |
| **Local store / snapshots** | current `hkvc` implementation                                                   |
| **Container runtime**       | **DockerEngine API** `github.com/moby/moby` GoSDK.                              |
| **CLI**                     | `github.com/spf13/cobra` + `github.com/spf13/viper` for flags and YAML parsing. |
| **Testing/CI**              | `go test`, GitHub Actions CI.                                                   |

## Test Plans

| Phase          | Description                                            | Status                  | Test file                      | Function                                                              | Mark |
|----------------|--------------------------------------------------------|-------------------------|--------------------------------|-----------------------------------------------------------------------|------|
| U-1 Logic      | YAML/JSON parsing, CLI input/flags, worker input/flags | :ballot_box_with_check: | `rk8s/rkctl/rkctl_test.go`     | `TestU1_YAMLParsing` `TestU1_CLIFlags`                                | 20   |
| U-2 FSM        | Docker API calls.                                      | :ballot_box_with_check: | `rk8s/runtime/runtime_test.go` | `TestU2_DockerWorkflow` `TestU2_StartContainer` `TestU2_LogContainer` | 60   |
| I-1 Functional | spin up a cluster, deploy a service.                   | :ballot_box_with_check: | `rk8s/test/rk8s_test.go`       | `TestI1_SpinUpCluster` `TestI1_DeployService`                         | 60   |
| I-2 Failures   | node failures (process killed), and leader crash.      | :ballot_box_with_check: | `rk8s/test/rk8s_test.go`       | `TestI2_NodeFailure` `TestI2_LeaderCrash`                             | 60   |

* Note: Mark for each phase **evenly distributed** for each test function

## Build and Run tests

```bash
# Build the project, it will create build/rk8s-worker and build/rkctl
make build

# Run all tests, dockerd must be running
make final
```

## How to use

On different worker nodes, run the following command to start the RaftK8s worker, an example is given below:

```bash
# Start the rk8s worker on node 0
./build/rk8s-worker --id 0 \
			  --control-addr 0.0.0.0:7001 \
			  --raft-addr 0.0.0.0:7002 \
			  --cluster   0:198.19.249.246:7002:198.19.249.246:7001,1:198.19.249.78:8002:198.19.249.78:8001,2:198.19.249.16:9002:198.19.249.16:9001

# Start the rk8s worker on node 1
./build/rk8s-worker --id 1 \
			  --control-addr 0.0.0.0:8001 \
			  --raft-addr 0.0.0.0:8002 \
			  --cluster   0:198.19.249.246:7002:198.19.249.246:7001,1:198.19.249.78:8002:198.19.249.78:8001,2:198.19.249.16:9002:198.19.249.16:9001

# Start the rk8s worker on node 2
./build/rk8s-worker --id 2 \
			  --control-addr 0.0.0.0:9001 \
			  --raft-addr 0.0.0.0:9002 \
			  --cluster   0:198.19.249.246:7002:198.19.249.246:7001,1:198.19.249.78:8002:198.19.249.78:8001,2:198.19.249.16:9002:198.19.249.16:9001
```

To control the cluster, you can use the `rkctl` command line tool.

```bash
# Apply deployment 
rkctl deploy apply -f path/to/my-deployment.yaml

# Get deployment
rkctl get deploy

# Get service
rkctl svc apply -f path/to/my-microservice.yaml

# Get service
rkctl get svc

# Get service logs
rkctl logs my-microservice
```

We have provided an example in Makefile. Try it by running:

```bash
# Build the project, it will create build/rk8s-worker and build/rkctl
make build

# Spin up a local cluster with 3 nodes
make local-spin-up

# Run health check
make local-health

# Apply a service 
make local-apply-svc

# Get the service
make local-get-svc

# Get the service logs
make local-get-svc-logs

# Delete the service
make local-delete-svc

# Kill the cluster
make local-kill
```