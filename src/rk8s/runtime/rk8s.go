// Package runtime rk8s.go implements a container orchestration system built on Raft consensus.
// It provides a distributed, fault-tolerant service that manages Docker containers
// across multiple nodes, ensuring strong consistency of the cluster state.
package runtime

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/docker/docker/api/types"
	"log"
	"net"
	"net/http"
	"raft-k8s/src/raft"
	"raft-k8s/src/remote"
	"strconv"
	"sync"
	"time"
)

// PullImageRequest represents a request to pull a Docker image.
type PullImageRequest struct {
	Image string `json:"image"` // Image is the name of the Docker image to pull (e.g., "nginx:1.27-alpine").
}

// CreateContainerRequest represents a request to create a Docker container.
type CreateContainerRequest struct {
	Image string `json:"image"` // Image is the name of the Docker image to use for the container.
	Port  int    `json:"port"`  // Port is the container port that should be exposed.
}

// CreateContainerResponse contains the result of a container creation operation.
type CreateContainerResponse struct {
	ContainerID string `json:"container_id"` // ContainerID is the ID of the newly created container.
}

// StartContainerRequest represents a request to start a Docker container.
type StartContainerRequest struct {
	ContainerID string `json:"container_id"` // ContainerID is the ID of the container to start.
}

// ListContainersResponse contains the result of a list containers operation.
type ListContainersResponse struct {
	Containers []types.Container `json:"containers"` // Containers is the list of containers retrieved from Docker.
}

// LogContainerRequest represents a request to fetch logs from a Docker container.
type LogContainerRequest struct {
	ContainerID string `json:"container_id"` // ContainerID is the ID of the container to get logs from.
}

// LogContainerResponse contains the logs from a container.
type LogContainerResponse struct {
	Logs string `json:"logs"` // Logs contain the container logs as a string.
}

// RemoveContainerRequest represents a request to remove a Docker container.
type RemoveContainerRequest struct {
	ContainerID string `json:"container_id"` // ContainerID is the ID of the container to remove.
}

// DeleteRequest represents a request to delete a service or deployment
type DeleteRequest struct {
	Type string `json:"type"` // "service" or "deployment"
	Name string `json:"name"`
}

// SuccessResponse represents a success response
type SuccessResponse struct {
	Success bool   `json:"success"`
	Message string `json:"message,omitempty"`
}

// ErrorResponse represents an error response
type ErrorResponse struct {
	Error string `json:"error"`
}

// ServiceStatus tracks the status of services and deployments in the cluster.
// This serves as the local KV store to support operations like 'rkctl get svc' and 'rkctl get deploy'.
type ServiceStatus struct {
	svcStatus          map[string]bool     // svcStatus maps service names to their active status
	deployStatus       map[string]bool     // deployStatus maps deployment names to their active status
	replicas           map[string]int      // replicas maps service names to the number of replicas
	containers         map[string][]string // containers maps service names to the IDs of their running containers
	deploymentServices map[string][]string // deploymentServices maps deployment names to the services list contain
}

// HealthResponse is the JSON body returned by GET /health.
type HealthResponse struct {
	ID     int    `json:"id"`     // Worker ID
	Role   string `json:"role"`   // Raft role: leader|follower|candidate
	Leader bool   `json:"leader"` // True if this node is the current leader
	Active bool   `json:"active"` // True if the node is serving requests
}

// Worker is a data structure representing a node in the RaftK8s cluster.
// Each Worker is both a Raft peer (participating in consensus) and a node agent
// (reconciling the desired state with local Docker commands).
type Worker struct {
	id                int                         // id is the unique identifier for this worker in the cluster
	myInfo            WorkerInfo                  // myInfo contains this worker's network information
	allInfo           []WorkerInfo                // allInfo contains network information for all workers in the cluster
	active            bool                        // active indicates whether this worker is currently active in the cluster
	serviceStatus     *ServiceStatus              // serviceStatus maintains the local state of services and deployments
	isLeader          map[int]bool                // isLeader tracks whether this node is the Raft leader
	latestCommitIndex map[int]bool                // latestCommitIndex tracks the latest commit index processed in the Raft cluster
	httpServer        *http.Server                // httpServer serves the REST API for client interactions
	controlStub       *remote.Callee              // controlStub provides remote control capabilities
	applyCh           map[int]chan raft.ApplyMsg  // applyCh receives messages from Raft that need to be applied to the FSM
	resultCh          map[string]chan interface{} // resultCh is used to communicate operation results
	raftNode          *raft.RaftNode              // raftNode is the Raft node instance for this worker
	mu                sync.Mutex                  // mu protects concurrent access to Worker fields
}

// WorkerInfo contains network addressing information for a Worker.
// This is used to establish connections between nodes in the cluster.
type WorkerInfo struct {
	Id          int    // Id is the unique identifier for the worker
	ControlAddr string // ControlAddr is the address for control plane API requests
	RaftAddr    string // RaftAddr is the address for Raft consensus protocol communication
}

func generateCaddr(raftAddr string) string {
	host, portStr, err := net.SplitHostPort(raftAddr)
	if err != nil {
		log.Fatalf("Invalid RaftAddr format: %v", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		log.Fatalf("Invalid port in RaftAddr: %v", err)
	}
	return fmt.Sprintf("%s:%d", host, port+1)
}

// NewWorker creates a new worker instance with the provided information.
// pInfo contains information about all peers in the cluster,
// and the index specifies which peer this worker represents.
func NewWorker(pInfo []WorkerInfo, index int) *Worker {

	// validate index
	if index < 0 || index >= len(pInfo) {
		log.Fatalf("Invalid index %d for worker creation", index)
	}

	// construct peers list for Raft
	peers := make([]raft.RaftSetupInfo, len(pInfo))
	for i, w := range pInfo {
		peers[i] = raft.RaftSetupInfo{
			Id:    w.Id,
			Addr:  w.RaftAddr,
			Caddr: generateCaddr(w.RaftAddr),
		}
	}

	// construct raft peer
	raftPeer := raft.NewRaftPeer(peers, index)

	// bind applies channel
	applyC := make(chan raft.ApplyMsg, 256)
	raftPeer.SetApplyChannel(applyC)

	// create the worker instance
	w := &Worker{
		id:                pInfo[index].Id,
		myInfo:            pInfo[index],
		allInfo:           pInfo,
		active:            true,
		serviceStatus:     &ServiceStatus{svcStatus: make(map[string]bool), deployStatus: make(map[string]bool)},
		isLeader:          map[int]bool{pInfo[index].Id: false},
		latestCommitIndex: make(map[int]bool),
		applyCh:           map[int]chan raft.ApplyMsg{pInfo[index].Id: applyC},
		resultCh:          make(map[string]chan interface{}),
		raftNode:          raftPeer,
	}

	// activate raft control interface
	controlClient := &raft.ControlInterface{}
	if err := remote.CallerStubCreator(
		controlClient,
		raftPeer.GetPeerInfo().Caddr,
		false,
		false,
	); err != nil {
		log.Printf("Worker %d: failed to create control client: %v", w.id, err)
	} else {
		if remoteErr := controlClient.Activate(); remoteErr.Error() != "" {
			log.Printf("Worker %d: failed to activate Raft peer: %s", w.id, remoteErr.Error())
		}
	}

	// If this is a single‑node cluster, mark this worker as leader immediately
	if len(pInfo) == 1 {
		w.isLeader[w.id] = true
	}

	// go routine: handle commited logs
	go func() {
		for msg := range applyC {
			if msg.CommandValid {
				if b, ok := msg.Command.([]byte); ok {
					w.processAppliedCommand(b)
				}
			}
		}
	}()

	// go routine: leader listening loop
	go func() {
		ticker := time.NewTicker(300 * time.Millisecond)
		for range ticker.C {
			role := raftPeer.GetRole()
			w.mu.Lock()
			w.isLeader[w.id] = role == "leader"
			w.mu.Unlock()
		}
	}()

	// start HTTP server
	w.initHTTPServer()

	log.Printf("[worker %d] started (HTTP %s, Raft %s)", w.id, w.myInfo.ControlAddr, w.myInfo.RaftAddr)
	return w

}

// WorkerControlInterface defines the remote control operations that can be
// performed on a Worker node. These operations control the lifecycle of the node.
type WorkerControlInterface struct {
	Activate   func() remote.RemoteError
	Deactivate func() remote.RemoteError
	Terminate  func() remote.RemoteError
	GetStatus  func() remote.RemoteError
}

// ServiceResponse represents a service status
type ServiceResponse struct {
	Name       string            `json:"name"`
	Image      string            `json:"image"`
	Replicas   int               `json:"replicas"`
	Env        map[string]string `json:"env"`
	Version    string            `json:"version"`
	Status     string            `json:"status"`
	Containers []string          `json:"containers,omitempty"`
}

// DeploymentResponse represents a deployment status
type DeploymentResponse struct {
	Name     string            `json:"name"`
	Services []ServiceResponse `json:"services"`
	Version  string            `json:"version"`
	Status   string            `json:"status"`
}

// LogsResponse represents container logs response
type LogsResponse struct {
	Name string `json:"name"`
	Logs string `json:"logs"`
}

// ControlService implements the WorkerControlInterface for a Worker.
// It handles remote control requests to manage the worker's lifecycle.
type ControlService struct {
	node *Worker
}

// initHTTPServer initializes the HTTP server for the worker
func (w *Worker) initHTTPServer() {
	mux := http.NewServeMux()

	// Health check
	mux.HandleFunc("/health", w.handleHealth)

	// Service endpoints
	mux.HandleFunc("/svc/apply", w.handleSvcApply)
	mux.HandleFunc("/svc/delete", w.handleSvcDelete)
	mux.HandleFunc("/svc/get", w.handleGetSvc)
	mux.HandleFunc("/svc/logs", w.handleLogSvc)

	// Deployment endpoints
	mux.HandleFunc("/deploy/apply", w.handleDeployApply)
	mux.HandleFunc("/deploy/delete", w.handleDeployDelete)
	mux.HandleFunc("/deploy/get", w.handleGetDeploy)
	mux.HandleFunc("/deploy/logs", w.handleLogDeploy)

	w.httpServer = &http.Server{
		Addr:    w.myInfo.ControlAddr,
		Handler: mux,
	}

	go func() {
		log.Printf("Starting HTTP server on %s", w.myInfo.ControlAddr)
		if err := w.httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("HTTP server error: %v", err)
		}
	}()
}

func (w *Worker) forwardToLeader(cmdType CommandType, payload interface{}) (interface{}, error) {
	leaderID := w.raftNode.GetCurrentLeader()
	if leaderID == -1 {
		return nil, errors.New("no leader yet")
	}

	var leaderInfo *WorkerInfo
	for i := range w.allInfo {
		if w.allInfo[i].Id == leaderID {
			leaderInfo = &w.allInfo[i]
			break
		}
	}
	if leaderInfo == nil {
		return nil, errors.New("leader info not found")
	}

	endpoint := map[CommandType]string{
		CmdSvcApply:     "/svc/apply",
		CmdSvcDelete:    "/svc/delete",
		CmdDeployApply:  "/deploy/apply",
		CmdDeployDelete: "/deploy/delete",
	}[cmdType]

	if endpoint == "" {
		return nil, fmt.Errorf("unsupported cmd %d", cmdType)
	}

	b, _ := json.Marshal(payload)
	resp, err := http.Post(
		fmt.Sprintf("http://%s%s", leaderInfo.ControlAddr, endpoint),
		"application/json",
		bytes.NewBuffer(b),
	)
	if err != nil {
		return nil, fmt.Errorf("forward failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("leader returned %s", resp.Status)
	}

	var result interface{}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result, nil
}
