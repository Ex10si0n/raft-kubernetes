package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/docker/docker/client"
	"log"
	"math/rand"
	"raft-k8s/src/raft"
	"raft-k8s/src/remote"
	"strings"
	"time"
)

type CommandType int

const (
	CmdSvcApply CommandType = iota
	CmdDeployApply
	CmdSvcDelete
	CmdDeployDelete
	CmdSvcGet
	CmdDeployGet
	CmdSvcLog
	CmdDeployLog
)

type Command struct {
	Type      CommandType     `json:"type"`
	RequestID string          `json:"request_id"`
	Payload   json.RawMessage `json:"payload"`
}

// mustJSONMarshal is a helper that panics on marshal error; only used in fast‑path.
func mustJSONMarshal(v interface{}) []byte {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return data
}

// submitCommand submits a command to the Raft
func (w *Worker) submitCommand(cmdType CommandType, payload interface{}) (interface{}, error) {
	raftNode := w.raftNode
	if raftNode == nil {
		return nil, errors.New(fmt.Sprintf("raft node for worker %d not found", w.id))
	}

	w.mu.Lock()

	if !w.active {
		w.mu.Unlock()
		return nil, errors.New("worker inactive")
	}

	// Check if the worker is the leader
	isLeader := w.isLeader[w.id]

	if !isLeader {
		w.mu.Unlock()
		// forward to leader
		return w.forwardToLeader(cmdType, payload)
	}

	// Fast‑path optimization: if the cluster only has this one node,
	// commit the command locally without going through the RPC layer.
	if len(w.allInfo) == 1 {
		requestID := fmt.Sprintf("%d-%d", time.Now().UnixNano(), rand.Int())
		resultCh := make(chan interface{}, 1)
		w.resultCh[requestID] = resultCh

		// Build the command object
		payloadBytes, err := json.Marshal(payload)
		if err != nil {
			delete(w.resultCh, requestID)
			w.mu.Unlock()
			return nil, fmt.Errorf("failed to marshal payload: %v", err)
		}
		cmd := Command{
			Type:      cmdType,
			RequestID: requestID,
			Payload:   payloadBytes,
		}

		// Apply immediately
		go w.processAppliedCommand(mustJSONMarshal(cmd))

		w.mu.Unlock()

		select {
		case result := <-resultCh:
			w.mu.Lock()
			delete(w.resultCh, requestID)
			w.mu.Unlock()
			return result, nil
		case <-time.After(10 * time.Second):
			w.mu.Lock()
			delete(w.resultCh, requestID)
			w.mu.Unlock()
			return nil, errors.New("timed out waiting for command to be applied")
		}
	}

	// Create a raft client
	client := &raft.ControlInterface{}
	err := remote.CallerStubCreator(client, raftNode.GetPeerInfo().Caddr, false, false)
	if err != nil {
		return nil, fmt.Errorf("failed to create raft client: %v", err)
	}

	requestID := fmt.Sprintf("%d-%d", time.Now().UnixNano(), rand.Int())
	resultCh := make(chan interface{}, 1)
	w.resultCh[requestID] = resultCh

	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		delete(w.resultCh, requestID)
		w.mu.Unlock()
		return nil, fmt.Errorf("failed to marshal payload: %v", err)
	}

	cmd := Command{
		Type:      cmdType,
		RequestID: requestID,
		Payload:   payloadBytes,
	}

	cmdBytes, err := json.Marshal(cmd)
	if err != nil {
		delete(w.resultCh, requestID)
		w.mu.Unlock()
		return nil, fmt.Errorf("failed to marshal command: %v", err)
	}

	w.mu.Unlock()

	// Submit command to Raft cluster
	_, remoteErr := client.NewCommand(cmdBytes)
	if remoteErr.Type != remote.ErrorTypeNone {
		w.mu.Lock()
		delete(w.resultCh, requestID)
		w.mu.Unlock()
		return nil, fmt.Errorf("command submission failed: %v", remoteErr.Error())
	}

	fmt.Printf("Submitting command: %s\n", cmdBytes)

	select {
	case result := <-resultCh:
		w.mu.Lock()
		delete(w.resultCh, requestID)
		w.mu.Unlock()
		return result, nil
	case <-time.After(10 * time.Second):
		w.mu.Lock()
		delete(w.resultCh, requestID)
		w.mu.Unlock()
		return nil, errors.New("timed out waiting for command to be applied")
	}

}

func (w *Worker) applyService(spec ServiceSpec) bool {
	w.mu.Lock()
	currentRunning := w.serviceStatus.svcStatus[spec.Name]
	if currentRunning && w.serviceStatus.replicas[spec.Name] == spec.Replicas {
		w.mu.Unlock()
		log.Printf("[svc:%s] already running, skip", spec.Name)
		return true
	}
	w.mu.Unlock()

	ctx := context.Background()
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		log.Printf("docker client init error: %v", err)
		return false
	}

	// pull image if not exist
	if err := PullImage(ctx, cli, spec.Image); err != nil {
		log.Printf("pull image error: %v", err)
		return false
	}

	// delete old containers
	if currentRunning {
		for _, cid := range w.serviceStatus.containers[spec.Name] {
			_ = StopContainer(ctx, cli, cid)
			_ = RemoveContainer(ctx, cli, cid)
		}
	}

	// create replicas
	newIDs := make([]string, 0, spec.Replicas)
	for i := 0; i < spec.Replicas; i++ {
		labels := map[string]string{"service": spec.Name, "version": spec.Version}
		cid, err := CreateContainer(ctx, cli, spec.Image, labels)
		if err != nil {
			log.Printf("create container error: %v", err)
			continue
		}
		if err := StartContainer(ctx, cli, cid); err != nil {
			log.Printf("start container error: %v", err)
			_ = RemoveContainer(ctx, cli, cid)
			continue
		}
		newIDs = append(newIDs, cid)
	}

	if len(newIDs) != spec.Replicas {
		log.Printf("[svc:%s] only %d/%d replicas up", spec.Name, len(newIDs), spec.Replicas)
	}

	// record status
	w.mu.Lock()
	if w.serviceStatus.containers == nil {
		w.serviceStatus.containers = make(map[string][]string)
		w.serviceStatus.replicas = make(map[string]int)
	}
	w.serviceStatus.svcStatus[spec.Name] = true
	w.serviceStatus.replicas[spec.Name] = spec.Replicas
	w.serviceStatus.containers[spec.Name] = newIDs
	w.mu.Unlock()

	log.Printf("[svc:%s] applied (%d replicas)", spec.Name, len(newIDs))
	return true
}

// applyDeployment creates (or updates) every service contained in a deployment
// and records the mapping deployment to services.
func (w *Worker) applyDeployment(spec DeploymentSpec) bool {
	success := true
	serviceNames := make([]string, 0, len(spec.Services))

	for _, svc := range spec.Services {
		if ok := w.applyService(svc); !ok {
			success = false
		}
		serviceNames = append(serviceNames, svc.Name)
	}

	// record deployment status
	w.mu.Lock()
	if w.serviceStatus.deployStatus == nil {
		w.serviceStatus.deployStatus = make(map[string]bool)
	}
	if w.serviceStatus.deploymentServices == nil {
		w.serviceStatus.deploymentServices = make(map[string][]string)
	}
	w.serviceStatus.deployStatus[spec.Name] = success
	w.serviceStatus.deploymentServices[spec.Name] = serviceNames
	w.mu.Unlock()

	if success {
		log.Printf("[deploy:%s] applied with %d services", spec.Name, len(spec.Services))
	} else {
		log.Printf("[deploy:%s] applied with errors", spec.Name)
	}
	return success
}

// deleteService stops and removes all containers that belong to a service
// and clears its records from ServiceStatus.
func (w *Worker) deleteService(name string) bool {
	w.mu.Lock()
	ids, exist := w.serviceStatus.containers[name]
	if !exist {
		w.mu.Unlock()
		log.Printf("[svc:%s] not found, nothing to delete", name)
		return false
	}
	w.mu.Unlock()

	ctx := context.Background()
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		log.Printf("docker client init error: %v", err)
		return false
	}

	// stop + remove each replica container
	for _, cid := range ids {
		_ = StopContainer(ctx, cli, cid)
		_ = RemoveContainer(ctx, cli, cid)
	}

	if len(ids) > 0 {
		if inspect, err := InspectContainer(ctx, cli, ids[0]); err == nil {
			_ = RemoveImage(ctx, cli, inspect.Config.Image)
		}
	}

	// clear status maps
	w.mu.Lock()
	delete(w.serviceStatus.svcStatus, name)
	delete(w.serviceStatus.replicas, name)
	delete(w.serviceStatus.containers, name)
	w.mu.Unlock()

	log.Printf("[svc:%s] deleted (%d containers removed)", name, len(ids))
	return true
}

// deleteDeployment stops and removes all containers that belong to a deployment
func (w *Worker) deleteDeployment(name string) bool {
	w.mu.Lock()
	svcList, ok := w.serviceStatus.deploymentServices[name]
	if !ok {
		w.mu.Unlock()
		log.Printf("[deploy:%s] not found, nothing to delete", name)
		return false
	}
	w.mu.Unlock()

	allOK := true
	for _, svc := range svcList {
		if ok := w.deleteService(svc); !ok {
			allOK = false
		}
	}

	w.mu.Lock()

	delete(w.serviceStatus.deployStatus, name)
	delete(w.serviceStatus.deploymentServices, name)

	if allOK {
		log.Printf("[deploy:%s] deleted (%d services removed)", name, len(svcList))
	} else {
		log.Printf("[deploy:%s] deleted with errors", name)
	}
	return allOK
}

// getServiceLogs retrieves logs for a specific service
func (w *Worker) getServiceLogs(name string) (string, error) {
	w.mu.Lock()
	ids, ok := w.serviceStatus.containers[name]
	w.mu.Unlock()
	if !ok {
		return "", fmt.Errorf("service %s not found", name)
	}

	ctx := context.Background()
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return "", fmt.Errorf("docker client init error: %v", err)
	}
	defer cli.Close()

	var sb strings.Builder
	for i, cid := range ids {
		logs, err := LogContainer(ctx, cli, cid)
		if err != nil {
			return "", fmt.Errorf("failed to get logs for container %s: %v", cid, err)
		}
		sb.WriteString(fmt.Sprintf("Container %d (%s):\n%s\n", i+1, cid, logs))
		sb.WriteString(logs)
		sb.WriteString("\n\n")
	}
	return sb.String(), nil
}

// getDeploymentLogs retrieves logs for all services in a deployment
func (w *Worker) getDeploymentLogs(name string) (string, error) {
	w.mu.Lock()
	svcList, ok := w.serviceStatus.deploymentServices[name]
	w.mu.Unlock()
	if !ok {
		return "", fmt.Errorf("deployment %s not found", name)
	}

	var sb strings.Builder
	for _, svc := range svcList {
		logs, err := w.getServiceLogs(svc)
		if err != nil {
			return "", fmt.Errorf("failed to get logs for service %s: %v", svc, err)
		}
		sb.WriteString(fmt.Sprintf("Service %s:\n%s\n", svc, logs))
	}
	return sb.String(), nil
}

// applyCommand applies a command to the local state machine
func (w *Worker) applyCommand(cmd Command) interface{} {
	switch cmd.Type {
	case CmdSvcApply:
		// Apply service
		var spec ServiceSpec
		if err := json.Unmarshal(cmd.Payload, &spec); err != nil {
			log.Printf("[apply command] Error unmarshaling service spec: %v", err)
			return false
		}
		return w.applyService(spec)
	case CmdDeployApply:
		// Apply deployment
		var spec DeploymentSpec
		if err := json.Unmarshal(cmd.Payload, &spec); err != nil {
			log.Printf("[apply command] invalid deployment spec: %v", err)
			return false
		}
		return w.applyDeployment(spec)
	case CmdSvcDelete:
		// Delete service
		var req DeleteRequest
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			log.Printf("[apply command] Error unmarshaling delete request: %v", err)
			return false
		}
		return w.deleteService(req.Name)
	case CmdDeployDelete:
		// Delete deployment
		var req DeleteRequest
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			log.Printf("[apply command] Error unmarshaling delete request: %v", err)
			return false
		}
		return w.deleteDeployment(req.Name)
	case CmdSvcGet:
		// Get service
		var req struct {
			Name string `json:"name"`
		}
		_ = json.Unmarshal(cmd.Payload, &req)

		w.mu.Lock()
		defer w.mu.Unlock()

		// convert internal state to ServiceResponse
		makeResp := func(svc string) ServiceResponse {
			return ServiceResponse{
				Name:       svc,
				Image:      "",
				Replicas:   w.serviceStatus.replicas[svc],
				Env:        map[string]string{},
				Version:    "",
				Status:     map[bool]string{true: "Running", false: "Stopped"}[w.serviceStatus.svcStatus[svc]],
				Containers: w.serviceStatus.containers[svc],
			}
		}

		if req.Name != "" {
			// single-service query
			if _, ok := w.serviceStatus.svcStatus[req.Name]; !ok {
				return fmt.Errorf("service %s not found", req.Name)
			}
			return makeResp(req.Name)
		}

		// list all services
		var res []ServiceResponse
		for svc := range w.serviceStatus.svcStatus {
			res = append(res, makeResp(svc))
		}
		return res

	case CmdDeployGet:
		// Get deployment
		var req struct {
			Name string `json:"name"`
		}
		_ = json.Unmarshal(cmd.Payload, &req)
		buildResp := func(dep string) DeploymentResponse {
			var services []ServiceResponse
			for _, svc := range w.serviceStatus.deploymentServices[dep] {
				sr := ServiceResponse{
					Name:       svc,
					Image:      "",
					Replicas:   w.serviceStatus.replicas[svc],
					Env:        map[string]string{},
					Version:    "",
					Status:     map[bool]string{true: "Running", false: "Stopped"}[w.serviceStatus.svcStatus[svc]],
					Containers: w.serviceStatus.containers[svc],
				}
				services = append(services, sr)
			}
			return DeploymentResponse{
				Name:     dep,
				Services: services,
				Version:  "",
				Status:   map[bool]string{true: "Running", false: "Stopped"}[w.serviceStatus.deployStatus[dep]],
			}
		}

		w.mu.Lock()
		defer w.mu.Unlock()

		if req.Name != "" {
			if _, ok := w.serviceStatus.deploymentServices[req.Name]; !ok {
				return fmt.Errorf("deployment %s not found", req.Name)
			}
			return buildResp(req.Name)
		}

		// list all deployments
		var res []DeploymentResponse
		for dep := range w.serviceStatus.deploymentServices {
			res = append(res, buildResp(dep))
		}
		return res

	case CmdSvcLog:
		// Get service logs
		var req struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(cmd.Payload, &req); err != nil || req.Name == "" {
			return fmt.Errorf("invalid service log request: %v", err)
		}
		logs, err := w.getServiceLogs(req.Name)
		if err != nil {
			return fmt.Errorf("failed to get logs for service %s: %v", req.Name, err)
		}
		return LogsResponse{Name: req.Name, Logs: logs}

	case CmdDeployLog:
		// Get deployment logs
		var req struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(cmd.Payload, &req); err != nil || req.Name == "" {
			return fmt.Errorf("invalid deployment log request: %v", err)
		}
		logs, err := w.getDeploymentLogs(req.Name)
		if err != nil {
			return fmt.Errorf("failed to get logs for deployment %s: %v", req.Name, err)
		}
		return LogsResponse{Name: req.Name, Logs: logs}
	default:
		return false
	}
}

// processAppliedCommand processes the command after it has been applied by Raft
func (w *Worker) processAppliedCommand(cmdBytes []byte) {
	var cmd Command
	if err := json.Unmarshal(cmdBytes, &cmd); err != nil {
		log.Printf("Error unmarshaling command: %v", err)
		return
	}

	// result can be bool or getSvc, getDeploy, getSvcLog, getDeployLog
	result := w.applyCommand(cmd)

	w.mu.Lock()
	cmdKey := cmd.RequestID
	if resultCh, exists := w.resultCh[cmdKey]; exists {
		resultCh <- result
		delete(w.resultCh, cmdKey)
	}
	w.mu.Unlock()
}
