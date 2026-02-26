// api.go implementation handles the service and deployment API requests
// sent from the controller, the rkctl CLI, or the web UI.
package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/client"
	"log"
	"net/http"
	"strings"
)

// handleHealth answers a liveness / readiness probe.
func (w *Worker) handleHealth(rw http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(rw, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	role := w.raftNode.GetRole() // "leader", "follower", or "candidate"

	resp := HealthResponse{
		ID:     w.id,
		Role:   role,
		Leader: role == "leader",
		Active: w.active,
	}

	rw.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(rw).Encode(resp)
}

// handleSvcApply handles service apply requests
func (w *Worker) handleSvcApply(rw http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(rw, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var svc ServiceSpec
	if err := json.NewDecoder(r.Body).Decode(&svc); err != nil {
		http.Error(rw, fmt.Sprintf("Invalid request: %v", err), http.StatusBadRequest)
		return
	}

	result, err := w.submitCommand(CmdSvcApply, svc)
	if err != nil {
		http.Error(rw, err.Error(), http.StatusInternalServerError)
		return
	}

	rw.Header().Set("Content-Type", "application/json")
	json.NewEncoder(rw).Encode(result)
}

// handleSvcDelete handles service delete requests
func (w *Worker) handleSvcDelete(rw http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(rw, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req DeleteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(rw, fmt.Sprintf("Invalid request: %v", err), http.StatusBadRequest)
		return
	}

	req.Type = "service"

	result, err := w.submitCommand(CmdSvcDelete, req)
	if err != nil {
		http.Error(rw, err.Error(), http.StatusInternalServerError)
		return
	}

	rw.Header().Set("Content-Type", "application/json")
	json.NewEncoder(rw).Encode(result)
}

// handleGetSvc handles service get requests
func (w *Worker) handleGetSvc(rw http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(rw, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	name := r.URL.Query().Get("name")

	// Initialize Docker client
	ctx := context.Background()
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		http.Error(rw, fmt.Sprintf("Failed to create Docker client: %v", err), http.StatusInternalServerError)
		return
	}
	defer cli.Close()

	if name != "" {
		f := filters.NewArgs()
		f.Add("label", "service="+name)
		containers, err := cli.ContainerList(ctx, container.ListOptions{All: true, Filters: f})
		if err != nil {
			http.Error(rw, fmt.Sprintf("Failed to list containers: %v", err), http.StatusInternalServerError)
			return
		}

		if len(containers) == 0 {
			http.Error(rw, fmt.Sprintf("Service %s not found", name), http.StatusNotFound)
			return
		}

		container := containers[0]
		inspect, err := cli.ContainerInspect(ctx, container.ID)
		if err != nil {
			http.Error(rw, fmt.Sprintf("Failed to inspect container: %v", err), http.StatusInternalServerError)
			return
		}

		version := inspect.Config.Labels["version"]
		env := make(map[string]string)
		for _, envStr := range inspect.Config.Env {
			parts := strings.SplitN(envStr, "=", 2)
			if len(parts) == 2 {
				env[parts[0]] = parts[1]
			}
		}

		// Create response
		containerIDs := make([]string, len(containers))
		for i, c := range containers {
			containerIDs[i] = c.ID
		}

		svc := ServiceResponse{
			Name:       name,
			Image:      container.Image,
			Replicas:   len(containers),
			Env:        env,
			Version:    version,
			Status:     "Running",
			Containers: containerIDs,
		}

		rw.Header().Set("Content-Type", "application/json")
		json.NewEncoder(rw).Encode(svc)
	} else {
		// Get all services
		w.mu.Lock()
		serviceNames := []string{}
		if w.serviceStatus != nil && w.serviceStatus.svcStatus != nil {
			for name := range w.serviceStatus.svcStatus {
				serviceNames = append(serviceNames, name)
			}
		}
		w.mu.Unlock()

		services := []ServiceResponse{}
		for _, name := range serviceNames {
			f := filters.NewArgs()
			f.Add("label", "service="+name)
			containers, err := cli.ContainerList(ctx, container.ListOptions{All: true, Filters: f})
			if err != nil {
				continue
			}

			if len(containers) == 0 {
				continue
			}

			container := containers[0]
			inspect, err := cli.ContainerInspect(ctx, container.ID)
			if err != nil {
				continue
			}

			version := inspect.Config.Labels["version"]
			env := make(map[string]string)
			for _, envStr := range inspect.Config.Env {
				parts := strings.SplitN(envStr, "=", 2)
				if len(parts) == 2 {
					env[parts[0]] = parts[1]
				}
			}

			// Create response
			containerIDs := make([]string, len(containers))
			for i, c := range containers {
				containerIDs[i] = c.ID
			}

			services = append(services, ServiceResponse{
				Name:       name,
				Image:      container.Image,
				Replicas:   len(containers),
				Env:        env,
				Version:    version,
				Status:     "Running",
				Containers: containerIDs,
			})
		}

		rw.Header().Set("Content-Type", "application/json")
		json.NewEncoder(rw).Encode(services)
	}
}

// handleLogSvc handles service logs requests
func (w *Worker) handleLogSvc(rw http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(rw, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	name := r.URL.Query().Get("name")
	if name == "" {
		http.Error(rw, "Service name is required", http.StatusBadRequest)
		return
	}

	// Initialize Docker client
	ctx := context.Background()
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		http.Error(rw, fmt.Sprintf("Failed to create Docker client: %v", err), http.StatusInternalServerError)
		return
	}
	defer cli.Close()

	f := filters.NewArgs()
	f.Add("label", "service="+name)
	containers, err := cli.ContainerList(ctx, container.ListOptions{All: true, Filters: f})
	if err != nil {
		http.Error(rw, fmt.Sprintf("Failed to list containers: %v", err), http.StatusInternalServerError)
		return
	}

	if len(containers) == 0 {
		http.Error(rw, fmt.Sprintf("Service %s not found", name), http.StatusNotFound)
		return
	}

	var combinedLogs strings.Builder

	for i, container := range containers {
		logs, err := LogContainer(ctx, cli, container.ID)
		if err != nil {
			log.Printf("Failed to get logs for container %s: %v", container.ID, err)
			continue
		}

		combinedLogs.WriteString(fmt.Sprintf("=== Container %d (%s) ===\n", i+1, container.ID[:12]))
		combinedLogs.WriteString(logs)
		combinedLogs.WriteString("\n\n")
	}

	response := LogsResponse{
		Name: name,
		Logs: combinedLogs.String(),
	}

	rw.Header().Set("Content-Type", "application/json")
	json.NewEncoder(rw).Encode(response)
}

// handleDeployApply handles deployment apply requests
func (w *Worker) handleDeployApply(rw http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(rw, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var deploy DeploymentSpec
	if err := json.NewDecoder(r.Body).Decode(&deploy); err != nil {
		http.Error(rw, fmt.Sprintf("Invalid request: %v", err), http.StatusBadRequest)
		return
	}

	result, err := w.submitCommand(CmdDeployApply, deploy)
	if err != nil {
		http.Error(rw, err.Error(), http.StatusInternalServerError)
		return
	}

	rw.Header().Set("Content-Type", "application/json")
	json.NewEncoder(rw).Encode(result)
}

// handleDeployDelete handles deployment delete requests
func (w *Worker) handleDeployDelete(rw http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(rw, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req DeleteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(rw, fmt.Sprintf("Invalid request: %v", err), http.StatusBadRequest)
		return
	}

	req.Type = "deployment"

	result, err := w.submitCommand(CmdDeployDelete, req)
	if err != nil {
		http.Error(rw, err.Error(), http.StatusInternalServerError)
		return
	}

	rw.Header().Set("Content-Type", "application/json")
	json.NewEncoder(rw).Encode(result)
}

// handleGetDeploy handles deployment get requests
func (w *Worker) handleGetDeploy(rw http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(rw, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	w.mu.Lock()
	deploymentNames := []string{}
	if w.serviceStatus != nil && w.serviceStatus.deployStatus != nil {
		for name := range w.serviceStatus.deployStatus {
			deploymentNames = append(deploymentNames, name)
		}
	}
	w.mu.Unlock()

	name := r.URL.Query().Get("name")

	if name != "" {
		found := false
		for _, depName := range deploymentNames {
			if depName == name {
				found = true
				break
			}
		}

		if !found {
			http.Error(rw, fmt.Sprintf("Deployment %s not found", name), http.StatusNotFound)
			return
		}

		deploy := DeploymentResponse{
			Name:     name,
			Services: []ServiceResponse{},
			Version:  "unknown",
			Status:   "Running",
		}

		rw.Header().Set("Content-Type", "application/json")
		json.NewEncoder(rw).Encode(deploy)
	} else {
		deployments := []DeploymentResponse{}

		for _, name := range deploymentNames {
			deployments = append(deployments, DeploymentResponse{
				Name:     name,
				Services: []ServiceResponse{},
				Version:  "unknown",
				Status:   "Running",
			})
		}

		rw.Header().Set("Content-Type", "application/json")
		json.NewEncoder(rw).Encode(deployments)
	}
}

// handleLogDeploy handles deployment logs requests
func (w *Worker) handleLogDeploy(rw http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(rw, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	name := r.URL.Query().Get("name")
	if name == "" {
		http.Error(rw, "Deployment name is required", http.StatusBadRequest)
		return
	}

	w.mu.Lock()
	exists := false
	if w.serviceStatus != nil && w.serviceStatus.deployStatus != nil {
		exists = w.serviceStatus.deployStatus[name]
	}
	w.mu.Unlock()

	if !exists {
		http.Error(rw, fmt.Sprintf("Deployment %s not found", name), http.StatusNotFound)
		return
	}

	response := LogsResponse{
		Name: name,
		Logs: fmt.Sprintf("Logs for deployment %s\n(In a real implementation, this would show logs for all services in the deployment)", name),
	}

	rw.Header().Set("Content-Type", "application/json")
	json.NewEncoder(rw).Encode(response)
}
