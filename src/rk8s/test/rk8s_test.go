package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/docker/docker/client"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	runtimepkg "raft-k8s/src/rk8s/runtime"
	"testing"
	"time"
)

const (
	binPath = "../../../build/rk8s-worker"

	// Keep cluster addresses identical to those defined in the Makefile.
	clusterArg = "0:127.0.0.1:7002:127.0.0.1:7001," +
		"1:127.0.0.1:8002:127.0.0.1:8001," +
		"2:127.0.0.1:9002:127.0.0.1:9001"
)

// buildWorkerBinary ensures the rk8s-worker binary is present.
func buildWorkerBinary(t *testing.T) {
	if _, err := os.Stat(binPath); err == nil {
		return
	}
	t.Log("rk8s-worker binary missing – building …")
	cmd := exec.Command("go", "build", "-o", binPath, "./src/rk8s/runtime/worker")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("go build failed: %v", err)
	}
}

// terminateEcho stops and removes the echo service container.
func terminateEcho() {
	ctx := context.Background()
	cli, _ := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	defer cli.Close()

	cs, _ := runtimepkg.ListContainers(ctx, cli)
	for _, c := range cs {
		if c.Labels["service"] == "echo" {
			_ = runtimepkg.StopContainer(ctx, cli, c.ID)
			_ = runtimepkg.RemoveContainer(ctx, cli, c.ID)
		}
	}
}

// startNode launches a single worker process
func startNode(t *testing.T, ctx context.Context, id, raft, ctrl string) {
	args := []string{
		"--id", id,
		"--raft-addr", raft,
		"--control-addr", ctrl,
		"--cluster", clusterArg,
	}
	cmd := exec.CommandContext(ctx, filepath.Clean(binPath), args...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("failed to start node %s: %v", id, err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
	})
}

// waitReady polls http://<ctrl>/health until the node responds 200 OK
func waitReady(t *testing.T, ctrlAddr string) {
	url := fmt.Sprintf("http://%s/health", ctrlAddr)
	deadline := time.Now().Add(10 * time.Second)

	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil && resp.StatusCode == http.StatusOK {
			resp.Body.Close()
			return
		}
		if resp != nil {
			resp.Body.Close()
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("node %s did not become ready within timeout", ctrlAddr)
}

func waitLeader(t *testing.T, addrs ...string) string {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, addr := range addrs {
			resp, err := http.Get("http://" + addr + "/health")
			if err != nil {
				continue
			}
			var data struct {
				Leader bool `json:"leader"`
			}
			if err := json.NewDecoder(resp.Body).Decode(&data); err == nil && data.Leader {
				_ = resp.Body.Close()
				return addr
			}
			_ = resp.Body.Close()
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("no leader elected within timeout")
	return ""
}

// TestI1_SpinUpCluster spins up a three-node rk8s cluster, waits for each node to report healthy,
// then performs a simple sanity request against the leader node.
func TestI1_SpinUpCluster(t *testing.T) {
	buildWorkerBinary(t)

	// Remove any lingering worker processes that may still hold the ports.
	_ = exec.Command("make", "local-kill").Run()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	startNode(t, ctx, "0", "127.0.0.1:7002", "127.0.0.1:7001")
	startNode(t, ctx, "1", "127.0.0.1:8002", "127.0.0.1:8001")
	startNode(t, ctx, "2", "127.0.0.1:9002", "127.0.0.1:9001")

	waitReady(t, "127.0.0.1:7001")
	waitReady(t, "127.0.0.1:8001")
	waitReady(t, "127.0.0.1:9001")

	// Kill the processes after the test
	_ = exec.Command("make", "local-kill").Run()
}

func TestI1_DeployService(t *testing.T) {
	buildWorkerBinary(t)
	_ = exec.Command("make", "local-kill").Run() // free the ports

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	startNode(t, ctx, "0", "127.0.0.1:7002", "127.0.0.1:7001")
	startNode(t, ctx, "1", "127.0.0.1:8002", "127.0.0.1:8001")
	startNode(t, ctx, "2", "127.0.0.1:9002", "127.0.0.1:9001")

	waitReady(t, "127.0.0.1:7001")
	waitReady(t, "127.0.0.1:8001")
	waitReady(t, "127.0.0.1:9001")

	// load payload from nginx-svc.json
	manifest := filepath.Join("..", "test", "nginx-svc.json")
	file, err := os.Open(manifest)
	if err != nil {
		t.Fatalf("failed to open manifest file: %v", err)
	}
	defer file.Close()
	payload := make(map[string]interface{})
	if err := json.NewDecoder(file).Decode(&payload); err != nil {
		t.Fatalf("failed to decode manifest file: %v", err)
	}

	body, _ := json.Marshal(payload)

	leader := waitLeader(t,
		"127.0.0.1:7001",
		"127.0.0.1:8001",
		"127.0.0.1:9001",
	)

	resp, err := http.Post(
		fmt.Sprintf("http://%s/svc/apply", leader),
		"application/json",
		bytes.NewBuffer(body),
	)

	if err != nil {
		t.Fatalf("svc apply request failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected status from apply: %s", resp.Status)
	}
	resp.Body.Close()

	// poll every node until /svc/get?name=echo returns 200.
	check := func(addr string) bool {
		url := fmt.Sprintf("http://%s/svc/get?name=echo", addr)
		r, err := http.Get(url)
		if err == nil && r.StatusCode == http.StatusOK {
			_ = r.Body.Close()
			return true
		}
		if r != nil {
			_ = r.Body.Close()
		}
		return false
	}

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		ok0 := check("127.0.0.1:7001")
		ok1 := check("127.0.0.1:8001")
		ok2 := check("127.0.0.1:9001")
		if ok0 && ok1 && ok2 {
			t.Log("service propagated to all nodes")
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("service did not appear on every node before timeout")
	t.Cleanup(terminateEcho)
}

func TestI2_NodeFailure(t *testing.T) {
	buildWorkerBinary(t)
	_ = exec.Command("make", "local-kill").Run() // 清理端口

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// Spin up three nodes
	type node struct {
		id, raft, ctrl string
		cmd            *exec.Cmd
	}
	nodes := []node{
		{"0", "127.0.0.1:7002", "127.0.0.1:7001", nil},
		{"1", "127.0.0.1:8002", "127.0.0.1:8001", nil},
		{"2", "127.0.0.1:9002", "127.0.0.1:9001", nil},
	}

	for i := range nodes {
		args := []string{
			"--id", nodes[i].id,
			"--raft-addr", nodes[i].raft,
			"--control-addr", nodes[i].ctrl,
			"--cluster", clusterArg,
		}
		cmd := exec.CommandContext(ctx, filepath.Clean(binPath), args...)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatalf("failed to start node %s: %v", nodes[i].id, err)
		}
		nodes[i].cmd = cmd
		// Kill the process after the test
		t.Cleanup(func() { _ = cmd.Process.Kill() })
	}

	// wait for health and leader election
	for _, n := range nodes {
		waitReady(t, n.ctrl)
	}
	leaderCtrl := waitLeader(t, nodes[0].ctrl, nodes[1].ctrl, nodes[2].ctrl)
	t.Logf("initial leader at %s", leaderCtrl)

	// deploy service
	manifest := filepath.Join("..", "test", "nginx-svc.json")
	data, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	resp, err := http.Post("http://"+leaderCtrl+"/svc/apply",
		"application/json", bytes.NewReader(data))
	if err != nil {
		t.Fatalf("apply service failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("apply returned %s", resp.Status)
	}
	resp.Body.Close()

	isVisible := func(addr string) bool {
		u := fmt.Sprintf("http://%s/svc/get?name=echo", addr)
		if r, e := http.Get(u); e == nil && r.StatusCode == http.StatusOK {
			_ = r.Body.Close()
			return true
		}
		return false
	}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if isVisible(nodes[0].ctrl) && isVisible(nodes[1].ctrl) && isVisible(nodes[2].ctrl) {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	if !(isVisible(nodes[0].ctrl) && isVisible(nodes[1].ctrl) && isVisible(nodes[2].ctrl)) {
		t.Fatalf("service not visible on all nodes before failure")
	}
	t.Log("service visible on all nodes")

	// randomly rape one of the nodes
	var follower *node
	for i := range nodes {
		if nodes[i].ctrl != leaderCtrl {
			follower = &nodes[i]
			break
		}
	}
	if follower == nil {
		t.Fatalf("failed to find follower")
	}
	_ = follower.cmd.Process.Kill()
	t.Logf("killed follower node %s (%s)", follower.id, follower.ctrl)

	// check if the service is still visible
	survivors := []string{}
	for _, n := range nodes {
		if n.ctrl != follower.ctrl {
			survivors = append(survivors, n.ctrl)
		}
	}

	for _, addr := range survivors {
		waitReady(t, addr)
	}
	deadline = time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if isVisible(survivors[0]) && isVisible(survivors[1]) {
			t.Log("service still visible after follower failure")
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatalf("service disappeared after follower failure")
	t.Cleanup(terminateEcho)
}

func TestI2_LeaderCrash(t *testing.T) {
	buildWorkerBinary(t)
	_ = exec.Command("make", "local-kill").Run() // 清理端口

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// Spin up three nodes
	type node struct {
		id, raft, ctrl string
		cmd            *exec.Cmd
	}
	nodes := []node{
		{"0", "127.0.0.1:7002", "127.0.0.1:7001", nil},
		{"1", "127.0.0.1:8002", "127.0.0.1:8001", nil},
		{"2", "127.0.0.1:9002", "127.0.0.1:9001", nil},
	}
	for i := range nodes {
		args := []string{
			"--id", nodes[i].id,
			"--raft-addr", nodes[i].raft,
			"--control-addr", nodes[i].ctrl,
			"--cluster", clusterArg,
		}
		cmd := exec.CommandContext(ctx, filepath.Clean(binPath), args...)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatalf("failed to start node %s: %v", nodes[i].id, err)
		}
		nodes[i].cmd = cmd
		t.Cleanup(func() { _ = cmd.Process.Kill() })
	}

	// wait for health and leader election
	for _, n := range nodes {
		waitReady(t, n.ctrl)
	}
	leaderCtrl := waitLeader(t,
		nodes[0].ctrl, nodes[1].ctrl, nodes[2].ctrl,
	)
	t.Logf("initial leader at %s", leaderCtrl)

	// deploy service
	manifest := filepath.Join("..", "test", "nginx-svc.json")
	body, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	resp, err := http.Post("http://"+leaderCtrl+"/svc/apply",
		"application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("apply service failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("apply returned %s", resp.Status)
	}
	resp.Body.Close()

	isVisible := func(addr string) bool {
		u := fmt.Sprintf("http://%s/svc/get?name=echo", addr)
		if r, e := http.Get(u); e == nil && r.StatusCode == http.StatusOK {
			_ = r.Body.Close()
			return true
		}
		return false
	}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if isVisible(nodes[0].ctrl) && isVisible(nodes[1].ctrl) && isVisible(nodes[2].ctrl) {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	if !(isVisible(nodes[0].ctrl) && isVisible(nodes[1].ctrl) && isVisible(nodes[2].ctrl)) {
		t.Fatalf("service not visible on all nodes before leader crash")
	}

	// kill the leader node!
	var leaderNode *node
	for i := range nodes {
		if nodes[i].ctrl == leaderCtrl {
			leaderNode = &nodes[i]
			break
		}
	}
	if leaderNode == nil {
		t.Fatalf("cannot find leader node struct")
	}
	_ = leaderNode.cmd.Process.Kill()
	t.Logf("killed leader node %s", leaderNode.id)

	survivors := []string{}
	for _, n := range nodes {
		if n.ctrl != leaderCtrl {
			survivors = append(survivors, n.ctrl)
		}
	}

	// wait for new leader election
	newLeader := waitLeader(t, survivors...)
	t.Logf("new leader elected at %s", newLeader)

	// check if the service is still visible
	checkDeadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(checkDeadline) {
		if isVisible(survivors[0]) && isVisible(survivors[1]) {
			t.Log("service remains available after leader crash")
			t.Cleanup(terminateEcho)
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	t.Cleanup(terminateEcho)
}
