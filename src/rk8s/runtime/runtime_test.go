package runtime

import (
	"context"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/client"
	"strings"
	"testing"
	"time"
)

// TestU2_DockerWorkflow tests the complete Docker container workflow
func TestU2_DockerWorkflow(t *testing.T) {
	ctx := context.Background()

	// Initialize Docker client
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		t.Fatalf("Failed to create Docker client: %v", err)
	}
	defer cli.Close()

	image := "nginx:alpine"

	// Test PullImage
	t.Run("PullImage", func(t *testing.T) {
		err = PullImage(ctx, cli, image)
		if err != nil {
			t.Fatalf("Failed to pull image: %v", err)
		}
	})

	var containerID string

	// Test CreateContainer
	t.Run("CreateContainer", func(t *testing.T) {
		containerID, err = CreateContainer(ctx, cli, image, nil)
		if err != nil {
			t.Fatalf("Failed to create container: %v", err)
		}
		if containerID == "" {
			t.Fatal("Container ID should not be empty")
		}
	})

	// Clean up at the end
	defer func() {
		// Stop and remove the container if it exists
		if containerID != "" {
			_ = cli.ContainerStop(ctx, containerID, container.StopOptions{})
			_ = RemoveContainer(ctx, cli, containerID)
		}
	}()

	// Test StartContainer
	t.Run("StartContainer", func(t *testing.T) {
		err = StartContainer(ctx, cli, containerID)
		if err != nil {
			t.Fatalf("Failed to start container: %v", err)
		}

		// Verify the container is running
		time.Sleep(2 * time.Second) // Give container time to start
		inspect, err := cli.ContainerInspect(ctx, containerID)
		if err != nil {
			t.Fatalf("Failed to inspect container: %v", err)
		}
		if !inspect.State.Running {
			t.Fatal("Container should be running")
		}
	})

	// Test ListContainers
	t.Run("ListContainers", func(t *testing.T) {
		containers, err := ListContainers(ctx, cli)
		if err != nil {
			t.Fatalf("Failed to list containers: %v", err)
		}

		found := false
		for _, container := range containers {
			if container.ID == containerID || strings.HasPrefix(containerID, container.ID) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("Container %s not found in running containers list", containerID)
		}
	})

	// Test InspectContainer
	t.Run("InspectContainer", func(t *testing.T) {
		inspect, err := InspectContainer(ctx, cli, containerID)
		if err != nil {
			t.Fatalf("Failed to inspect container: %v", err)
		}
		if inspect.ID == "" {
			t.Fatal("Inspect result should not be empty")
		}
	})

	time.Sleep(3 * time.Second)

	// Test LogContainer
	t.Run("LogContainer", func(t *testing.T) {
		logs, err := LogContainer(ctx, cli, containerID)
		if err != nil {
			t.Fatalf("Failed to get container logs: %v", err)
		}
		if logs == "" {
			t.Fatal("Container logs should not be empty")
		}
	})

	// Test RemoveContainer
	t.Run("RemoveContainer", func(t *testing.T) {
		err = RemoveContainer(ctx, cli, containerID)
		if err != nil {
			t.Fatalf("Failed to remove container: %v", err)
		}

		// Verify container is removed
		_, err = cli.ContainerInspect(ctx, containerID)
		if err == nil {
			t.Fatal("Container should be removed")
		}
	})
}

// TestU2_StartContainer tests starting a container
func TestU2_StartContainer(t *testing.T) {
	ctx := context.Background()
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		t.Fatalf("Failed to create Docker client: %v", err)
	}
	defer cli.Close()

	image := "nginx:alpine"
	err = PullImage(ctx, cli, image)
	if err != nil {
		t.Fatalf("Failed to pull image: %v", err)
	}

	containerID, err := CreateContainer(ctx, cli, image, nil)
	if err != nil {
		t.Fatalf("Failed to create container: %v", err)
	}

	defer func() {
		_ = cli.ContainerStop(ctx, containerID, container.StopOptions{})
		_ = RemoveContainer(ctx, cli, containerID)
	}()

	err = StartContainer(ctx, cli, containerID)
	if err != nil {
		t.Fatalf("Failed to start container: %v", err)
	}

	// Verify the container is running
	time.Sleep(1 * time.Second)
	inspect, err := cli.ContainerInspect(ctx, containerID)
	if err != nil {
		t.Fatalf("Failed to inspect container: %v", err)
	}

	if !inspect.State.Running {
		t.Fatal("Container should be running")
	}
}

// TestU2_LogContainer tests getting logs from a container
func TestU2_LogContainer(t *testing.T) {
	ctx := context.Background()
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		t.Fatalf("Failed to create Docker client: %v", err)
	}
	defer cli.Close()

	image := "nginx:alpine"
	err = PullImage(ctx, cli, image)
	if err != nil {
		t.Fatalf("Failed to pull image: %v", err)
	}

	containerID, err := CreateContainer(ctx, cli, image, nil)
	if err != nil {
		t.Fatalf("Failed to create container: %v", err)
	}

	defer func() {
		_ = cli.ContainerStop(ctx, containerID, container.StopOptions{})
		_ = RemoveContainer(ctx, cli, containerID)
	}()

	err = StartContainer(ctx, cli, containerID)
	if err != nil {
		t.Fatalf("Failed to start container: %v", err)
	}

	// Wait for the container to generate some logs
	time.Sleep(2 * time.Second)

	logs, err := LogContainer(ctx, cli, containerID)
	if err != nil {
		t.Fatalf("Failed to get container logs: %v", err)
	}

	if !strings.Contains(logs, "nginx") {
		t.Log("Log content:", logs)
		t.Fatal("Container logs should contain nginx information")
	}
}
