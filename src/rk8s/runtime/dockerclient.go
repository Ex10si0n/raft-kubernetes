package runtime

import (
	"bytes"
	"context"
	"github.com/docker/docker/api/types"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/client"
	"io"
	"log"
)

// PullImage pulls a Docker image from a registry.
func PullImage(ctx context.Context, cli *client.Client, image string) error {
	reader, err := cli.ImagePull(ctx, image, types.ImagePullOptions{})
	if err != nil {
		return err
	}
	defer func(reader io.ReadCloser) {
		err := reader.Close()
		if err != nil {
			log.Println("[Pull] Error closing reader:", err)
		}
	}(reader)

	// Read the output stream
	io.Copy(io.Discard, reader)
	log.Println("[Pull]", image)
	return nil
}

// CreateContainer creates a Docker container from an image.
func CreateContainer(ctx context.Context, cli *client.Client, image string, labels map[string]string) (string, error) {
	resp, err := cli.ContainerCreate(ctx, &container.Config{
		Image:  image,
		Labels: labels,
	}, nil, nil, nil, "")
	if err != nil {
		return "", err
	}
	return resp.ID, nil
}

// StartContainer starts a Docker container by ID.
func StartContainer(ctx context.Context, cli *client.Client, containerID string) error {
	err := cli.ContainerStart(ctx, containerID, container.StartOptions{})
	if err != nil {
		return err
	}
	log.Println("[Start]", containerID)
	return nil
}

// ListContainers returns only containers that are currently running.
// Pass `runningOnly = false` if you want *all* containers instead.
func ListContainers(ctx context.Context, cli *client.Client) ([]types.Container, error) {
	opts := container.ListOptions{}
	f := filters.NewArgs()
	f.Add("status", "running")
	opts.Filters = f

	return cli.ContainerList(ctx, opts)
}

// RemoveContainer removes a Docker container by ID.
func RemoveContainer(ctx context.Context, cli *client.Client, containerID string) error {
	err := cli.ContainerRemove(ctx, containerID, container.RemoveOptions{
		Force:         true,
		RemoveVolumes: true,
	})
	if err != nil {
		return err
	}
	log.Println("[Remove]", containerID)
	return nil
}

// RemoveImage removes a Docker image by ID or name.
func RemoveImage(ctx context.Context, cli *client.Client, imageID string) error {
	// ImageRemove returns (deletedItems []types.ImageDeleteResponseItem, err error)
	_, err := cli.ImageRemove(ctx, imageID, types.ImageRemoveOptions{
		Force:         true,
		PruneChildren: true,
	})
	if err != nil {
		return err
	}
	log.Println("[Remove]", imageID)
	return nil
}

// StopContainer stops a Docker container by ID.
func StopContainer(ctx context.Context, cli *client.Client, containerID string) error {
	seconds := 10
	opts := container.StopOptions{Timeout: &seconds}

	if err := cli.ContainerStop(ctx, containerID, opts); err != nil {
		return err
	}
	log.Println("[Stop]", containerID)
	return nil
}

// InspectContainer returns detailed information about a container.
func InspectContainer(ctx context.Context, cli *client.Client, containerID string) (types.ContainerJSON, error) {
	inspect, err := cli.ContainerInspect(ctx, containerID)
	if err != nil {
		return types.ContainerJSON{}, err
	}
	return inspect, nil
}

// LogContainer returns the logs of a container as a string.
func LogContainer(ctx context.Context, cli *client.Client, containerID string) (string, error) {
	options := container.LogsOptions{
		ShowStdout: true,
		ShowStderr: true,
		Follow:     false,
		Timestamps: true,
		Tail:       "all",
	}

	reader, err := cli.ContainerLogs(ctx, containerID, options)
	if err != nil {
		return "", err
	}
	defer func(reader io.ReadCloser) {
		err := reader.Close()
		if err != nil {
			log.Println("[Log] Error closing reader:", err)
		}
	}(reader)

	var buf bytes.Buffer
	_, err = io.Copy(&buf, reader)
	if err != nil {
		return "", err
	}

	return buf.String(), nil
}
