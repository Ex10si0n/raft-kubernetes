package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/spf13/viper"
	"io"
	"net/http"
)

func printHTTPResponse(resp *http.Response) error {
	fmt.Printf("%s\n", resp.Status)
	body, _ := io.ReadAll(resp.Body)
	if len(body) > 0 {
		fmt.Println(string(body))
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("request failed: %s", resp.Status)
	}
	return nil
}

// ApplyConfig applies a YAML or JSON configuration file
func ApplyConfig(file string) error {
	v := viper.New()
	v.SetConfigFile(file) // works for .yaml, .json
	if err := v.ReadInConfig(); err != nil {
		return fmt.Errorf("read config: %w", err)
	}

	var raw map[string]any
	if err := v.Unmarshal(&raw); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}

	kind, ok := raw["type"].(string)
	if !ok {
		return fmt.Errorf("manifest missing 'type' field")
	}
	var endpoint string
	switch kind {
	case "service":
		endpoint = "/svc/apply"
	case "deployment":
		endpoint = "/deploy/apply"
	default:
		return fmt.Errorf("unsupported kind %q", kind)
	}

	payload, _ := json.Marshal(raw)
	url := apiAddr + endpoint

	resp, err := http.Post(url, "application/json", bytes.NewBuffer(payload))
	if err != nil {
		return fmt.Errorf("POST %s: %w", url, err)
	}
	defer resp.Body.Close()
	return printHTTPResponse(resp)
}

// DeleteResource deletes a service or deployment
func DeleteResource(kind, name string) error {
	var endpoint, rtype string
	switch kind {
	case "svc", "service":
		endpoint, rtype = "/svc/delete", "service"
	case "deploy", "deployment":
		endpoint, rtype = "/deploy/delete", "deployment"
	default:
		return fmt.Errorf("kind must be svc|deploy, got %q", kind)
	}
	body, _ := json.Marshal(map[string]string{
		"type": rtype,
		"name": name,
	})
	url := apiAddr + endpoint
	resp, err := http.Post(url, "application/json", bytes.NewBuffer(body))
	if err != nil {
		return fmt.Errorf("POST %s: %w", url, err)
	}
	defer resp.Body.Close()
	return printHTTPResponse(resp)
}

// GetResources lists services or deployments
func GetResources(kind string) error {
	var endpoint string
	switch kind {
	case "svc", "service":
		endpoint = "/svc/get"
	case "deploy", "deployment":
		endpoint = "/deploy/get"
	default:
		return fmt.Errorf("kind must be svc|deploy, got %q", kind)
	}
	url := apiAddr + endpoint
	resp, err := http.Get(url)
	if err != nil {
		return fmt.Errorf("GET %s: %w", url, err)
	}
	defer resp.Body.Close()
	return printHTTPResponse(resp)
}

// LogService fetches logs for a service
func LogService(svc string) error {
	url := fmt.Sprintf("%s/svc/logs?name=%s", apiAddr, svc)
	resp, err := http.Get(url)
	if err != nil {
		return fmt.Errorf("GET %s: %w", url, err)
	}
	defer resp.Body.Close()
	return printHTTPResponse(resp)
}
