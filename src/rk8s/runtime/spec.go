package runtime

// ServiceSpec represents the specification of a service YAML/JSON
type ServiceSpec struct {
	Type     string `json:"type"`
	Name     string `json:"name"`
	Image    string `json:"image"`
	Replicas int    `json:"replicas"`
	Port     int    `json:"port"`
	Version  string `json:"version"`
}

// DeploymentSpec represents the specification of a deployment YAML/JSON
type DeploymentSpec struct {
	Type     string        `json:"type"`
	Name     string        `json:"name"`
	Services []ServiceSpec `json:"services"`
	Version  string        `json:"version"`
}
