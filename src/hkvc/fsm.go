package hkvc

import (
	"encoding/json"
	"fmt"
	"log"
	"path"
	"raft-k8s/src/raft"
	"raft-k8s/src/remote"
	"strings"
	"time"
)

// CommandType defines the type of command to be processed by Raft
type CommandType int

const (
	CmdSet CommandType = iota
	CmdCreate
	CmdDelete
	CmdCreateDir
	CmdRead
)

// Command represents a command to be processed by Raft
type Command struct {
	Type      CommandType `json:"type"`
	Directory string      `json:"directory"`
	Key       string      `json:"key"`
	Value     string      `json:"value"`
	ClientID  string      `json:"client_id"`
	SeqNumber int         `json:"seq_number"`
}

// submitCommand submits a command to the Raft consensus system
func (p *HKVCParticipant) submitCommand(groupID int, cmd Command) (bool, error) {
	raftNode, exists := p.raftGroups[groupID]
	if !exists {
		return false, fmt.Errorf("raft group %d not found", groupID)
	}

	// Create raft client
	client := &raft.ControlInterface{}
	err := remote.CallerStubCreator(client, raftNode.GetPeerInfo().Caddr, false, false)
	if err != nil {
		return false, fmt.Errorf("failed to create raft client: %v", err)
	}

	cmdBytes, err := json.Marshal(cmd)
	if err != nil {
		return false, fmt.Errorf("failed to marshal command: %v", err)
	}

	cmdKey := fmt.Sprintf("%s-%d", cmd.ClientID, cmd.SeqNumber)
	resultCh := make(chan interface{}, 1)

	p.mu.Lock()
	p.resultCh[cmdKey] = resultCh
	p.mu.Unlock()

	// Submit command to Raft
	_, remoteErr := client.NewCommand(cmdBytes)
	if remoteErr.Error() != "" {
		p.mu.Lock()
		delete(p.resultCh, cmdKey)
		p.mu.Unlock()
		return false, fmt.Errorf("failed to submit command: %s", remoteErr.Error())
	}

	// Wait for result with timeout
	select {
	case result := <-resultCh:
		success, ok := result.(bool)
		if !ok {
			return false, fmt.Errorf("unexpected result type")
		}
		return success, nil
	case <-time.After(5 * time.Second):
		p.mu.Lock()
		delete(p.resultCh, cmdKey)
		p.mu.Unlock()
		return false, fmt.Errorf("timeout waiting for command execution")
	}
}

// applyCommand applies a command to the KV store
func (p *HKVCParticipant) applyCommand(cmd Command) bool {
	switch cmd.Type {
	case CmdSet:
		return p.kvStore.Set(cmd.Directory, cmd.Key, cmd.Value)

	case CmdCreate:
		return p.kvStore.Create(cmd.Directory, cmd.Key, cmd.Value)

	case CmdCreateDir:
		if cmd.Key == "/" {
			groupID := -1
			for g := range p.raftGroups {
				groupID = g
				break
			}
			return p.kvStore.CreateDirectory(cmd.Directory, groupID)
		}

		dirPath := path.Join(cmd.Directory, strings.TrimSuffix(cmd.Key, "/"))

		groupID, found := p.kvStore.GetDirectoryGroup(cmd.Directory)
		if !found {
			groupID = 0
		}

		return p.kvStore.CreateDirectory(dirPath, groupID)

	case CmdDelete:
		return p.kvStore.Delete(cmd.Directory, cmd.Key)

	case CmdRead:
		return true

	default:
		return false
	}
}

// processAppliedCommand processes a command that has been applied by Raft
func (p *HKVCParticipant) processAppliedCommand(cmdBytes []byte) {
	var cmd Command
	if err := json.Unmarshal(cmdBytes, &cmd); err != nil {
		log.Printf("Error unmarshaling command: %v", err)
		return
	}

	success := p.applyCommand(cmd)

	p.mu.Lock()
	cmdKey := fmt.Sprintf("%s-%d", cmd.ClientID, cmd.SeqNumber)
	if resultCh, exists := p.resultCh[cmdKey]; exists {
		resultCh <- success
		delete(p.resultCh, cmdKey)
	}
	p.mu.Unlock()
}
