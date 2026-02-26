package hkvc

import (
	"encoding/json"
	"io/ioutil"
	"log"
	"net/http"
	"path"
	"raft-k8s/src/raft"
	"raft-k8s/src/remote"
	"strings"
)

// handleList handles the /list endpoint.
func (p *HKVCParticipant) handleList(w http.ResponseWriter, r *http.Request) {
	body, ok := p.validateRequest(w, r)
	if !ok {
		return
	}

	var req DirectoryRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError, "Invalid JSON")
		return
	}

	clientID := getClientID(r)
	if !p.checkSequence(w, r, clientID, req.SeqNumber) {
		return
	}

	if req.Directory == "" {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Invalid empty directory")
		return
	}

	if !strings.HasPrefix(req.Directory, "/") {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Directory must start with /: "+req.Directory)
		return
	}

	if strings.Contains(req.Directory, ":") {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Directory must not contain colon: "+req.Directory)
		return
	}

	groupID, found := p.findGroupForDirectory(req.Directory)
	if !found || !p.kvStore.DirectoryExists(req.Directory) {
		writeErrorResponse(w, http.StatusNotFound, DirNotFoundError,
			"Directory not found: "+req.Directory)
		return
	}

	// Non-leader rejects the request
	if !p.isLeaderOfGroup(groupID) {
		writeErrorResponse(w, http.StatusForbidden, NonLeaderError,
			"This node is not the leader for the requested directory")
		return
	}

	// Get directory listing - Empty directories are valid
	entries, exists := p.kvStore.List(req.Directory)
	if !exists {
		resp := HKVCErrorResponse{
			ErrorType: DirNotFoundError,
			ErrorInfo: "Directory not found or inaccessible: " + req.Directory,
		}
		p.recordResponse(clientID, req.SeqNumber, resp)
		writeJSONResponse(w, http.StatusNotFound, resp)
		return
	}

	resp := ListResponse{
		Directory: req.Directory,
		List:      entries,
	}
	p.recordResponse(clientID, req.SeqNumber, resp)
	writeJSONResponse(w, http.StatusOK, resp)
}

// handleGet handles the /get endpoint.
func (p *HKVCParticipant) handleGet(w http.ResponseWriter, r *http.Request) {
	body, ok := p.validateRequest(w, r)
	if !ok {
		return
	}

	var req KeyRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError, "Invalid JSON")
		return
	}

	clientID := getClientID(r)
	if !p.checkSequence(w, r, clientID, req.SeqNumber) {
		return
	}

	if req.Directory == "" {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Invalid empty directory")
		return
	}

	if !strings.HasPrefix(req.Directory, "/") {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Directory must start with /: "+req.Directory)
		return
	}

	if strings.Contains(req.Directory, ":") {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Directory must not contain colon: "+req.Directory)
		return
	}

	if req.Key == "" {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Invalid empty key")
		return
	}

	if !p.kvStore.DirectoryExists(req.Directory) {
		writeErrorResponse(w, http.StatusNotFound, DirNotFoundError,
			"Directory not found: "+req.Directory)
		return
	}

	groupID, found := p.findGroupForDirectory(req.Directory)
	if !found {
		writeErrorResponse(w, http.StatusNotFound, DirNotFoundError,
			"Directory not found: "+req.Directory)
		return
	}

	if !p.isLeaderOfGroup(groupID) {
		writeErrorResponse(w, http.StatusForbidden, NonLeaderError,
			"This node is not the leader for the requested directory")
		return
	}

	if !p.kvStore.KeyExists(req.Directory, req.Key) {
		writeErrorResponse(w, http.StatusNotFound, KeyNotFoundError,
			"Key not found: "+req.Key)
		return
	}

	cmd := Command{
		Type:      CmdRead,
		Directory: req.Directory,
		Key:       req.Key,
		ClientID:  clientID,
		SeqNumber: req.SeqNumber,
	}
	if _, err := p.submitCommand(groupID, cmd); err != nil {
		writeErrorResponse(w, http.StatusInternalServerError, InvalidError,
			"Failed to submit command to Raft: "+err.Error())
		return
	}

	value, _ := p.kvStore.Get(req.Directory, req.Key) // guaranteed to exist
	resp := KeyValueMessage{Directory: req.Directory, Key: req.Key,
		Value: value, SeqNumber: req.SeqNumber}
	p.recordResponse(clientID, req.SeqNumber, resp)
	writeJSONResponse(w, http.StatusOK, resp)
}

// handleGetMetadata handles the /get_metadata endpoint.
func (p *HKVCParticipant) handleGetMetadata(w http.ResponseWriter, r *http.Request) {
	body, ok := p.validateRequest(w, r)
	if !ok {
		return
	}

	var req KeyRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError, "Invalid JSON")
		return
	}

	clientID := getClientID(r)
	if !p.checkSequence(w, r, clientID, req.SeqNumber) {
		return
	}

	if req.Directory == "" {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Invalid empty directory")
		return
	}
	if !strings.HasPrefix(req.Directory, "/") {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Directory must start with /: "+req.Directory)
		return
	}
	if strings.Contains(req.Directory, ":") {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Directory must not contain colon: "+req.Directory)
		return
	}

	if req.Key == "" {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Invalid empty key")
		return
	}

	if !p.kvStore.DirectoryExists(req.Directory) {
		writeErrorResponse(w, http.StatusNotFound, DirNotFoundError,
			"Directory not found: "+req.Directory)
		return
	}

	groupID, found := p.findGroupForDirectory(req.Directory)
	if !found {
		writeErrorResponse(w, http.StatusNotFound, DirNotFoundError,
			"Directory not found: "+req.Directory)
		return
	}
	if !p.isLeaderOfGroup(groupID) {
		writeErrorResponse(w, http.StatusForbidden, NonLeaderError,
			"This node is not the leader for the requested directory")
		return
	}

	if !p.kvStore.KeyExists(req.Directory, req.Key) {
		writeErrorResponse(w, http.StatusNotFound, KeyNotFoundError,
			"Key not found: "+req.Key)
		return
	}

	cmd := Command{
		Type:      CmdRead,
		Directory: req.Directory,
		Key:       req.Key,
		ClientID:  clientID,
		SeqNumber: req.SeqNumber,
	}
	if _, err := p.submitCommand(groupID, cmd); err != nil {
		writeErrorResponse(w, http.StatusInternalServerError, InvalidError,
			"Failed to submit command to Raft: "+err.Error())
		return
	}

	metadata, _ := p.kvStore.GetMetadata(req.Directory, req.Key)

	if raftNode, ok := p.raftGroups[groupID]; ok {
		peers := raftNode.GetPeers()
		metadata.PAddrList = make([]string, len(peers))
		metadata.LeaderIdx = -1
		for i, peer := range peers {
			for _, info := range p.allInfo {
				if info.Id == peer.Id {
					metadata.PAddrList[i] = info.ClientAddr
					ctl := &raft.ControlInterface{}
					if err := remote.CallerStubCreator(ctl, peer.Caddr, false, false); err == nil {
						if st, _ := ctl.GetStatus(); st.Leader {
							metadata.LeaderIdx = i
						}
					}
					break
				}
			}
		}
	}

	p.recordResponse(clientID, req.SeqNumber, metadata)
	writeJSONResponse(w, http.StatusOK, metadata)
}

// handleSet handles the /set endpoint.
func (p *HKVCParticipant) handleSet(w http.ResponseWriter, r *http.Request) {
	body, ok := p.validateRequest(w, r)
	if !ok {
		return
	}

	var req KeyValueMessage
	if err := json.Unmarshal(body, &req); err != nil {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError, "Invalid JSON")
		return
	}

	clientID := getClientID(r)
	if !p.checkSequence(w, r, clientID, req.SeqNumber) {
		return
	}

	if req.Directory == "" {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Invalid empty directory")
		return
	}

	if !strings.HasPrefix(req.Directory, "/") {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Directory must start with /: "+req.Directory)
		return
	}

	if strings.Contains(req.Directory, ":") {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Directory must not contain colon: "+req.Directory)
		return
	}

	if req.Key == "" {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Invalid empty key")
		return
	}

	exists, isDirectory := p.kvStore.CheckPathStatus(req.Directory)

	if !exists {
		writeErrorResponse(w, http.StatusNotFound, DirNotFoundError,
			"Directory not found: "+req.Directory)
		return
	}

	if !isDirectory {
		writeErrorResponse(w, http.StatusConflict, ConflictKeyError,
			"Path is an existing key, not a directory: "+req.Directory)
		return
	}

	fullChildPath := path.Join(req.Directory, req.Key)
	if p.kvStore.DirectoryExists(fullChildPath) {
		writeErrorResponse(w, http.StatusConflict, ConflictDirError,
			"Key is an existing directory: "+fullChildPath)
		return
	}

	groupID, found := p.findGroupForDirectory(req.Directory)
	if !found {
		writeErrorResponse(w, http.StatusNotFound, DirNotFoundError,
			"Directory not found: "+req.Directory)
		return
	}

	if !p.isLeaderOfGroup(groupID) {
		writeErrorResponse(w, http.StatusForbidden, NonLeaderError,
			"This node is not the leader for the requested directory")
		return
	}

	exists = p.kvStore.KeyExists(req.Directory, req.Key)

	cmd := Command{
		Type:      CmdSet,
		Directory: req.Directory,
		Key:       req.Key,
		Value:     req.Value,
		ClientID:  clientID,
		SeqNumber: req.SeqNumber,
	}

	success, err := p.submitCommand(groupID, cmd)
	if err != nil {
		writeErrorResponse(w, http.StatusInternalServerError, InvalidError,
			"Failed to submit command to Raft: "+err.Error())
		return
	}

	resp := KeySuccessResponse{
		Directory: req.Directory,
		Key:       req.Key,
		Success:   success,
	}
	p.recordResponse(clientID, req.SeqNumber, resp)

	statusCode := http.StatusCreated
	if exists {
		statusCode = http.StatusOK
	}
	writeJSONResponse(w, statusCode, KeySuccessResponse{
		Directory: req.Directory,
		Key:       req.Key,
		Success:   success,
	})
}

// handleCreate handles the /create endpoint.
func (p *HKVCParticipant) handleCreate(w http.ResponseWriter, r *http.Request) {
	body, ok := p.validateRequest(w, r)
	if !ok {
		return
	}

	var req KeyRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError, "Invalid JSON")
		return
	}

	// Basic validation of required fields
	if req.Directory == "" {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Invalid empty directory")
		return
	}

	if !strings.HasPrefix(req.Directory, "/") {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Directory must start with /: "+req.Directory)
		return
	}

	if strings.Contains(req.Directory, ":") {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Directory must not contain colon: "+req.Directory)
		return
	}

	if req.Key == "" {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Invalid empty key")
		return
	}

	groupID, found := p.findGroupForDirectory(req.Directory)

	if !found {
		writeErrorResponse(w, http.StatusNotFound, DirNotFoundError,
			"Directory not found: "+req.Directory)
		return
	}

	if !p.isLeaderOfGroup(groupID) {
		writeErrorResponse(w, http.StatusForbidden, NonLeaderError,
			"This node is not the leader for the requested directory")
		return
	}

	exists, isDirectory := p.kvStore.CheckPathStatus(req.Directory)

	if !exists {
		writeErrorResponse(w, http.StatusNotFound, DirNotFoundError,
			"Directory not found: "+req.Directory)
		return
	}

	if !isDirectory {
		// The path exists but is a key, not a directory
		writeErrorResponse(w, http.StatusConflict, ConflictKeyError,
			"Path is an existing key, not a directory: "+req.Directory)
		return
	}

	clientID := getClientID(r)
	if !p.checkSequence(w, r, clientID, req.SeqNumber) {
		return
	}

	childPath := path.Join(req.Directory, req.Key)
	childExists, childIsDir := p.kvStore.CheckPathStatus(childPath)
	if childExists {
		if childIsDir {
			resp := KeySuccessResponse{
				Directory: req.Directory,
				Key:       req.Key,
				Success:   false,
			}
			writeJSONResponse(w, http.StatusOK, resp)
			return
		} else {
			writeErrorResponse(w, http.StatusConflict, ConflictKeyError,
				"Path already a key: "+childPath)
			return
		}
	}

	cmd := Command{
		Type:      CmdCreateDir,
		Directory: req.Directory,
		Key:       req.Key,
		Value:     "",
		ClientID:  clientID,
		SeqNumber: req.SeqNumber,
	}
	// Submit the command through Raft
	success, err := p.submitCommand(groupID, cmd)
	if err != nil {
		writeErrorResponse(w, http.StatusInternalServerError, InvalidError,
			"Failed to submit command to Raft: "+err.Error())
		return
	}

	// Prepare and send response
	resp := KeySuccessResponse{
		Directory: req.Directory,
		Key:       req.Key,
		Success:   success,
	}
	p.recordResponse(clientID, req.SeqNumber, resp)

	if success {
		writeJSONResponse(w, http.StatusCreated, resp)
	} else {
		writeJSONResponse(w, http.StatusOK, resp)
	}
}

// handleDelete handles the /delete endpoint.
func (p *HKVCParticipant) handleDelete(w http.ResponseWriter, r *http.Request) {
	body, ok := p.validateRequest(w, r)
	if !ok {
		return
	}

	var req KeyRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError, "Invalid JSON")
		return
	}

	clientID := getClientID(r)
	if !p.checkSequence(w, r, clientID, req.SeqNumber) {
		return
	}

	if req.Directory == "" {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Invalid empty directory")
		return
	}

	if !strings.HasPrefix(req.Directory, "/") {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Directory must start with /: "+req.Directory)
		return
	}

	if strings.Contains(req.Directory, ":") {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Directory must not contain colon: "+req.Directory)
		return
	}

	if req.Key == "" {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError,
			"Invalid empty key")
		return
	}

	if !p.kvStore.DirectoryExists(req.Directory) {
		writeErrorResponse(w, http.StatusNotFound, DirNotFoundError,
			"Directory not found: "+req.Directory)
		return
	}

	groupID, found := p.findGroupForDirectory(req.Directory)
	if !found {
		writeErrorResponse(w, http.StatusNotFound, DirNotFoundError,
			"Directory not found: "+req.Directory)
		return
	}

	if !p.isLeaderOfGroup(groupID) {
		writeErrorResponse(w, http.StatusForbidden, NonLeaderError,
			"This node is not the leader for the requested directory")
		return
	}

	exists := p.kvStore.KeyExists(req.Directory, req.Key)
	if !exists {
		writeErrorResponse(w, http.StatusNotFound, KeyNotFoundError,
			"Key not found: "+req.Key)
		return
	}

	cmd := Command{
		Type:      CmdDelete,
		Directory: req.Directory,
		Key:       req.Key,
		ClientID:  clientID,
		SeqNumber: req.SeqNumber,
	}

	success, err := p.submitCommand(groupID, cmd)
	if err != nil {
		writeErrorResponse(w, http.StatusInternalServerError, InvalidError,
			"Failed to submit command to Raft: "+err.Error())
		return
	}

	// print all the keys in the directory
	_, _ = p.kvStore.List(req.Directory)

	resp := KeySuccessResponse{
		Directory: req.Directory,
		Key:       req.Key,
		Success:   success,
	}
	p.recordResponse(clientID, req.SeqNumber, resp)
	writeJSONResponse(w, http.StatusOK, resp)
}

// isLeaderOfGroup checks if this participant is the leader of the specified group
func (p *HKVCParticipant) isLeaderOfGroup(groupID int) bool {
	if !p.active {
		return false
	}

	raftNode, exists := p.raftGroups[groupID]
	if !exists {
		return false
	}

	client := &raft.ControlInterface{}
	err := remote.CallerStubCreator(client, raftNode.GetPeerInfo().Caddr, false, false)
	if err != nil {
		return false
	}

	status, remoteErr := client.GetStatus()
	if remoteErr.Error() != "" {
		return false
	}

	return status.Leader
}

// findLeaderForGroup finds the leader for a Raft group
func (p *HKVCParticipant) findLeaderForGroup(groupID int) (string, bool) {
	raftNode, exists := p.raftGroups[groupID]
	if !exists {
		return "", false
	}

	for _, peerInfo := range raftNode.GetPeers() {
		client := &raft.ControlInterface{}
		err := remote.CallerStubCreator(client, peerInfo.Caddr, false, false)
		if err != nil {
			continue
		}

		status, remoteErr := client.GetStatus()
		if remoteErr.Error() != "" {
			continue
		}

		if status.Leader {
			for _, info := range p.allInfo {
				if info.Id == peerInfo.Id {
					return info.ClientAddr, true
				}
			}
		}
	}

	return "", false
}

// validateRequest checks if the service is active
func (p *HKVCParticipant) validateRequest(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if !p.active {
		writeErrorResponse(w, http.StatusServiceUnavailable, InvalidError, "Service not active")
		return nil, false
	}
	if r.Method != http.MethodPost {
		writeErrorResponse(w, http.StatusMethodNotAllowed, InvalidError, "Method not allowed")
		return nil, false
	}
	body, err := ioutil.ReadAll(r.Body)
	if err != nil {
		writeErrorResponse(w, http.StatusBadRequest, InvalidError, "Failed to read request body")
		return nil, false
	}
	return body, true
}

// checkSequence records the sequence number and writes a response if this request is a duplicate.
func (p *HKVCParticipant) checkSequence(w http.ResponseWriter, r *http.Request, clientID string, seqNumber int) bool {
	cachedResp, found := p.checkAndRecordSequence(clientID, seqNumber)
	if found {
		if cachedResp == nil {
			writeErrorResponse(w, http.StatusNotAcceptable, OutOfSequenceError, "Out of sequence request")
			return false
		}

		switch r.URL.Path {
		case "/set", "/create":
			writeJSONResponse(w, http.StatusCreated, cachedResp)
		case "/get", "/list", "/get_metadata", "/delete":
			writeJSONResponse(w, http.StatusOK, cachedResp)
		default:
			writeJSONResponse(w, http.StatusOK, cachedResp)
		}
		return false
	}

	return true
}

// writeErrorResponse writes an error response in JSON format.
func writeErrorResponse(w http.ResponseWriter, status int, errorType, errorInfo string) {
	resp := HKVCErrorResponse{
		ErrorType: errorType,
		ErrorInfo: errorInfo,
	}
	writeJSONResponse(w, status, resp)
}

// getClientID extracts the client ID from the request header.
func getClientID(r *http.Request) string {
	return r.RemoteAddr + "-" + r.UserAgent()
}

// recordResponse records a response for a client
func (p *HKVCParticipant) recordResponse(clientID string, seqNum int, response interface{}) {
	p.mu.Lock()
	defer p.mu.Unlock()

	record, exists := p.clientRecords[clientID]
	if !exists || record.LastSeqNum != seqNum {
		return
	}

	record.LastResp = response
}

// JSON response helpers
func writeJSONResponse(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("Error encoding JSON: %v", err)
	}
}

// findGroupForDirectory determines which Raft group is responsible for a directory
func (p *HKVCParticipant) findGroupForDirectory(directory string) (int, bool) {
	groupID, exists := p.kvStore.GetDirectoryGroup(directory)
	if exists {
		return groupID, true
	}

	parts := strings.Split(strings.TrimPrefix(directory, "/"), "/")
	for i := len(parts) - 1; i >= 0; i-- {
		parentDir := "/" + strings.Join(parts[:i], "/")
		if parentDir == "" {
			parentDir = "/"
		}
		groupID, exists := p.kvStore.GetDirectoryGroup(parentDir)
		if exists {
			return groupID, true
		}
	}

	if directory == "/" {
		return 0, true
	}

	return -1, false
}

// checkAndRecordSequence checks if a request with this sequence number has already been processed
func (p *HKVCParticipant) checkAndRecordSequence(clientID string, seqNum int) (interface{}, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	record, exists := p.clientRecords[clientID]
	if !exists {
		p.clientRecords[clientID] = &ClientRecord{
			LastSeqNum: seqNum,
			LastResp:   nil,
		}
		return nil, false
	}

	if seqNum < record.LastSeqNum {
		return nil, true
	}

	if seqNum == record.LastSeqNum {
		return record.LastResp, true
	}

	record.LastSeqNum = seqNum
	record.LastResp = nil
	return nil, false
}
