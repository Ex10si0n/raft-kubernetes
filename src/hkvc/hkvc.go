package hkvc

// Hierarchical Key-Value Cluster (HKVC)
//
// General notes:
//
// - More accurately --> a strongly consistent, in-memory, sharded, hierarchical key-value cluster
//
// - Each cluster participant maintains key-value data indexed by key but also arranged within
//   and indexed by a hierarchical directory structure, which can be interpreted as having a
//   separate key-value store embedded in each directory in the storage system.
//
// - The key-value store in each directory structure will be managed by a Raft group to ensure that
//   the key-value data is strongly consistent across the storage directories of the peers within
//   that group.  Each Raft group will collectively manage multiple directories, which can be
//   dynamically created and deleted by clients.
//
// - You will need to extend your Raft implementation with an `Apply` ability, which will be the
//   point of interaction between your Raft group and the key-value data.  Your implementation must
//   ensure that any response to a client command accounts for commitment and application of all
//   other client commands received previously.  There are a few important notes about this in the
//   Raft paper that apply even without persistence and snapshots (which you still don't need to
//   implement).
//
// - A single HKVC participant can be a member of multiple Raft groups, so it may host multiple
//   Raft instances running in parallel.  To guarantee that conflicts do not arise among Raft
//   instances, directories must be strictly partitioned across Raft groups.  All interactions
//   between Raft peers in the same group must use the Raft implementation and the corresponding
//   stubs that you created in the previous lab.
//
// - Each HKVC participant must also expose an HTTP interface with a collection of API endpoints.
//   These are exclusively for use by external clients, who interact with the HKVC as a key-value
//   data store.  Many internal details of the HKVC system functionality will be opaque to the
//   client, which means that the HTTP endpoint handlers are responsible for translating between
//   client commands and Raft group interactions used to manage the distributed storage system.
//
// - Our test implementation still uses a controller with its own remote interface, but it is
//   no longer interacting with a single Raft peer, so you can strip all Controller functionality
//   from your version of the Raft interface used in this lab (if desired).  The controller used
//   for the HKVC participant is slightly different (and has a different name, to avoid conflict),
//   since it is no longer mimicking client input or deeply querying the internals of the Raft
//   state. The details can be found in the accompanying test code and below.
//
// - As with previous labs, cluster members are not allowed to share information with each other,
//   with the HKVCController, or with external clients in any way other than through the corresponding
//   interfaces. Your implementation should be able to support a deployment of each HKVC participant
//   and each client on a physically distinct machine.
//
// - You are always welcome to use additional helper functions, to separate your implementation
//   into multiple files (or even multiple packages), as long as you are not violating the above
//   or any other requirement of the lab.
//
// - Don't forget to ask for help!

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"raft-k8s/src/raft"
	"raft-k8s/src/remote"
	"strconv"
	"strings"
	"sync"
	"time"
)

//
// message request/response types, including json tags
//
// these are used by the test code, so don't change them!
//

// DirectoryRequest with a directory path for `/list` request
type DirectoryRequest struct {
	Directory string `json:"directory"`
	SeqNumber int    `json:"seq_number"`
}

// KeyRequest with a directory path and key for `/get_metadata`, `/get`, `/create`, and `/delete` requests
type KeyRequest struct {
	Directory string `json:"directory"`
	Key       string `json:"key"`
	SeqNumber int    `json:"seq_number"`
}

// KeyValueMessage with a directory path, key, and value for `/get` response and `/set` request
type KeyValueMessage struct {
	Directory string `json:"directory"`
	Key       string `json:"key"`
	Value     string `json:"value"`
	SeqNumber int    `json:"seq_number"`
}

// ListResponse with a directory path and list of names (keys or subdirectories) for `/list` response
type ListResponse struct {
	Directory string   `json:"directory"`
	List      []string `json:"list"`
}

// KeySuccessResponse with a directory path, key, and boolean success for `/set`, `/create`, and `/delete` responses
type KeySuccessResponse struct {
	Directory string `json:"directory"`
	Key       string `json:"key"`
	Success   bool   `json:"success"`
}

// MetadataResponse with a directory path, key, and collection of associated metadata for `/get_metadata` response
type MetadataResponse struct {
	Directory   string   `json:"directory"`
	Key         string   `json:"key"`
	IsDirectory bool     `json:"is_directory"`
	Size        int      `json:"size"`
	Version     uint64   `json:"version"`
	PAddrList   []string `json:"p_addr_list"`
	LeaderIdx   int      `json:"leader_index"`
	Tags        []string `json:"tags"`
}

// HKVCErrorResponse with one of several defined error types and a description
type HKVCErrorResponse struct {
	ErrorType string `json:"error_type"`
	ErrorInfo string `json:"error_info"`
}

// constants representing different ErrorType values
const (
	InvalidError       string = "HKVCInvalidRequestError"
	DirNotFoundError   string = "HKVCDirectoryNotFoundError"
	KeyNotFoundError   string = "HKVCKeyNotFoundError"
	ConflictKeyError   string = "HKVCConflictExistingKeyError"
	ConflictDirError   string = "HKVCConflictExistingDirectoryError"
	NonLeaderError     string = "HKVCNonRaftLeaderError"
	OutOfSequenceError string = "HKVCMsgOutOfSequenceError"
)

//
// data structures used by the test controller, so don't change them!
//

// HKVCSetupInfo HKVCController sends to HKVC participant at creation time. Do not change.
type HKVCSetupInfo struct {
	Id          int            // unique ID of the cluster participant
	ControlAddr string         // ip:port address for the participant's control interface
	ClientAddr  string         // ip:port address for the participant's client interface
	RaftAddrs   map[int]string // map of groupID to ip:port address for participant's raft interface
	// specific to Raft group with ID groupID (note: only use if ID in groupID)
}

// HKVCStatusReport HKVC participant must send to HKVCController on request. Do not change.
type HKVCStatusReport struct {
	Active      bool         // indicator of active/inactive status
	GroupLeader map[int]bool // GroupLeader[groupID] is true if this participant is leader of Raft group groupID
	GroupCommit map[int]int  // GroupCommit[groupID] is the leader's commit index for Raft group groupID
	//     this value should only be present in the map if GroupLeader[groupID] is true
}

// HKVCControlInterface Complete template for the HKVC control "service interface" that specifies remote
// calls from controller to HKVC participants.  The HKVCControlInterface must be active from the moment the HKVC
// participant is created until the moment it is terminated by the controller or testing instance.  This interface
// specifies four remote methods that you must implement, as described later in this file.
type HKVCControlInterface struct {
	Activate   func() remote.RemoteError
	Deactivate func() remote.RemoteError
	Terminate  func() remote.RemoteError
	GetStatus  func() (HKVCStatusReport, remote.RemoteError)
}

// ClientRecord tracks the highest sequence number seen from each client
type ClientRecord struct {
	LastSeqNum int
	LastResp   interface{}
}

// HKVCParticipant is the main structure for the HKVC participant.
type HKVCParticipant struct {
	id                int
	myInfo            HKVCSetupInfo   // My participant info
	allInfo           []HKVCSetupInfo // All participant info
	raftGroups        map[int]*raft.RaftNode
	kvStore           *KVStore
	active            bool
	isLeader          map[int]bool
	latestCommitIndex map[int]int              // Track latest commit index for each group
	clientRecords     map[string]*ClientRecord // Track client requests
	httpServer        *http.Server
	controlStub       *remote.Callee
	applyCh           map[int]chan raft.ApplyMsg
	resultCh          map[string]chan interface{} // For waiting on results
	mu                sync.Mutex
}

// NewHKVCParticipant is called by HKVCController in its own go routine, containing everything needed for the
// new HKVC participant to configure and launch itself.
func NewHKVCParticipant(pInfo []HKVCSetupInfo, index int, groups map[int][]int) {

	// * populate initial state
	// * create all needed Callee and Caller stubs for internal communication
	// * create client interface for external communication
	// * start stub for HKVCControlInterface immediately, wait on others
	p := &HKVCParticipant{
		id:                pInfo[index].Id,
		myInfo:            pInfo[index],
		allInfo:           pInfo,
		raftGroups:        make(map[int]*raft.RaftNode),
		kvStore:           NewKVStore(),
		active:            false,
		isLeader:          make(map[int]bool),
		latestCommitIndex: make(map[int]int),
		clientRecords:     make(map[string]*ClientRecord),
		applyCh:           make(map[int]chan raft.ApplyMsg),
		resultCh:          make(map[string]chan interface{}),
		mu:                sync.Mutex{},
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	// Setup control interface
	controlService := &ControlService{node: p}
	controlInterface := &HKVCControlInterface{
		Activate:   controlService.Activate,
		Deactivate: controlService.Deactivate,
		Terminate:  controlService.Terminate,
		GetStatus:  controlService.GetStatus,
	}

	controlStub, err := remote.NewCalleeStub(
		controlInterface,
		controlService,
		p.myInfo.ControlAddr,
		false,
		false,
	)

	if err != nil {
		log.Fatalf("Failed to create control stub: %v", err)
	}

	err = controlStub.Start()
	if err != nil {
		log.Fatalf("Failed to start control stub: %v", err)
	}

	p.controlStub = &controlStub

	//p.kvStore.CreateDirectory("/", 0)

	for groupID, memberIndices := range groups {
		isMember := false
		myGroupIndex := -1
		for i, memberIndex := range memberIndices {
			if memberIndex == index {
				isMember = true
				myGroupIndex = i
				break
			}
		}

		if isMember {
			//log.Printf("Participant %d (index %d) is a member of group %d with group index %d",
			//	p.id, index, groupID, myGroupIndex)

			raftInfo := make([]raft.RaftSetupInfo, 0, len(memberIndices))

			for i, memberIndex := range memberIndices {
				memberInfo := pInfo[memberIndex]
				raftAddr, exists := memberInfo.RaftAddrs[groupID]
				if exists {
					parts := strings.Split(memberInfo.ControlAddr, ":")
					host := parts[0]
					port, _ := strconv.Atoi(parts[1])

					uniquePort := port + 10000 + groupID*100 + i
					uniqueCaddr := fmt.Sprintf("%s:%d", host, uniquePort)

					//log.Printf("Using unique control address %s for Raft node in group %d",
					//	uniqueCaddr, groupID)

					raftInfo = append(raftInfo, raft.RaftSetupInfo{
						Id:    memberInfo.Id,
						Addr:  raftAddr,
						Caddr: uniqueCaddr,
					})
				}
			}

			if len(raftInfo) > 0 {
				p.applyCh[groupID] = make(chan raft.ApplyMsg, 100)

				//log.Printf("Creating Raft node for group %d with myGroupIndex %d",
				//	groupID, myGroupIndex)

				raftNode := raft.NewRaftPeer(raftInfo, myGroupIndex)
				raftNode.SetApplyChannel(p.applyCh[groupID])

				p.raftGroups[groupID] = raftNode

				go p.applyLoop(groupID, p.applyCh[groupID])

				controlClient := &raft.ControlInterface{}
				err := remote.CallerStubCreator(controlClient, raftNode.GetPeerInfo().Caddr, false, false)
				if err == nil {
					remoteErr := controlClient.Activate()
					if remoteErr.Error() == "" {
						//log.Printf("Activated Raft group %d for participant %d", groupID, p.id)
					} else {
						log.Printf("Failed to activate Raft group %d: %s", groupID, remoteErr.Error())
					}
				} else {
					log.Printf("Failed to create control client for Raft group %d: %v", groupID, err)
				}
			} else {
				log.Printf("No valid Raft info collected for group %d", groupID)
			}
		}
	}

}

// applyLoop processes apply messages from Raft
func (p *HKVCParticipant) applyLoop(groupID int, applyCh chan raft.ApplyMsg) {
	for msg := range applyCh {
		if !msg.CommandValid {
			continue
		}

		cmdBytes, ok := msg.Command.([]byte)
		if !ok {
			log.Printf("Invalid command type: %T", msg.Command)
			continue
		}

		p.mu.Lock()
		p.latestCommitIndex[groupID] = msg.CommandIndex
		p.mu.Unlock()

		p.processAppliedCommand(cmdBytes)
	}
}

// ControlService implements the methods invoked by the HKVCController.
// The service holds a reference to the HKVCParticipant
type ControlService struct {
	node *HKVCParticipant
}

//// method implementations for the HKVCControlInterface

// Activate -- this remote method is used exclusively by the HKVCController whenever it needs
// to start the Raft peer and client interface contained within an HKVC participant, allowing it to
// interact with other participants and external clients, respectively.  the purpose of this method
// is similar to the method of the same name from the previous lab.
func (cs *ControlService) Activate() remote.RemoteError {
	cs.node.mu.Lock()
	defer cs.node.mu.Unlock()

	if cs.node.active {
		return remote.NoError()
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/list", cs.node.handleList)
	mux.HandleFunc("/get", cs.node.handleGet)
	mux.HandleFunc("/get_metadata", cs.node.handleGetMetadata)
	mux.HandleFunc("/set", cs.node.handleSet)
	mux.HandleFunc("/create", cs.node.handleCreate)
	mux.HandleFunc("/delete", cs.node.handleDelete)

	//log.Printf("HKVC Participant %d created with clientAddr: %s", pInfo[index].Id, pInfo[index].ClientAddr)

	cs.node.httpServer = &http.Server{
		Addr:    cs.node.myInfo.ClientAddr,
		Handler: mux,
	}

	go func() {
		//log.Printf("Starting HTTP server for participant %d on %s", p.id, p.myInfo.ClientAddr)
		if err := cs.node.httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("HTTP server error for participant %d: %v", cs.node.id, err)
		}
	}()

	// Activate all Raft groups
	for _, raftNode := range cs.node.raftGroups {
		controlClient := &raft.ControlInterface{}
		err := remote.CallerStubCreator(controlClient, raftNode.GetPeerInfo().Caddr, false, false)
		if err != nil {
			return remote.NewApplicationError("Failed to create control client: " + err.Error())
		}

		remoteErr := controlClient.Activate()
		if remoteErr.Error() != "" {
			return remote.NewApplicationError("Failed to activate Raft group: " + remoteErr.Error())
		}
	}

	cs.node.active = true
	return remote.NoError()
}

// Deactivate -- this remote method performs the "inverse" operation to Activate, namely to stop
// the Raft peer and client interface contained within the HKVC participant and pausing its interaction
// with other participants and external clients. the purpose of this method is similar to the method
// of the same name from the previous lab.
func (cs *ControlService) Deactivate() remote.RemoteError {
	cs.node.mu.Lock()
	defer cs.node.mu.Unlock()

	if !cs.node.active {
		return remote.NoError()
	}

	// Deactivate all Raft groups
	for _, raftNode := range cs.node.raftGroups {
		// Create a client to the Raft peer's control interface
		controlClient := &raft.ControlInterface{}
		err := remote.CallerStubCreator(controlClient, raftNode.GetPeerInfo().Caddr, false, false)
		if err != nil {
			return remote.NewApplicationError("Failed to create control client: " + err.Error())
		}

		// Deactivate the Raft peer
		remoteErr := controlClient.Deactivate()
		if remoteErr.Error() != "" {
			return remote.NewApplicationError("Failed to deactivate Raft peer: " + remoteErr.Error())
		}
	}

	// Shutdown HTTP server in a separate goroutine to avoid deadlock
	if cs.node.httpServer != nil {
		// Keep a reference to the current HTTP server
		httpServer := cs.node.httpServer
		cs.node.httpServer = nil

		// Shutdown in a separate goroutine
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = httpServer.Shutdown(ctx)
		}()
	}

	cs.node.active = false
	return remote.NoError()
}

// Terminate -- this remote method is used exclusively by the HKVCController to permanently cease operation
// of the HKVC participant, similar to the method of the same name in the previous lab.
func (cs *ControlService) Terminate() remote.RemoteError {
	cs.node.mu.Lock()
	defer cs.node.mu.Unlock()

	// Terminate all Raft groups
	for _, raftNode := range cs.node.raftGroups {
		// Create a client to the Raft peer's control interface
		controlClient := &raft.ControlInterface{}
		err := remote.CallerStubCreator(controlClient, raftNode.GetPeerInfo().Caddr, false, false)
		if err != nil {
			log.Printf("Warning: Failed to create control client: %v", err.Error())
			continue
		}

		// Terminate the Raft peer
		remoteErr := controlClient.Terminate()
		if remoteErr.Error() != "" {
			log.Printf("Warning: Failed to terminate Raft peer: %v", remoteErr.Error())
		}
	}

	// Close HTTP server
	if cs.node.httpServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := cs.node.httpServer.Shutdown(ctx)
		if err != nil {
			log.Printf("HTTP server shutdown error: %v", err)
		}
	}

	// Stop control callee
	if cs.node.controlStub != nil {
		controlStub := *cs.node.controlStub
		if controlStub.IsRunning() {
			err := controlStub.Stop()
			if err != nil {
				log.Printf("Failed to stop control stub: %v", err)
			}
		}
	}

	cs.node.active = false
	return remote.NoError()
}

// GetStatus -- this remote method is used exclusively by the HKVCController to get the activation status and
// list of Raft roles for all of the Raft groups that this HKVC participant is in.
// the method returns a HKVCStatusReport as defined above.
func (cs *ControlService) GetStatus() (HKVCStatusReport, remote.RemoteError) {
	cs.node.mu.Lock()
	defer cs.node.mu.Unlock()

	report := HKVCStatusReport{
		Active:      cs.node.active,
		GroupLeader: make(map[int]bool),
		GroupCommit: make(map[int]int),
	}

	// Get status from each Raft group
	for groupID, raftNode := range cs.node.raftGroups {
		controlClient := &raft.ControlInterface{}
		err := remote.CallerStubCreator(controlClient, raftNode.GetPeerInfo().Caddr, false, false)
		if err != nil {
			continue
		}

		// Get status from the Raft peer
		status, remoteErr := controlClient.GetStatus()
		if remoteErr.Error() == "" {
			report.GroupLeader[groupID] = status.Leader
			if status.Leader {
				report.GroupCommit[groupID] = cs.node.latestCommitIndex[groupID]
				// Log leader info for debugging
				//log.Printf("Node %d is leader of group %d with clientAddr %s",
				//	cs.node.id, groupID, cs.node.myInfo.ClientAddr)
			}
		}
	}

	return report, remote.NoError()
}
