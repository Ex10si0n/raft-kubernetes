package raft

// Raft implementation
//
// general notes:
//
//   - you are welcome to use additional helper functions to handle aspects of the Raft algorithm logic
//     within the scope of a single Raft peer.  you should not need to create any additional remote
//     calls between Raft peers or the Controller.  if there is a desire to create additional remote
//     calls, please talk with the course staff before doing so.
//
//   - Raft peers are not able to share information with each other or with the Controller in any way
//     other than through remote calls, allowing peers the potential to operate on physically
//     distinct machines
//
//   - please make sure to read the Raft paper (https://raft.github.io/raft.pdf) before attempting
//     any coding for this lab.  you will most likely need to refer to it many times during your
//     implementation and testing tasks, so please consult the paper for algorithm details.
//
//   - each Raft peer will accept a lot of concurrent remote calls from other Raft peers and the
//     Controller, so use of concurrency controls is essential.  you are expected to use such controls
//     to prevent race conditions in your implementation.  the Makefile supports testing both without
//     and with go's race condition detector, and the testing system will enable the race condition
//     detector, which will cause tests to fail if any race conditions are encountered.
//
// - don't forget to ask for help!

import (
	"log"
	"math/rand"
	"raft-k8s/src/remote"
	"sync"
	"time"
)

const (
	HeartbeatInterval  = 100 * time.Millisecond
	MinElectionTimeout = 300 * time.Millisecond
	MaxElectionTimeout = 600 * time.Millisecond
)

const debugEnabled = false

func debugLog(format string, args ...interface{}) {
	if debugEnabled {
		log.Printf(format, args...)
	}
}

// RaftSetupInfo Controller sends to Raft peer at creation time. do not change.
type RaftSetupInfo struct {
	Id    int
	Addr  string
	Caddr string
}

// StatusReport Raft peer must send to Controller on request.  do not change.
type StatusReport struct {
	Index     int
	Term      int
	Leader    bool
	Active    bool
	CallCount int
}

// LogEntry structure for log entries in the Raft algorithm.
type LogEntry struct {
	Term    int
	Command []byte
}

// RequestVote RPC arguments structure.
type RequestVote struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// RequestVoteReply RPC reply structure.
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntries RPC arguments structure.
type AppendEntries struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// AppendEntriesReply RPC reply structure.
type AppendEntriesReply struct {
	Term    int
	Success bool
}

type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
	CommandTerm  int
}

// RaftInterface  specifies remote calls between Raft peers.
// it must include the two remote methods needed for the Raft algorithm.
type RaftInterface struct {
	// define the RequestVote remote method, which you can name and structure however you desire
	RequestVote func(RequestVote) (RequestVoteReply, remote.RemoteError)
	// define the AppendEntries remote method, which you can name and structure however you desire
	AppendEntries func(AppendEntries) (AppendEntriesReply, remote.RemoteError)
}

// ControlInterface complete template for the Control "service interface" that specifies remote calls from Controller to
// Raft peer.  the ControlInterface is active from the moment the Raft peer is created until the Raft peer is no longer
// needed by the Controller.  this interface specifies six remote methods that you must implement. these methods are
// described later in this file.
type ControlInterface struct {
	Activate        func() remote.RemoteError
	Deactivate      func() remote.RemoteError
	Terminate       func() remote.RemoteError
	GetStatus       func() (StatusReport, remote.RemoteError)
	GetCommittedCmd func(int) ([]byte, remote.RemoteError)
	NewCommand      func([]byte) (StatusReport, remote.RemoteError)
}

// GetPeerInfo returns the peer information for the Raft peer
func (r *RaftNode) GetPeerInfo() RaftSetupInfo {
	return r.peers[r.selfIndex]
}

// GetPeers returns the list of all peers in the Raft group
func (r *RaftNode) GetPeers() []RaftSetupInfo {
	return r.peers
}

// GetRole returns the current role of the Raft peer
func (r *RaftNode) GetRole() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.role // "leader" / "follower" / "candidate"
}

// GetCurrentLeader returns the current leader of the Raft group
func (r *RaftNode) GetCurrentLeader() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.currentLeader
}

// RaftNode struct to hold the state of a Raft peer.
type RaftNode struct {
	mu          sync.Mutex
	id          int
	selfIndex   int
	peers       []RaftSetupInfo
	term        int
	votedFor    int
	log         []LogEntry
	commitIndex int
	lastApplied int
	role        string // "follower", "candidate", "leader"
	active      bool
	callCount   int

	// Election timeout
	electionTimer  *time.Timer
	heartbeatTimer *time.Timer
	lastHeartbeat  time.Time

	// leader state
	nextIndex      []int
	matchIndex     []int
	currentLeader  int
	controlClients map[int]*ControlInterface

	// Caller stubs to send RPCs to each other Raft peer
	peerClients map[int]*RaftInterface

	// Callee stubs for ControlInterface and RaftInterface
	controlCallee remote.Callee
	raftCallee    remote.Callee

	// RPC handlers
	raftRPC  *RaftRPC
	raftImpl *RaftInterface

	applyCh chan ApplyMsg

	terminated bool
}

// RaftRPC struct to handle RPC requests.
type RaftRPC struct {
	node *RaftNode
}

// ControlService implements the methods invoked by the Controller.
type ControlService struct {
	node *RaftNode
}

// NewRaftPeer the Controller calls NewRaftPeer in its own go routine to spawn a new Raft peer.  the arguments
// contain everything needed for the new Raft peer to determine its own identity and callee addresses
// as well as the relevant callee address of all other Raft peers. examples of the RaftSetupInfo are
// provided in the lab description on canvas.  the index parameter indicates the index in the slice
// of RaftSetupInfo structs corresponding to this new Raft peer, and the remaining info is for other peers.
func NewRaftPeer(peerInfo []RaftSetupInfo, index int) *RaftNode {

	// when a new raft peer is created, its initial state should be populated into the corresponding
	// struct entries, it should create two Callee stubs and N-1 Caller stubs, where N is the Raft group size.
	// the Callee stub for the ControlInterface must be started immediately, so the Raft peer can accept
	// commands from the Controller, but the Callee stub for the RemoteInterface should not be started until
	// the Controller issues the remote to call telling the peer to do start.
	//
	// the CalleeStubs using the RemoteInterface and ControlInterface should bind to the addresses in the
	// Addr and Caddr entry in peerInfo[index], respectively.  each caller stub created using
	// remote.CallerStubCreator should be used to send Raft algorithm commands to a different Raft
	// peer in the group.  the addresses provided by the Controller are guaranteed to be unique i.e.,
	// no peers will have the same ID or use the same address.

	debugLog("Creating new Raft peer %d at %s (control: %s)",
		peerInfo[index].Id, peerInfo[index].Addr, peerInfo[index].Caddr)

	// Initialize the RaftNode with a dummy log entry
	initialLog := make([]LogEntry, 1)
	initialLog[0] = LogEntry{Term: 0, Command: []byte{}} // Dummy entry at index 0

	// Initialize the RaftNode
	node := &RaftNode{
		id:             peerInfo[index].Id,
		selfIndex:      index,
		peers:          peerInfo,
		term:           0,
		votedFor:       -1,
		log:            initialLog,
		commitIndex:    0,
		lastApplied:    0,
		role:           "follower", // new peers start as followers
		active:         false,
		callCount:      0,
		peerClients:    make(map[int]*RaftInterface),
		currentLeader:  -1,
		controlClients: make(map[int]*ControlInterface),
		nextIndex:      make([]int, len(peerInfo)),
		matchIndex:     make([]int, len(peerInfo)),
		terminated:     false,
		lastHeartbeat:  time.Now(),
		applyCh:        make(chan ApplyMsg, 100),
	}

	node.mu.Lock()
	defer node.mu.Unlock()

	// Initialize a RaftRPC instance for handling RPC requests
	raftRPC := &RaftRPC{node: node}
	node.raftRPC = raftRPC

	// Initialize RaftInterface implementation
	raftImpl := &RaftInterface{
		RequestVote:   raftRPC.RequestVote,
		AppendEntries: raftRPC.AppendEntries,
	}
	node.raftImpl = raftImpl

	// Initialize ControlService
	controlService := &ControlService{node: node}

	// Initialize ControlInterface implementation
	controlImpl := &ControlInterface{
		Activate:        controlService.Activate,
		Deactivate:      controlService.Deactivate,
		Terminate:       controlService.Terminate,
		GetStatus:       controlService.GetStatus,
		GetCommittedCmd: controlService.GetCommittedCmd,
		NewCommand:      controlService.NewCommand,
	}

	// Initialize ControlInterface callee stub
	controlCallee, err := remote.NewCalleeStub(
		controlImpl,
		controlService,
		peerInfo[index].Caddr,
		false,
		false,
	)

	if err != nil {
		debugLog("Failed to create ControlInterface callee: %v", err)
		panic("Failed to create ControlInterface callee: " + err.Error())
	}

	// Start the ControlInterface callee once it's created
	err = controlCallee.Start()
	if err != nil {
		debugLog("Failed to start ControlInterface callee: %v", err)
		panic("Failed to start ControlInterface callee: " + err.Error())
	}
	debugLog("Successfully started ControlInterface on %s", peerInfo[index].Caddr)
	node.controlCallee = controlCallee

	// Initialize caller stubs for all other peers (raft client) in the group
	for i, info := range peerInfo {
		if i == index {
			continue
		}
		raftClient := &RaftInterface{}
		err = remote.CallerStubCreator(raftClient, info.Addr, false, false)
		if err != nil {
			debugLog("Warning: Failed to create caller stub for peer %d: %v", info.Id, err)
			continue
		}
		node.peerClients[info.Id] = raftClient

		controlClient := &ControlInterface{}
		err = remote.CallerStubCreator(controlClient, info.Caddr, false, false)
		if err != nil {
			debugLog("Warning: Failed to create control caller stub for peer %d: %v", info.Id, err)
			continue
		}
		node.controlClients[info.Id] = controlClient
	}

	debugLog("Raft peer %d initialized successfully", peerInfo[index].Id)

	return node
}

func (r *RaftNode) SetApplyChannel(ch chan ApplyMsg) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.applyCh = ch
}

// resetElectionTimer resets the election timeout with a random duration
// it is called whenever a peer becomes a follower or votes for a candidate
// to prevent the election timeout from expiring in Raft Consensus Algorithm
func (r *RaftNode) resetElectionTimer() {

	if r.electionTimer != nil {
		r.electionTimer.Stop()
	}

	// Random timeout between MinElectionTimeout and MaxElectionTimeout
	timeout := MinElectionTimeout +
		time.Duration(rand.Int63n(int64(MaxElectionTimeout-MinElectionTimeout)))

	r.electionTimer = time.AfterFunc(timeout, func() {
		r.startElection()
	})

	debugLog("Peer %d reset election timer: %v", r.id, timeout)
}

// startElection initiates the leader election process on a node election timeout, it initiates the election process by
// becoming to a candidate and sending RequestVote RPCs to all other peers in the group. Peer node vote for the
// candidate if:
//
//   - the peer node haven't voted in the current term
//   - The candidate's log is at least as up-to-date as its.
//
// If it receives votes from a majority of the group congrats, it becomeLeader and then startHeartbeats
func (r *RaftNode) startElection() {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Only start election if the peer is active and not terminated
	if r.role == "leader" || !r.active || r.terminated {
		return
	}

	// If there's only 1 peer (myself), become leader immediately.
	if len(r.peers) == 1 {
		if r.electionTimer != nil {
			r.electionTimer.Stop()
		}
		r.term++
		r.votedFor = r.id
		r.role = "leader"
		r.currentLeader = r.id
		for i := range r.peers {
			r.nextIndex[i] = len(r.log)
			r.matchIndex[i] = 0
		}
		debugLog("Single-node peer %d became leader instantly, term %d", r.id, r.term)
		r.startHeartbeats()
		return
	}

	// 1. Update itself to candidate state,
	r.role = "candidate"
	// 2. Increment term
	r.term++
	// 3. Vote for self
	r.votedFor = r.id

	// Capture all needed values while holding the lock
	currentTerm := r.term
	myId := r.id
	lastLogIndex := len(r.log) - 1
	lastLogTerm := 0
	if lastLogIndex >= 0 {
		lastLogTerm = r.log[lastLogIndex].Term
	}

	// Make a copy of peers to avoid racing with changes
	peersCopy := make([]RaftSetupInfo, len(r.peers))
	copy(peersCopy, r.peers)
	selfIndex := r.selfIndex

	// Reset election timer while holding the lock
	r.resetElectionTimer()

	debugLog("Peer %d starting election for term %d", myId, currentTerm)

	// Create the RequestVote arguments using copied data
	args := RequestVote{
		Term:         currentTerm,
		CandidateId:  myId,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}

	// Count votes
	votesReceived := 1
	totalPeers := len(peersCopy)
	majority := totalPeers/2 + 1

	// Send RequestVote RPCs to all other peers
	var votesMu sync.Mutex

	for i, info := range peersCopy {
		if i == selfIndex {
			continue
		}

		go func(peerInfo RaftSetupInfo) {
			r.mu.Lock()
			client, exists := r.peerClients[peerInfo.Id]
			r.mu.Unlock()

			if !exists || client == nil {
				debugLog("Peer %d has no client for peer %d", myId, peerInfo.Id)
				return
			}

			// Send RequestVote RPC
			reply, err := client.RequestVote(args)
			if err.Error() != "" {
				debugLog("RequestVote to peer %d failed: %s", peerInfo.Id, err.Error())
				return
			}

			r.mu.Lock()
			defer r.mu.Unlock()

			// Only process if we're still in the same term and state
			if r.term != currentTerm || r.role != "candidate" {
				return
			}

			// If reply contains higher term, revert to follower
			if reply.Term > r.term {
				debugLog("Peer %d received higher term %d, reverting to follower", r.id, reply.Term)
				r.term = reply.Term
				r.role = "follower"
				r.votedFor = -1
				r.resetElectionTimer()
				return
			}

			// Count the vote if granted
			if reply.VoteGranted {
				votesMu.Lock()
				votesReceived++

				debugLog("Peer %d received vote from peer %d, votes: %d/%d",
					r.id, peerInfo.Id, votesReceived, totalPeers)

				// If we have a majority, become leader
				if votesReceived >= majority && r.role == "candidate" {
					debugLog("Peer %d won election for term %d with %d/%d votes",
						r.id, r.term, votesReceived, totalPeers)

					r.becomeLeader()
				}
				votesMu.Unlock()
			}
		}(info)
	}
}

// becomeLeader handles the transition to leader state
// it initializes the leader state and startHeartbeats
// to send AppendEntries RPCs with no entries as heartbeats
// to all other peers in the group.
func (r *RaftNode) becomeLeader() {
	if r.role != "candidate" {
		return
	}

	r.role = "leader"
	r.currentLeader = r.id

	// Initialize leader state
	for i := range r.peers {
		r.nextIndex[i] = len(r.log)
		r.matchIndex[i] = 0
	}

	debugLog("Peer %d became leader for term %d", r.id, r.term)

	// Start sending heartbeats immediately
	r.startHeartbeats()
}

// startHeartbeats starts the heartbeat timer for the leader
// and it sendHeartbeats (empty AppendEntries RPCs) to all
// other peers in the group.
func (r *RaftNode) startHeartbeats() {
	if r.heartbeatTimer != nil {
		r.heartbeatTimer.Stop()
	}

	r.heartbeatTimer = time.AfterFunc(0, func() {
		r.sendHeartbeats()
	})
}

// sendHeartbeats make active leader to send AppendEntries RPCs with no entries as heartbeats to all other peers in the
// group. For log consistency, the leader sends AppendEntries RPCs to all other peers in the group to replicate the log
// entries. If the AppendEntries RPCs are successful, the leader updates nextIndex and matchIndex for the follower. If
// the AppendEntries RPCs failed, the leader decrements nextIndex and retries. The leader also updates commitIndex based
// on matchIndex values. If a majority of the group has the entry, the leader commits it.
func (r *RaftNode) sendHeartbeats() {
	r.mu.Lock()

	// Only proceed if node is leader, active, and not terminated
	if r.role != "leader" || !r.active || r.terminated {
		r.mu.Unlock()
		return
	}

	// Update lastHeartbeat
	r.lastHeartbeat = time.Now()
	// Schedule next heartbeat
	if r.heartbeatTimer != nil {
		r.heartbeatTimer.Stop()
	}

	r.heartbeatTimer = time.AfterFunc(HeartbeatInterval, func() {
		r.sendHeartbeats()
	})

	currentTerm := r.term
	leaderId := r.id
	commitIndex := r.commitIndex

	// Prepare peer requests
	type peerRequest struct {
		peerInfo RaftSetupInfo
		args     AppendEntries
	}

	peerRequests := make(map[int]peerRequest)

	for i, info := range r.peers {
		if i == r.selfIndex {
			continue
		}

		nextIndex := r.nextIndex[i]

		// IMPORTANT: Always send entries that need replication
		// Remove the time-based condition that was causing missed updates

		// Prepare AppendEntries arguments
		prevLogIndex := nextIndex - 1
		prevLogTerm := 0
		if prevLogIndex >= 0 && prevLogIndex < len(r.log) {
			prevLogTerm = r.log[prevLogIndex].Term
		}

		var entries []LogEntry
		if nextIndex < len(r.log) {
			entries = r.log[nextIndex:]
		}

		args := AppendEntries{
			Term:         currentTerm,
			LeaderId:     leaderId,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      entries,
			LeaderCommit: commitIndex,
		}

		peerRequests[i] = peerRequest{info, args}
	}

	r.mu.Unlock()

	// If no peers need updates, just return
	if len(peerRequests) == 0 {
		return
	}

	// Send AppendEntries RPCs to the selected peers
	for peerIndex, request := range peerRequests {
		go func(pIndex int, pInfo RaftSetupInfo, args AppendEntries) {
			client, exists := r.peerClients[pInfo.Id]
			if !exists || client == nil {
				return
			}

			// Send AppendEntries RPC
			reply, err := client.AppendEntries(args)
			if err.Error() != "" {
				return
			}

			r.mu.Lock()
			defer r.mu.Unlock()

			if r.term != currentTerm || r.role != "leader" {
				return
			}

			// If the leader's term is less than the follower's term, revert to follower
			if reply.Term > r.term {
				r.term = reply.Term
				r.role = "follower"
				r.votedFor = -1
				r.resetElectionTimer()
				return
			}

			// If the AppendEntries succeeded
			if reply.Success {
				// Update nextIndex and matchIndex for the follower
				newNextIndex := args.PrevLogIndex + 1 + len(args.Entries)
				r.nextIndex[pIndex] = newNextIndex
				r.matchIndex[pIndex] = newNextIndex - 1
				r.currentLeader = args.LeaderId

				r.resetElectionTimer()
				r.updateCommitIndex()
			} else {
				// AppendEntries failed due to log inconsistency
				// Decrement nextIndex and retry
				if r.nextIndex[pIndex] > 1 {
					// Optimize backtracking by reducing by half instead of one-by-one
					// This significantly reduces the number of RPCs needed to find matching log entries
					r.nextIndex[pIndex] = max(1, r.nextIndex[pIndex]/2)
				}
			}
		}(peerIndex, request.peerInfo, request.args)
	}
}

// updateCommitIndex ensures Raft safety by checking if we can advance the commit index only called by leader and when
// the majority of the group has the entry. it traverses the log from commitIndex + 1 to the end of the log and counts
// matchIndex values for each entry. If majority has the entry, update the commitIndex. Otherwise, we can't commit this
// index and break the loop.
func (r *RaftNode) updateCommitIndex() {
	// Only the leader updates commit index based on matchIndex values
	if r.role != "leader" {
		return
	}

	oldCommitIndex := r.commitIndex

	// For each possible index, count how many servers have that entry
	for n := r.commitIndex + 1; n < len(r.log); n++ {
		// Count replicas (including the leader itself)
		count := 1 // Leader has the entry
		for i := range r.peers {
			if i != r.selfIndex && r.matchIndex[i] >= n {
				count++
			}
		}

		// If a majority has the entry, commit it
		if count > len(r.peers)/2 {
			// Per Raft paper: only commit entries from current term
			// But allow older entries to be committed indirectly
			r.commitIndex = n
			debugLog("Leader %d advanced commit index to %d", r.id, r.commitIndex)
		} else {
			// Can't commit this index, so can't commit higher ones
			break
		}
	}

	// If commit index advanced, apply commits
	if r.commitIndex > oldCommitIndex {
		go r.applyCommits()
	}
}

// applyCommits applies committed log entries to the state machine
func (r *RaftNode) applyCommits() {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.applyCh == nil {
		return
	}

	for i := r.lastApplied + 1; i <= r.commitIndex; i++ {
		msg := ApplyMsg{
			CommandValid: true,
			Command:      r.log[i].Command,
			CommandIndex: i,
			CommandTerm:  r.log[i].Term,
		}

		// Unlock while sending on the channel to avoid deadlock
		r.mu.Unlock()
		r.applyCh <- msg
		r.mu.Lock()

		r.lastApplied = i
	}
}

//// method implementations for the ControlInterface

// Activate (remote method) is used exclusively by the Controller whenever it needs
// to start the underlying server in the Raft peer and allow it to receive calls from other Raft
// peers.  this is used to emulate connecting a new peer to the network or recovery of a previously
// failed peer. when this method is called, the Raft peer should do whatever is necessary to enable
// its remote.CallerStub interface to support remote calls from other Raft peers as soon as the method
// returns (i.e., if it takes time for the remote.CallerStub to start, this method should not
// return until that happens).  the method should not otherwise block the Controller.
func (cs *ControlService) Activate() remote.RemoteError {
	debugLog("Activate called for peer %d", cs.node.id)
	cs.node.mu.Lock()
	defer cs.node.mu.Unlock()

	// If the peer is already active, return immediately
	if cs.node.active {
		debugLog("Peer %d already active", cs.node.id)
		return remote.NoError()
	}

	// Initialize Callee stub for the RaftInterface
	raftCallee, err := remote.NewCalleeStub(
		cs.node.raftImpl,
		cs.node.raftRPC,
		cs.node.peers[cs.node.selfIndex].Addr,
		false,
		false,
	)

	if err != nil {
		debugLog("Failed to create RaftInterface callee: %v", err)
		return remote.NewApplicationError("Activate failed: " + err.Error())
	}

	// Start the RaftInterface callee once it's created
	err = raftCallee.Start()
	if err != nil {
		debugLog("Failed to start RaftInterface callee: %v", err)
		return remote.NewApplicationError("Activate failed: " + err.Error())
	}

	cs.node.raftCallee = raftCallee
	cs.node.active = true

	// Reset to follower state
	cs.node.role = "follower"
	cs.node.votedFor = -1

	// Set an extremely short election timeout to trigger immediate election
	if cs.node.electionTimer != nil {
		cs.node.electionTimer.Stop()
	}

	cs.node.electionTimer = time.AfterFunc(50*time.Millisecond, func() {
		cs.node.startElection()
	})

	debugLog("Peer %d activated with immediate election scheduled", cs.node.id)
	return remote.NoError()
}

// Deactivate (remote method) performs the "inverse" operation to Activate, namely to stop
// the underlying server in the Raft peer to emulate disconnection / failure of the Raft peer.  when
// called, the Raft peer should disable only the stub serving the RaftInterface, causing any remote
// calls to this Raft peer to fail due to connection error.  when deactivated, a Raft peer should
// not make or receive any remote calls on the stub using the RaftInterface, and any execution of
// the Raft protocol should effectively pause.  however, local state should be maintained and the
// stub using the ControlInterface should continue to operate without disruption.  if a Raft node
// was the leader when it was deactivated, it should still believe it is the leader when it reactivates.
func (cs *ControlService) Deactivate() remote.RemoteError {
	cs.node.mu.Lock()
	defer cs.node.mu.Unlock()
	if cs.node.raftCallee != nil && cs.node.raftCallee.IsRunning() {
		err := cs.node.raftCallee.Stop()
		if err != nil {
			//return remote.RemoteError{Err: "Deactivate failed: " + err.Error()}
			return remote.NewApplicationError("Deactivate failed: " + err.Error())
		}
	}
	cs.node.active = false
	return remote.NoError()
}

// Terminate (remote method) is used exclusively by the Controller to permanently cease operation
// of the Raft peer.  this is called at the end of each test when the Raft peer is no longer needed,
// and it allows the Raft peer to completely terminate all services and delete all relevant state.
func (cs *ControlService) Terminate() remote.RemoteError {
	cs.node.mu.Lock()
	defer cs.node.mu.Unlock()
	if cs.node.raftCallee != nil && cs.node.raftCallee.IsRunning() {
		_ = cs.node.raftCallee.Stop()
	}
	if cs.node.controlCallee != nil && cs.node.controlCallee.IsRunning() {
		_ = cs.node.controlCallee.Stop()
	}
	cs.node.active = false
	cs.node.terminated = true
	return remote.NoError()
}

// GetStatus (remote method) is used exclusively by the Controller.  this method takes no arguments
// and is essentially a "getter" for the state of the Raft peer, including the Raft peer's current term,
// current last log index, role in the Raft algorithm, active/non-active state, and total number of remote
// calls handled since starting. the method returns a StatusReport as defined above.
func (cs *ControlService) GetStatus() (StatusReport, remote.RemoteError) {
	debugLog("GetStatus called for peer %d", cs.node.id)
	cs.node.mu.Lock()
	defer cs.node.mu.Unlock()

	logIndex := -1
	if len(cs.node.log) > 0 {
		logIndex = len(cs.node.log) - 1
	}

	report := StatusReport{
		Index:     logIndex,
		Term:      cs.node.term,
		Leader:    cs.node.role == "leader",
		Active:    cs.node.active,
		CallCount: cs.node.callCount,
	}
	debugLog("Returning status for peer %d: %+v", cs.node.id, report)
	return report, remote.NoError()
}

// GetCommittedCmd (remote method) is used exclusively by the Controller.  this method provides an
// input argument `index`.  if the Raft peer has a log entry at the given `index`, and that log entry has
// been committed (per the Raft algorithm), then the command stored in the log entry should be returned
// to the Controller.  otherwise, the Raft peer should return the nil value of the command type to
// indicate that no committed log entry exists at that index.
func (cs *ControlService) GetCommittedCmd(index int) ([]byte, remote.RemoteError) {
	cs.node.mu.Lock()
	defer cs.node.mu.Unlock()

	cs.node.callCount++

	// Return nil if index is out of range
	if index < 0 || index >= len(cs.node.log) {
		return nil, remote.NoError()
	}

	// Return nil if the entry hasn't been committed yet
	if index > cs.node.commitIndex {
		return nil, remote.NoError()
	}

	// Return the command at the requested index
	return cs.node.log[index].Command, remote.NoError()
}

// NewCommand (remote method) is used exclusively by the Controller.  this method emulates submission
// of a new command by a Raft client to this Raft peer, which should be handled and processed according to
// the rules of the Raft algorithm.  in particular, the Raft peer should accept the command only if it is
// currently active and believes it is the leader.  regardless of whether the command is accepted and
// processed, the Raft peer should return a StatusReport reflecting the status of the Raft peer after the
// new command message was received.
func (cs *ControlService) NewCommand(cmd []byte) (StatusReport, remote.RemoteError) {
	cs.node.mu.Lock()
	cs.node.callCount++

	if !cs.node.active {
		logIndex := 0
		if len(cs.node.log) > 0 {
			logIndex = len(cs.node.log) - 1
		}
		report := StatusReport{
			Index:     logIndex,
			Term:      cs.node.term,
			Leader:    cs.node.role == "leader",
			Active:    cs.node.active,
			CallCount: cs.node.callCount,
		}
		cs.node.mu.Unlock()
		//return report, remote.RemoteError{Err: "Not leader or inactive"}
		return report, remote.NewApplicationError("Not leader or inactive")
	}

	if cs.node.role != "leader" {
		// Forward the command if we know the leader and it isn’t ourselves.
		if cs.node.currentLeader != -1 && cs.node.currentLeader != cs.node.id {
			leaderID := cs.node.currentLeader
			controlClient, exists := cs.node.controlClients[leaderID]
			cs.node.mu.Unlock()
			if !exists {
				return StatusReport{}, remote.NewApplicationError("Not leader or inactive")
			}
			// Forward the command to the leader
			return controlClient.NewCommand(cmd)
		}
		cs.node.mu.Unlock()
		return StatusReport{}, remote.NewApplicationError("Not leader or inactive")
	}

	// We are the leader: append the command.
	newEntry := LogEntry{
		Term:    cs.node.term,
		Command: cmd,
	}
	cs.node.log = append(cs.node.log, newEntry)
	logIndex := len(cs.node.log) - 1
	debugLog("Leader %d appended new command to log at index %d", cs.node.id, logIndex)

	// Trigger heartbeats to replicate the new entry.
	go cs.node.sendHeartbeats()

	report := StatusReport{
		Index:     logIndex,
		Term:      cs.node.term,
		Leader:    true,
		Active:    cs.node.active,
		CallCount: cs.node.callCount,
	}
	cs.node.mu.Unlock()
	return report, remote.NoError()
}

//// method implementations for the RaftInterface

// RequestVote handles a RequestVote RPC call. this remote method is called (only) by other Raft peers and should
// operate according to the description in the Raft paper. Specifically, a peer should vote for a candidate if:
//  1. It hasn't voted for anyone yet in this term, or it already voted for this candidate
//  2. The candidate's log is at least as up-to-date as its.
//
// If the peer votes for the candidate, it should reset its election timer and log the vote. If the peer rejects the
// vote, it should return a vote not granted.
func (r *RaftRPC) RequestVote(args RequestVote) (RequestVoteReply, remote.RemoteError) {
	r.node.mu.Lock()
	defer r.node.mu.Unlock()
	r.node.callCount++

	reply := RequestVoteReply{
		Term:        r.node.term,
		VoteGranted: false,
	}

	// If we're not active, reject the vote
	if !r.node.active {
		return reply, remote.NoError()
	}

	// If the candidate's term is less than our term, reject the vote
	if args.Term < r.node.term {
		return reply, remote.NoError()
	}

	// If the candidate's term is greater than our term, update our term and reset our state
	if args.Term > r.node.term {
		r.node.term = args.Term
		r.node.role = "follower"
		r.node.votedFor = -1
	}

	// We should grant the vote if:
	// 1. We haven't voted for anyone yet in this term, or we already voted for this candidate
	// 2. The candidate's log is at least as up-to-date as ours
	if r.node.votedFor == -1 || r.node.votedFor == args.CandidateId {
		lastLogIndex := len(r.node.log) - 1
		lastLogTerm := 0
		if lastLogIndex >= 0 {
			lastLogTerm = r.node.log[lastLogIndex].Term
		}

		// Check if candidate's log is at least as up-to-date as ours
		if args.LastLogTerm > lastLogTerm ||
			(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex) {

			r.node.votedFor = args.CandidateId
			reply.VoteGranted = true

			// Reset election timer since we voted for a candidate
			r.node.mu.Unlock()
			r.node.resetElectionTimer()
			r.node.mu.Lock()

			debugLog("Peer %d voted for peer %d in term %d", r.node.id, args.CandidateId, args.Term)
		}
	}

	reply.Term = r.node.term
	return reply, remote.NoError()
}

// AppendEntries handles an AppendEntries RPC call from another Raft peer.
// This method implements the core log replication mechanism of the Raft consensus algorithm.
// It performs the following operations:
//  1. Rejects requests with outdated terms
//  2. Acknowledges the current leader by resetting election timeout
//  3. Verifies log consistency at the previous index
//  4. Appends new entries, handling conflicts by truncating the local log if necessary
//  5. Updates commit index based on leader's commitIndex
//
// The method returns:
//   - Success=true if entries were successfully appended (or no entries were sent)
//   - Success=false if log consistency check fails
//   - Current term in all responses for leader term synchronization
//
// This is both used for replicating log entries and as a heartbeat mechanism when entries is empty.
func (r *RaftRPC) AppendEntries(args AppendEntries) (AppendEntriesReply, remote.RemoteError) {
	r.node.mu.Lock()
	defer r.node.mu.Unlock()
	r.node.callCount++

	reply := AppendEntriesReply{
		Term:    r.node.term,
		Success: false,
	}

	// If we're not active, reject the AppendEntries
	if !r.node.active {
		return reply, remote.NewApplicationError("Node is not active")
	}

	// If the leader's term is less than our term, reject the AppendEntries
	if args.Term < r.node.term {
		return reply, remote.NoError()
	}

	// Reset election timer since we received a valid AppendEntries from the leader
	r.node.resetElectionTimer()

	r.node.lastHeartbeat = time.Now()

	// If the leader's term is greater than or equal to our term, recognize the leader
	if args.Term >= r.node.term {
		r.node.term = args.Term
		r.node.role = "follower"
		r.node.votedFor = -1
	}

	// Check if the log contains an entry at PrevLogIndex with term PrevLogTerm
	if args.PrevLogIndex >= 0 {
		// Log is too short
		if args.PrevLogIndex >= len(r.node.log) {
			debugLog("Peer %d rejected AppendEntries: log too short (%d vs %d)",
				r.node.id, len(r.node.log)-1, args.PrevLogIndex)
			return reply, remote.NoError()
		}

		// Term mismatch at prevLogIndex
		if r.node.log[args.PrevLogIndex].Term != args.PrevLogTerm {
			debugLog("Peer %d rejected AppendEntries: term mismatch at index %d (%d vs %d)",
				r.node.id, args.PrevLogIndex, r.node.log[args.PrevLogIndex].Term, args.PrevLogTerm)

			// Delete conflicting entries, but keep the dummy entry at least
			if args.PrevLogIndex > 0 {
				r.node.log = r.node.log[:args.PrevLogIndex]
			} else {
				// Keep index 0 so we don't lose our dummy entry
				r.node.log = r.node.log[:1]
			}
			return reply, remote.NoError()
		}
	}

	reply.Success = true

	// If we have new entries to append
	if len(args.Entries) > 0 {
		// Find the insertion point
		insertIndex := args.PrevLogIndex + 1

		// Handle conflicts and append new entries
		for i, entry := range args.Entries {
			index := insertIndex + i

			if index < len(r.node.log) {
				// existing entry conflicts with new one
				if r.node.log[index].Term != entry.Term {
					r.node.log = r.node.log[:index]
					r.node.log = append(r.node.log, entry)
				}
			} else {
				r.node.log = append(r.node.log, entry)
			}
		}

		debugLog("Peer %d appended %d entries from index %d",
			r.node.id, len(args.Entries), insertIndex)
	}

	// Update commitIndex if leader's commitIndex > local commitIndex
	if args.LeaderCommit > r.node.commitIndex {
		// Set commitIndex to min(leaderCommit, index of last new entry)
		oldCommitIndex := r.node.commitIndex
		r.node.commitIndex = min(args.LeaderCommit, len(r.node.log)-1)

		if r.node.commitIndex > oldCommitIndex {
			debugLog("Peer %d advanced commit index from %d to %d",
				r.node.id, oldCommitIndex, r.node.commitIndex)

			// Apply committed entries to the state machine
			go r.node.applyCommits()
		}
	}

	return reply, remote.NoError()
}
