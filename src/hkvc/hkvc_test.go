package hkvc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"net/http"
	"raft-k8s/src/remote" // feel free to change to any path ending with `remote`
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const WaitForRaft time.Duration = 2 * time.Second

//
// Utility functions used by tests
//

// utility function for randomly choosing k values from {0, ... , N-1}
func randomSubset(N, k int) []int {
	var i int = 0
	if k == N { // special case where the subset is the entire set
		s := make([]int, k)
		for i := range k {
			s[i] = i
		}
		return s
	}

	// this could be optimized by treating k > N/2 separately, but ...
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	m := make(map[int]bool)
	for i < k {
		r := rng.Intn(N)
		if !m[r] {
			m[r] = true
			i++
		}
	}
	return slices.Collect(maps.Keys(m))
}

// helper utility for checking whether given []string are the same, though
// not necessarily in the same order
func sameStringSlices(one, two []string) bool {
	if len(one) != len(two) {
		return false
	}
	for _, s := range one {
		if !slices.Contains(two, s) {
			return false
		}
	}
	return true
}

// helper utility for POSTing a client message to an http endpoint and
// populating the expected response type or returning an error response.
// `endpoint` arg is expected to include the leading `/` character.
// return standard error type if intermediate steps fail.
func getResponse(ip string, port int, endpoint string, msg []byte, v any) (int, *HKVCErrorResponse, error) {
	url := "http://" + ip + ":" + strconv.Itoa(port) + endpoint
	resp, eP := http.Post(url, "application/json", bytes.NewBuffer(msg))
	if eP != nil {
		return -1, nil, errors.New("Error sending http request in getResponse:" + eP.Error())
	}

	code := resp.StatusCode
	byts, eI := io.ReadAll(resp.Body)
	if eI != nil {
		return -1, nil, errors.New("Error decoding " + endpoint + " response in getResponse:" + eI.Error())
	}
	resp.Body.Close()
	str := string(byts)

	d := json.NewDecoder(strings.NewReader(str))
	d.DisallowUnknownFields()

	if strings.Contains(str, "error_type") {
		e := &HKVCErrorResponse{}
		if eED := d.Decode(e); eED != nil {
			return code, nil, errors.New("Error decoding " + endpoint + " error response in getResponse:" + eED.Error())
		}
		return code, e, nil
	}
	if eSD := d.Decode(v); eSD != nil {
		return code, nil, errors.New("Error decoding " + endpoint + " success response in getResponse:" + eSD.Error())
	}
	return code, nil, nil
}

//
// HKVC data structures, builder, and methods used by tests
//

type HKVCController struct {
	t           *testing.T              // allow HKVCController to affect test
	clusterSize int                     // total #participants in HKVC cluster
	nAddlGroups int                     // number of Raft groups beyond the base group (w/ everyone)
	groupSize   int                     // #participants in each addl Raft group
	basePort    int                     // starting CalleeStub port number, +1 for each subsequent interface
	stubs       []*HKVCControlInterface // stubs for communicating with cluster participants
	raftGroups  map[int][]int           // static collection of raft groups, created by HKVCController
	setupInfo   []HKVCSetupInfo         // id and port information sent to all participants
}

// create a HKVCController to facilitate tests
//
//	-- clSize: number of cluster participants
//	-- addlGroups: number of Raft groups beyond base "everyone" group
//	-- grSize: size of all additional groups
func NewHKVCController(t *testing.T, clSize, addlGroups, grSize int) *HKVCController {
	ctrl := &HKVCController{}
	ctrl.t = t
	ctrl.clusterSize = clSize
	ctrl.nAddlGroups = addlGroups
	ctrl.groupSize = grSize
	ctrl.stubs = make([]*HKVCControlInterface, clSize)
	ctrl.basePort = 20000 + rand.Intn(10000)
	ctrl.setupInfo = make([]HKVCSetupInfo, clSize)

	// create base group of sizes clSize, plus addlGroups each of size grSize
	ctrl.raftGroups = make(map[int][]int)
	groupIDs := randomSubset(254, addlGroups)         // additional groupIDs will be in [1, 255], because +1 below
	ctrl.raftGroups[0] = randomSubset(clSize, clSize) // everyone is in the base group with groupID = 0
	for i := range addlGroups {
		ctrl.raftGroups[groupIDs[i]+1] = randomSubset(clSize, grSize) // raft group managing a shard
	}
	// generate unique IDs and sequential addresses for all Raft peers
	ids := randomSubset(65000, clSize)
	for i := range clSize {
		raftGroupAddrs := make(map[int]string)
		raftGroupAddrs[0] = "localhost:" + strconv.Itoa(ctrl.basePort+(3+addlGroups)*i+2)
		for j := range addlGroups {
			raftGroupAddrs[groupIDs[j]+1] = "localhost:" + strconv.Itoa(ctrl.basePort+(3+addlGroups)*i+3+j)
		}
		ctrl.setupInfo[i] = HKVCSetupInfo{
			Id:          ids[i],
			ClientAddr:  "localhost:" + strconv.Itoa(ctrl.basePort+(3+addlGroups)*i),
			ControlAddr: "localhost:" + strconv.Itoa(ctrl.basePort+(3+addlGroups)*i+1),
			RaftAddrs:   raftGroupAddrs,
		}
	}

	for i := range clSize {
		go NewHKVCParticipant(ctrl.setupInfo, i, ctrl.raftGroups)
		ctrl.stubs[i] = &HKVCControlInterface{}
		err := remote.CallerStubCreator(ctrl.stubs[i], ctrl.setupInfo[i].ControlAddr, false, false)
		if err != nil {
			ctrl.t.Fatalf("Cannot create HKVCController stub for HKVC participant: %s", err.Error())
		}
	}

	// register a cleanup function to tell all participants to shut down
	t.Cleanup(func() {
		for i := range ctrl.clusterSize {
			ctrl.stubs[i].Terminate()
		}
	})

	// wait to spin up all participants, then activate them all
	time.Sleep(2 * time.Second)
	for i := range ctrl.clusterSize {
		ctrl.connect(i)
	}
	// wait again for Raft to stabilize
	time.Sleep(WaitForRaft)

	return ctrl
}

// (re)connect a cluster participant by telling it to (re)start its Raft and client interfaces
func (ctrl *HKVCController) connect(i int) {
	for {
		re := ctrl.stubs[i].Activate()
		if re.Error() == "" {
			break
		}
	}
}

// disconnect a cluster participant by telling it to stop its Raft and client interfaces
func (ctrl *HKVCController) disconnect(i int) {
	for {
		re := ctrl.stubs[i].Deactivate()
		if re.Error() == "" {
			break
		}
	}
}

// get the current leader and commit index of raft group identified by groupID parameter, if there is a leader
func (ctrl *HKVCController) getGroupLeaderCommit(groupID int) (int, int) {
	group, exists := ctrl.raftGroups[groupID]
	if !exists {
		return -1, -1
	}

	for _, idx := range group {
		sr, re := ctrl.stubs[idx].GetStatus()
		if re.Error() != "" {
			fmt.Println("warning: remote call GetStatus failed -- " + re.Error())
			continue
		}
		if sr.Active && sr.GroupLeader[groupID] {
			if commit, exists := sr.GroupCommit[groupID]; exists {
				return idx, commit
			} else {
				return idx, -1
			}
		}
	}
	return -1, -1
}

//
// Checkpoint tests start here !!!
//

// test handling of invalid messages to client interface
func TestCheckpoint_ClientArgs(t *testing.T) {
	clusterSize := 1
	ctrl := NewHKVCController(t, clusterSize, 0, 0)

	fmt.Print("Checking error responses by list endpoint ... ")
	lr := ListResponse{}

	p, e := json.Marshal(DirectoryRequest{Directory: "", SeqNumber: 0})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err := getResponse("localhost", ctrl.basePort, "/list", p, &lr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("List endpoint accepted empty directory request or returned incorrect error type")
	}

	p, e = json.Marshal(DirectoryRequest{Directory: "dir", SeqNumber: 1})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/list", p, &lr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("List endpoint accepted directory with no leading / or returned incorrect error type")
	}

	p, e = json.Marshal(DirectoryRequest{Directory: "/dir:name", SeqNumber: 2})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/list", p, &lr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("List endpoint accepted directory with : or returned incorrect error type")
	}

	p, e = json.Marshal(DirectoryRequest{Directory: "/dir", SeqNumber: 3})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/list", p, &lr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != DirNotFoundError || rc != http.StatusNotFound {
		t.Fatal("List endpoint accepted non-existent directory or returned incorrect error type")
	}

	fmt.Println("ok")

	fmt.Print("Checking error responses by get_metadata endpoint ... ")
	mr := MetadataResponse{}

	p, e = json.Marshal(KeyRequest{Directory: "", Key: "key", SeqNumber: 4})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/get_metadata", p, &mr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Get-metadata endpoint accepted empty directory request or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "/dir", Key: "", SeqNumber: 5})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/get_metadata", p, &mr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Get-metadata endpoint accepted empty key or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "dir", Key: "key", SeqNumber: 6})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/get_metadata", p, &mr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Get-metadata endpoint accepted directory with no leading / or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "/dir:name", Key: "key", SeqNumber: 7})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/get_metadata", p, &mr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Get-metadata endpoint accepted directory with : or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "/dir", Key: "key", SeqNumber: 8})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/get_metadata", p, &mr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != DirNotFoundError || rc != http.StatusNotFound {
		t.Fatal("Get-metadata endpoint accepted non-existent directory or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "/", Key: "key", SeqNumber: 9})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/get_metadata", p, &mr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != KeyNotFoundError || rc != http.StatusNotFound {
		t.Fatal("Get-metadata endpoint accepted non-existent key or returned incorrect error type")
	}

	fmt.Println("ok")

	fmt.Print("Checking error responses by get endpoint ... ")
	kvm := KeyValueMessage{}

	p, e = json.Marshal(KeyRequest{Directory: "", Key: "key", SeqNumber: 10})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/get", p, &kvm)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Get endpoint accepted empty directory request or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "dir", Key: "key", SeqNumber: 11})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/get", p, &kvm)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Get endpoint accepted directory with no leading / or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "/dir:name", Key: "key", SeqNumber: 12})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/get", p, &kvm)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Get endpoint accepted directory with : or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "/dir", Key: "key", SeqNumber: 13})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/get", p, &kvm)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != DirNotFoundError || rc != http.StatusNotFound {
		t.Fatal("Get endpoint accepted non-existent directory or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "/", Key: "key", SeqNumber: 14})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/get", p, &kvm)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != KeyNotFoundError || rc != http.StatusNotFound {
		t.Fatal("Get endpoint accepted non-existent key or returned incorrect error type")
	}

	fmt.Println("ok")

	fmt.Print("Checking error responses by set endpoint ... ")
	ksr := KeySuccessResponse{}

	p, e = json.Marshal(KeyValueMessage{Directory: "", Key: "key", Value: "abcd", SeqNumber: 15})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/set", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Set endpoint accepted empty directory request or returned incorrect error type")
	}

	p, e = json.Marshal(KeyValueMessage{Directory: "dir", Key: "key", Value: "abcd", SeqNumber: 16})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/set", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Set endpoint accepted directory with no leading / or returned incorrect error type")
	}

	p, e = json.Marshal(KeyValueMessage{Directory: "/dir:name", Key: "key", Value: "abcd", SeqNumber: 17})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/set", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Set endpoint accepted directory with : or returned incorrect error type")
	}

	p, e = json.Marshal(KeyValueMessage{Directory: "/dir", Key: "key", Value: "abcd", SeqNumber: 18})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/set", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != DirNotFoundError || rc != http.StatusNotFound {
		t.Fatal("Set endpoint accepted non-existent directory or returned incorrect error type")
	}

	fmt.Println("ok")

	fmt.Print("Checking error responses by create endpoint ... ")

	p, e = json.Marshal(KeyRequest{Directory: "", Key: "key", SeqNumber: 19})
	if e != nil {
		t.Fatal("Error encoding create request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/create", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Create endpoint accepted empty directory request or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "dir", Key: "key", SeqNumber: 20})
	if e != nil {
		t.Fatal("Error encoding create request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/create", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Create endpoint accepted directory with no leading / or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "/dir:name", Key: "key", SeqNumber: 21})
	if e != nil {
		t.Fatal("Error encoding create request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/create", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Create endpoint accepted directory with : or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "/dir", Key: "key", SeqNumber: 22})
	if e != nil {
		t.Fatal("Error encoding create request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/create", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != DirNotFoundError || rc != http.StatusNotFound {
		t.Fatal("Create endpoint accepted non-existent directory or returned incorrect error type")
	}

	fmt.Println("ok")

	fmt.Print("Checking error responses by delete endpoint ... ")

	p, e = json.Marshal(KeyRequest{Directory: "", Key: "key", SeqNumber: 23})
	if e != nil {
		t.Fatal("Error encoding delete request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/delete", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Delete endpoint accepted empty directory request or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "dir", Key: "key", SeqNumber: 24})
	if e != nil {
		t.Fatal("Error encoding delete request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/delete", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Delete endpoint accepted directory with no leading / or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "/dir:name", Key: "key", SeqNumber: 25})
	if e != nil {
		t.Fatal("Error encoding delete request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/delete", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Delete endpoint accepted directory with : or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "/dir", Key: "", SeqNumber: 26})
	if e != nil {
		t.Fatal("Error encoding delete request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/delete", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != InvalidError || rc != http.StatusBadRequest {
		t.Fatal("Delete endpoint accepted empty key request or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "/dir", Key: "key", SeqNumber: 27})
	if e != nil {
		t.Fatal("Error encoding delete request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/delete", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != DirNotFoundError || rc != http.StatusNotFound {
		t.Fatal("Delete endpoint accepted non-existent directory or returned incorrect error type")
	}

	p, e = json.Marshal(KeyRequest{Directory: "/", Key: "key", SeqNumber: 28})
	if e != nil {
		t.Fatal("Error encoding delete request: ", e)
	}
	rc, er, err = getResponse("localhost", ctrl.basePort, "/delete", p, &kvm)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != KeyNotFoundError || rc != http.StatusNotFound {
		t.Fatal("Delete endpoint accepted non-existent key or returned incorrect error type")
	}

	fmt.Println("ok")
}

// test setup of cluster nodes and leader response to client
func TestCheckpoint_Initialize(t *testing.T) {
	clusterSize := 3

	fmt.Print("Checking controller creation ... ")
	ctrl := NewHKVCController(t, clusterSize, 0, 0)
	fmt.Println("ok")

	fmt.Print("Checking controller can get participant status ... ")
	_, re := ctrl.stubs[0].GetStatus()
	if re.Error() != "" {
		t.Fatalf("remote error getting status from HKVC participant: %s", re.Error())
	}
	fmt.Println("ok")

	fmt.Print("Checking client can query cluster leader ... ")
	leader, _ := ctrl.getGroupLeaderCommit(0)

	p, e := json.Marshal(DirectoryRequest{Directory: "/", SeqNumber: 0})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err := getResponse("localhost", ctrl.basePort+(3+ctrl.nAddlGroups)*leader, "/list", p, &ListResponse{})
	if err != nil {
		t.Fatal(err)
	}
	if er != nil || rc != http.StatusOK {
		t.Fatal("Response to valid list command returned error type or incorrect status code")
	}
	fmt.Println("ok")
}

// test that non-leader rejects all comments with appropriate errors
func TestCheckpoint_NonLeaderRejects(t *testing.T) {
	clusterSize := 3
	ctrl := NewHKVCController(t, clusterSize, 0, 0)
	leader, _ := ctrl.getGroupLeaderCommit(0)
	nonLeader := (leader + 1) % clusterSize
	nonLeaderClientPort := ctrl.basePort + (3+ctrl.nAddlGroups)*nonLeader

	fmt.Print("Checking non-leader rejects commands with appropriate errors ... ")

	// client submits list request to non-leader
	lr := ListResponse{}
	p, e := json.Marshal(DirectoryRequest{Directory: "/", SeqNumber: 0})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err := getResponse("localhost", nonLeaderClientPort, "/list", p, &lr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != NonLeaderError || rc != http.StatusForbidden {
		t.Fatal("Non-leader accepted list request from client")
	}

	// client submits set request to non-leader
	ksr := KeySuccessResponse{}
	p, e = json.Marshal(KeyValueMessage{Directory: "/", Key: "key", Value: "value", SeqNumber: 1})
	if err != nil {
		t.Fatal(err)
	}
	if e != nil {
		t.Fatal("Error encoding key-value message: ", e)
	}
	rc, er, err = getResponse("localhost", nonLeaderClientPort, "/set", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != NonLeaderError || rc != http.StatusForbidden {
		t.Fatal("Non-leader accepted set request from client")
	}

	// client submits get request to non-leader
	kvm := KeyValueMessage{}
	p, e = json.Marshal(KeyRequest{Directory: "/", Key: "key", SeqNumber: 2})
	if err != nil {
		t.Fatal(err)
	}
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", nonLeaderClientPort, "/get", p, &kvm)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != NonLeaderError || rc != http.StatusForbidden {
		t.Fatal("Non-leader accepted get request from client")
	}

	// client submits get_metadata request to non-leader
	mr := MetadataResponse{}
	p, e = json.Marshal(KeyRequest{Directory: "/", Key: "key", SeqNumber: 3})
	if e != nil {
		t.Fatal("Error encoding directory request: ", e)
	}
	rc, er, err = getResponse("localhost", nonLeaderClientPort, "/get_metadata", p, &mr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != NonLeaderError || rc != http.StatusForbidden {
		t.Fatal("Non-leader accepted get_metadata request from client")
	}

	// client submits create request to non-leader
	p, e = json.Marshal(KeyRequest{Directory: "/", Key: "key", SeqNumber: 4})
	if e != nil {
		t.Fatal("Error encoding create request: ", e)
	}
	rc, er, err = getResponse("localhost", nonLeaderClientPort, "/create", p, &ksr)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != NonLeaderError || rc != http.StatusForbidden {
		t.Fatal("Non-leader accepted create request from client")
	}

	// client submits delete request to non-leader
	kvm = KeyValueMessage{}
	p, e = json.Marshal(KeyRequest{Directory: "/", Key: "key", SeqNumber: 5})
	if e != nil {
		t.Fatal("Error encoding delete request: ", e)
	}
	rc, er, err = getResponse("localhost", nonLeaderClientPort, "/delete", p, &kvm)
	if err != nil {
		t.Fatal(err)
	}
	if er == nil || er.ErrorType != NonLeaderError || rc != http.StatusForbidden {
		t.Fatal("Non-leader accepted delete request from client")
	}

	fmt.Println("ok")
}

// test key-value store creation using set and then validate using list and get
func TestCheckpoint_SetListGetKVStore(t *testing.T) {
	clusterSize := 3
	ctrl := NewHKVCController(t, clusterSize, 0, 0)
	leader, _ := ctrl.getGroupLeaderCommit(0)
	leaderClientPort := ctrl.basePort + (3+ctrl.nAddlGroups)*leader

	fmt.Print("Checking client use of set command to populate a small kv store ... ")
	ksr := KeySuccessResponse{}
	numKeys := 10
	keyList := make([]string, numKeys)
	valueList := make([]string, numKeys)
	for k := range numKeys {
		kvm := KeyValueMessage{
			Directory: "/",
			Key:       "key" + strconv.Itoa(k),
			Value:     "value #" + strconv.Itoa(k),
			SeqNumber: k,
		}
		keyList[k] = kvm.Key
		valueList[k] = kvm.Value
		p, e := json.Marshal(kvm)
		if e != nil {
			t.Fatal("Error encoding key-value message: ", e)
		}
		rc, er, err := getResponse("localhost", leaderClientPort, "/set", p, &ksr)
		if err != nil {
			t.Fatal(err)
		}
		if er != nil || rc != http.StatusCreated {
			t.Fatal("Response to valid set command returned error type or incorrect status code")
		}
	}
	fmt.Println("ok")

	fmt.Print("Checking client can correctly list the created keys ... ")
	lr := ListResponse{}
	pl, el := json.Marshal(DirectoryRequest{Directory: "/", SeqNumber: numKeys})
	if el != nil {
		t.Fatal("Error encoding directory request: ", el)
	}
	rcl, erl, errl := getResponse("localhost", leaderClientPort, "/list", pl, &lr)
	if errl != nil {
		t.Fatal(errl)
	}
	if erl != nil || rcl != http.StatusOK {
		t.Fatal("Response to valid list command returned error type or incorrect status code")
	}
	if !sameStringSlices(lr.List, keyList) || lr.Directory != "/" {
		t.Fatal("List response includes incorrect directory or list of keys")
	}
	fmt.Println("ok")

	fmt.Print("Checking values fetched using set match original values used in set ... ")
	kvm := KeyValueMessage{}
	for k := range numKeys {
		pg, eg := json.Marshal(KeyRequest{Directory: "/", Key: keyList[k], SeqNumber: numKeys + 1 + k})
		if eg != nil {
			t.Fatal("Error encoding get request: ", eg)
		}
		rcg, erg, errg := getResponse("localhost", leaderClientPort, "/get", pg, &kvm)
		if errg != nil {
			t.Fatal(errg)
		}
		if erg != nil || rcg != http.StatusOK {
			t.Fatal("Response to valid get command returned error type or incorrect status code")
		}
		if kvm.Value != valueList[k] {
			t.Fatalf("get response for k=%d does not contain value in set request", k)
		}
	}
	fmt.Println("ok")
}

//
// Final tests start here !!!
//

// test correct handling of duplicate and out-of-order client commands
func TestFinal_ClientSequencing(t *testing.T) {
	clusterSize := 3
	ctrl := NewHKVCController(t, clusterSize, 0, 0)
	leader, _ := ctrl.getGroupLeaderCommit(0)
	leaderClientPort := ctrl.basePort + (3+ctrl.nAddlGroups)*leader

	fmt.Print("Checking for correct handling of commands with repeated sequence number ... ")
	// create a few initial keys to work with
	ksr := KeySuccessResponse{}
	numKeys := 3
	keyList := make([]string, numKeys)
	for k := range numKeys {
		kvm := KeyValueMessage{
			Directory: "/",
			Key:       "key" + strconv.Itoa(k),
			Value:     "value #" + strconv.Itoa(k),
			SeqNumber: k,
		}
		keyList[k] = kvm.Key
		p, e := json.Marshal(kvm)
		if e != nil {
			t.Fatal("Error encoding key-value message: ", e)
		}
		rc, er, err := getResponse("localhost", leaderClientPort, "/set", p, &ksr)
		if err != nil {
			t.Fatal(err)
		}
		if er != nil || rc != http.StatusCreated {
			t.Fatal("Response to valid set command returned error type or incorrect status code")
		}
	}

	// duplicate of last set message
	pds, eds := json.Marshal(KeyValueMessage{Directory: "/", Key: keyList[2], Value: "value #2", SeqNumber: 2})
	if eds != nil {
		t.Fatal("Error encoding key-value message: ", eds)
	}
	rcds, erds, errds := getResponse("localhost", leaderClientPort, "/set", pds, &ksr)
	if errds != nil {
		t.Fatal(errds)
	}
	if erds != nil || rcds != http.StatusCreated {
		t.Fatal("Response to repeated set command returned error type or incorrect status code")
	}

	// outdated set message
	pos, eos := json.Marshal(KeyValueMessage{Directory: "/", Key: keyList[0], Value: "new value #0", SeqNumber: 0})
	if eos != nil {
		t.Fatal("Error encoding key-value message: ", eos)
	}
	rcos, eros, erros := getResponse("localhost", leaderClientPort, "/set", pos, &ksr)
	if erros != nil {
		t.Fatal(erros)
	}
	if eros == nil || eros.ErrorType != OutOfSequenceError || rcos != http.StatusNotAcceptable {
		t.Fatal("Set endpoint accepted message with old sequence number or returned incorrect error type")
	}

	// issue get commands for the three values we just set
	kvm := KeyValueMessage{}
	numKeys = 3
	for k := range numKeys {
		p, e := json.Marshal(KeyRequest{Directory: "/", Key: keyList[k], SeqNumber: k + 3})
		if e != nil {
			t.Fatal("Error encoding key request message: ", e)
		}
		rc, er, err := getResponse("localhost", leaderClientPort, "/get", p, &kvm)
		if err != nil {
			t.Fatal(err)
		}
		if er != nil || rc != http.StatusOK {
			t.Fatal("Response to valid get command returned error type or incorrect status code")
		}
	}

	// duplicate of last get message
	pdg, edg := json.Marshal(KeyRequest{Directory: "/", Key: keyList[2], SeqNumber: 5})
	if edg != nil {
		t.Fatal("Error encoding key request message: ", edg)
	}
	rcdg, erdg, errdg := getResponse("localhost", leaderClientPort, "/get", pdg, &kvm)
	if errdg != nil {
		t.Fatal(errdg)
	}
	if erdg != nil || rcdg != http.StatusOK {
		t.Fatal("Response to repeated get command returned error type or incorrect status code")
	}

	// outdated get message
	pog, eog := json.Marshal(KeyRequest{Directory: "/", Key: keyList[0], SeqNumber: 3})
	if eog != nil {
		t.Fatal("Error encoding key request message: ", eog)
	}
	rcog, erog, errog := getResponse("localhost", leaderClientPort, "/get", pog, &kvm)
	if errog != nil {
		t.Fatal(errog)
	}
	if erog == nil || erog.ErrorType != OutOfSequenceError || rcog != http.StatusNotAcceptable {
		t.Fatal("Get endpoint accepted message with old sequence number or returned incorrect error type")
	}

	// client sends a list command with fresh sequence number
	lr := ListResponse{}
	pl, el := json.Marshal(DirectoryRequest{Directory: "/", SeqNumber: 7})
	if el != nil {
		t.Fatal("Error encoding directory message: ", el)
	}
	rcl, erl, errl := getResponse("localhost", leaderClientPort, "/list", pl, &lr)
	if errl != nil {
		t.Fatal(errl)
	}
	if erl != nil || rcl != http.StatusOK {
		t.Fatal("Response to valid list command returned error type or incorrect status code")
	}

	// repeat the exact same command
	rclr, erlr, errlr := getResponse("localhost", leaderClientPort, "/list", pl, &lr)
	if errlr != nil {
		t.Fatal(errlr)
	}
	if erlr != nil || rclr != http.StatusOK {
		t.Fatal("Response to repeated list command returned error type or incorrect status code")
	}

	// client sends a list command with old sequence number
	plo, elo := json.Marshal(DirectoryRequest{Directory: "/", SeqNumber: 3})
	if elo != nil {
		t.Fatal("Error encoding directory message: ", elo)
	}
	rclo, erlo, errlo := getResponse("localhost", leaderClientPort, "/list", plo, &lr)
	if errlo != nil {
		t.Fatal(errlo)
	}
	if erlo == nil || erlo.ErrorType != OutOfSequenceError || rclo != http.StatusNotAcceptable {
		t.Fatal("List endpoint accepted message with old sequence number or returned incorrect error type")
	}

	// client sends a get_metadata command with fresh sequence number
	mr := MetadataResponse{}
	pm, em := json.Marshal(KeyRequest{Directory: "/", Key: keyList[1], SeqNumber: 11})
	if em != nil {
		t.Fatal("Error encoding get_metadata request: ", em)
	}
	rcm, erm, errm := getResponse("localhost", leaderClientPort, "/get_metadata", pm, &mr)
	if errm != nil {
		t.Fatal(errm)
	}
	if erm != nil || rcm != http.StatusOK {
		t.Fatal("Response to valid get_metadata command returned error type or incorrect status code")
	}

	// repeat the exact same command
	rcmr, ermr, errmr := getResponse("localhost", leaderClientPort, "/get_metadata", pm, &mr)
	if errmr != nil {
		t.Fatal(errmr)
	}
	if ermr != nil || rcmr != http.StatusOK {
		t.Fatal("Response to repeated get_metadata command returned error type or incorrect status code")
	}

	// client sends a get_metadata command with old sequence number
	pmo, emo := json.Marshal(KeyRequest{Directory: "/", Key: keyList[1], SeqNumber: 8})
	if emo != nil {
		t.Fatal("Error encoding get_metadata request: ", emo)
	}
	rcmo, ermo, errmo := getResponse("localhost", leaderClientPort, "/get_metadata", pmo, &mr)
	if errmo != nil {
		t.Fatal(errmo)
	}
	if ermo == nil || ermo.ErrorType != OutOfSequenceError || rcmo != http.StatusNotAcceptable {
		t.Fatal("Get-metadata endpoint accepted message with old sequence number or returned incorrect error type")
	}

	// client sends a create command with fresh sequence number
	pc, ec := json.Marshal(KeyRequest{Directory: "/", Key: "dir", SeqNumber: 13})
	if ec != nil {
		t.Fatal("Error encoding create request: ", ec)
	}
	rcc, erc, errc := getResponse("localhost", leaderClientPort, "/create", pc, &ksr)
	if errc != nil {
		t.Fatal(errc)
	}
	if erc != nil || rcc != http.StatusCreated {
		t.Fatal("Response to valid create command returned error type or incorrect status code")
	}

	// repeat the exact same command
	rccr, ercr, errcr := getResponse("localhost", leaderClientPort, "/create", pc, &ksr)
	if errcr != nil {
		t.Fatal(errcr)
	}
	if ercr != nil || rccr != http.StatusCreated {
		t.Fatal("Response to repeated create command returned error type or incorrect status code")
	}

	// client sends a create command with old sequence number
	pco, eco := json.Marshal(KeyRequest{Directory: "/", Key: "dir", SeqNumber: 7})
	if eco != nil {
		t.Fatal("Error encoding create request: ", eco)
	}
	rcco, erco, errco := getResponse("localhost", leaderClientPort, "/create", pco, &ksr)
	if errco != nil {
		t.Fatal(errco)
	}
	if erco == nil || erco.ErrorType != OutOfSequenceError || rcco != http.StatusNotAcceptable {
		t.Fatal("Create endpoint accepted message with old sequence number or returned incorrect error type")
	}

	// client sends a delete command with fresh sequence number
	pd, ed := json.Marshal(KeyRequest{Directory: "/", Key: "dir", SeqNumber: 15})
	if ed != nil {
		t.Fatal("Error encoding delete request: ", ed)
	}
	rcd, erd, errd := getResponse("localhost", leaderClientPort, "/delete", pd, &ksr)
	if errd != nil {
		t.Fatal(errd)
	}
	if erd != nil || rcd != http.StatusOK {
		t.Fatal("Response to valid delete command returned error type or incorrect status code")
	}

	// repeat the exact same command
	rcdr, erdr, errdr := getResponse("localhost", leaderClientPort, "/delete", pd, &ksr)
	if errdr != nil {
		t.Fatal(errdr)
	}
	if erdr != nil || rcdr != http.StatusOK {
		t.Fatal("Response to repeated delete command returned error type or incorrect status code")
	}

	// client sends a delete command with old sequence number
	pdo, edo := json.Marshal(KeyRequest{Directory: "/", Key: "dir", SeqNumber: 7})
	if edo != nil {
		t.Fatal("Error encoding delete request: ", edo)
	}
	rcdo, erdo, errdo := getResponse("localhost", leaderClientPort, "/delete", pdo, &ksr)
	if errdo != nil {
		t.Fatal(errdo)
	}
	if erdo == nil || erdo.ErrorType != OutOfSequenceError || rcdo != http.StatusNotAcceptable {
		t.Fatal("Delete endpoint accepted message with old sequence number or returned incorrect error type")
	}
	fmt.Println("ok")
}

// test hierarchical key-value store creation using create and set and then validate using list
func TestFinal_CreateHierarchy(t *testing.T) {
	clusterSize := 5
	ctrl := NewHKVCController(t, clusterSize, 0, 0)
	leader, _ := ctrl.getGroupLeaderCommit(0)
	leaderClientPort := ctrl.basePort + (3+ctrl.nAddlGroups)*leader

	fmt.Print("Checking client use of create command to make directories ... ")
	ksr := KeySuccessResponse{}
	numDirs := 5
	numKeys := 4
	seq := 0

	for d := range numDirs {
		// all of these should return "success: true" and status code 201 Created
		p, e := json.Marshal(KeyRequest{Directory: "/", Key: "d" + strconv.Itoa(d), SeqNumber: seq})
		seq++
		if e != nil {
			t.Fatal("Error encoding create request: ", e)
		}
		rc, er, err := getResponse("localhost", leaderClientPort, "/create", p, &ksr)
		if err != nil {
			t.Fatal(err)
		}
		if er != nil || rc != http.StatusCreated {
			t.Fatal("Response to valid create command returned error type or incorrect status code")
		}
		if ksr.Directory != "/" || ksr.Key != "d"+strconv.Itoa(d) || !ksr.Success {
			t.Fatal("Response to valid create command does not have expected contents")
		}
	}
	fmt.Println("ok")

	fmt.Print("Checking duplicate create requests are handled correctly ... ")
	for d := range numDirs {
		// all of these should return "success: false" and status code 200 OK
		p, e := json.Marshal(KeyRequest{Directory: "/", Key: "d" + strconv.Itoa(d), SeqNumber: seq})
		seq++
		if e != nil {
			t.Fatal("Error encoding create request: ", e)
		}
		rc, er, err := getResponse("localhost", leaderClientPort, "/create", p, &ksr)
		if err != nil {
			t.Fatal(err)
		}
		if er != nil || rc != http.StatusOK {
			t.Fatal("Response to duplicate create command returned error type or incorrect status code")
		}
		if ksr.Directory != "/" || ksr.Key != "d"+strconv.Itoa(d) || ksr.Success {
			t.Fatal("Response to duplicate create command does not have expected contents")
		}
	}
	fmt.Println("ok")

	fmt.Print("Checking set correctly handles keys of same name in different directories ... ")
	for k := range numKeys {
		for d := range numDirs {
			// all of these should return "success: true" and status code 201 Created
			kvm := KeyValueMessage{
				Directory: "/d" + strconv.Itoa(d),
				Key:       "key" + strconv.Itoa(k),
				Value:     fmt.Sprintf("value #%d in d%d", k, d),
				SeqNumber: seq,
			}
			seq++
			p, e := json.Marshal(kvm)
			if e != nil {
				t.Fatal("Error encoding key-value message: ", e)
			}
			rc, er, err := getResponse("localhost", leaderClientPort, "/set", p, &ksr)
			if err != nil {
				t.Fatal(err)
			}
			if er != nil || rc != http.StatusCreated {
				t.Fatal("Response to valid set command returned error type or incorrect status code")
			}
			if ksr.Directory != "/d"+strconv.Itoa(d) || ksr.Key != "key"+strconv.Itoa(k) || !ksr.Success {
				t.Fatal("Response to valid set command does not have expected contents")
			}
		}
	}
	fmt.Println("ok")

	fmt.Print("Checking sequential set requests are handled correctly ... ")
	for d := range numDirs {
		// all of these should return "success: true" and status code 200 OK
		kvm := KeyValueMessage{
			Directory: "/d" + strconv.Itoa(d),
			Key:       "key0",
			Value:     "new value #0 in d" + strconv.Itoa(d),
			SeqNumber: seq,
		}
		seq++
		p, e := json.Marshal(kvm)
		if e != nil {
			t.Fatal("Error encoding set request: ", e)
		}
		rc, er, err := getResponse("localhost", leaderClientPort, "/set", p, &ksr)
		if err != nil {
			t.Fatal(err)
		}
		if er != nil || rc != http.StatusOK {
			t.Fatal("Response to subsequent set command returned error type or incorrect status code")
		}
		if ksr.Directory != "/d"+strconv.Itoa(d) || ksr.Key != "key0" || !ksr.Success {
			t.Fatal("Response to subsequent set command does not have expected contents")
		}

		pg, eg := json.Marshal(KeyRequest{Directory: "/d" + strconv.Itoa(d), Key: "key0", SeqNumber: seq})
		seq++
		if eg != nil {
			t.Fatal("Error encoding get request: ", eg)
		}
		rcg, erg, errg := getResponse("localhost", leaderClientPort, "/get", pg, &kvm)
		if errg != nil {
			t.Fatal(errg)
		}
		if erg != nil || rcg != http.StatusOK {
			t.Fatal("Response to subsequent get command returned error type or incorrect status code")
		}
		if kvm.Value != "new value #0 in d"+strconv.Itoa(d) {
			t.Fatal("Response to subsequent get command does not reflect overwritten value")
		}
	}
	fmt.Println("ok")

	fmt.Print("Checking creation of nested directories ... ")
	dir := "/d0"
	levels := 4
	for l := range levels {
		// all of these should return "success: true" and status code 201 Created
		p, e := json.Marshal(KeyRequest{Directory: dir, Key: "subdir" + strconv.Itoa(l), SeqNumber: seq})
		seq++
		if e != nil {
			t.Fatal("Error encoding create request: ", e)
		}
		rc, er, err := getResponse("localhost", leaderClientPort, "/create", p, &ksr)
		if err != nil {
			t.Fatal(err)
		}
		if er != nil || rc != http.StatusCreated {
			t.Fatal("Response to valid create command returned error type or incorrect status code")
		}
		if ksr.Directory != dir || ksr.Key != "subdir"+strconv.Itoa(l) || !ksr.Success {
			t.Fatal("Response to valid create command does not have expected contents")
		}
		dir += "/subdir" + strconv.Itoa(l)
	}
	fmt.Println("ok")

	fmt.Print("Checking set and create handle conflicts correctly ... ")
	// this should return a HKVCConflictExistingKeyError error and status code 409 Conflict
	kvmCS := KeyValueMessage{
		Directory: "/d0/key0",
		Key:       "keyThatShouldFail",
		Value:     "value that doesn't matter",
		SeqNumber: seq,
	}
	seq++
	pCS, eCS := json.Marshal(kvmCS)
	if eCS != nil {
		t.Fatal("Error encoding set request: ", eCS)
	}
	rcCS, erCS, errCS := getResponse("localhost", leaderClientPort, "/set", pCS, &ksr)
	if errCS != nil {
		t.Fatal(errCS)
	}
	if erCS == nil || erCS.ErrorType != ConflictKeyError || rcCS != http.StatusConflict {
		t.Fatal("Set endpoint accepted parent directory that is existing key or returned incorrect error type")
	}

	// this should return a HKVCConflictExistingKeyError error and status code 409 Conflict
	seq++
	rcCC, erCC, errCC := getResponse("localhost", leaderClientPort, "/create", pCS, &ksr)
	if errCC != nil {
		t.Fatal(errCC)
	}
	if erCC == nil || erCC.ErrorType != ConflictKeyError || rcCC != http.StatusConflict {
		t.Fatal("Create endpoint accepted parent directory that is existing key or returned incorrect error type")
	}

	// this should return a HKVCConflictExistingDirectoryError error and status code 409 Conflict
	kvmCD := KeyValueMessage{
		Directory: "/d0/subdir0",
		Key:       "subdir1",
		Value:     "value that doesn't matter",
		SeqNumber: seq,
	}
	seq++
	pCD, eCD := json.Marshal(kvmCD)
	if eCD != nil {
		t.Fatal("Error encoding set request: ", eCD)
	}
	rcCD, erCD, errCD := getResponse("localhost", leaderClientPort, "/set", pCD, &ksr)
	if errCD != nil {
		t.Fatal(errCD)
	}
	if erCD == nil || erCD.ErrorType != ConflictDirError || rcCD != http.StatusConflict {
		t.Fatal("Set endpoint accepted key that is existing directory or returned incorrect error type")
	}

	// this should return a HKVCConflictExistingKeyError error and status code 409 Conflict
	krCDK := KeyRequest{
		Directory: "/d0",
		Key:       "key0",
		SeqNumber: seq,
	}
	seq++
	pCDK, eCDK := json.Marshal(krCDK)
	if eCDK != nil {
		t.Fatal("Error encoding create request: ", eCDK)
	}
	rcCDK, erCDK, errCDK := getResponse("localhost", leaderClientPort, "/create", pCDK, &ksr)
	if errCDK != nil {
		t.Fatal(errCDK)
	}
	if erCDK == nil || erCDK.ErrorType != ConflictKeyError || rcCDK != http.StatusConflict {
		t.Fatal("Create endpoint accepted command to create directory that exists as key or returned incorrect error type")
	}
	fmt.Println("ok")
}

// test client requests aren't responded to until past commands are all applied or otherwise handled
func TestFinal_RespondAfterCommit(t *testing.T) {
	clusterSize := 5
	ctrl := NewHKVCController(t, clusterSize, 0, 0)
	leader, _ := ctrl.getGroupLeaderCommit(0)
	leaderClientPort := ctrl.basePort + (3+ctrl.nAddlGroups)*leader

	fmt.Print("Checking parallel set and list commands are handled sequentially ... ")
	numKeys := 20
	var mu sync.Mutex
	var mu2 sync.Mutex
	var wg sync.WaitGroup
	seq := 0
	successes := 0

	wg.Add(numKeys)

	// multiple somewhat-concurrent set commands using a shared sequence number
	for range numKeys {
		go func() {
			for {
				// try to synchronize order of set commands
				mu.Lock()
				k := seq
				seq++
				key := "key" + strconv.Itoa(k)
				value := "value #" + strconv.Itoa(k)
				mu.Unlock()

				// client sends valid set command
				ksr := KeySuccessResponse{}
				p, e := json.Marshal(KeyValueMessage{Directory: "/", Key: key, Value: value, SeqNumber: k})
				if e != nil {
					t.Fatal("Error encoding key-value message: ", e)
				}

				rc, er, err := getResponse("localhost", leaderClientPort, "/set", p, &ksr)
				if err != nil {
					t.Fatal(err)
				}
				if (er != nil && er.ErrorType == OutOfSequenceError) || rc == http.StatusNotAcceptable {
					// synchronization failed, so try again
					continue
				}
				mu2.Lock()
				successes++
				s := successes
				mu2.Unlock()

				if er != nil || rc != http.StatusCreated {
					t.Fatal("Response to valid set command returned error type or incorrect status code")
				}
				if ksr.Directory != "/" || ksr.Key != key || !ksr.Success {
					t.Fatal("Response to valid set command does not have expected contents")
				}

				// check leader hasn't changed, commit index is at least s
				curLead, comIdx := ctrl.getGroupLeaderCommit(0)
				if curLead != leader {
					t.Fatal("Leader changed unexpectedly")
				}
				if comIdx < s {
					t.Fatal("Client received response before leader committed the request")
				}

				break
			}
			wg.Done()
		}()
	}

	// wait for all client requests to finish
	wg.Wait()

	fmt.Println("ok")
}

// test numerous client requests interleaved with leader failures, trying to find leader using data
// fetched from get_metadata, making sure that everything remains consistent and all commands are handled
func TestFinal_FaultyLeaders(t *testing.T) {
	clusterSize := 5
	ctrl := NewHKVCController(t, clusterSize, 0, 0)
	leader, _ := ctrl.getGroupLeaderCommit(0)
	leaderClientPort := ctrl.basePort + (3+ctrl.nAddlGroups)*leader

	fmt.Print("Checking metadata contents match expected values ... ")

	ksr := KeySuccessResponse{}
	seq := 0

	// should return "success: true" and status code 201 Created
	pd, ed := json.Marshal(KeyRequest{Directory: "/", Key: "dir", SeqNumber: seq})
	seq++
	if ed != nil {
		t.Fatal("Error encoding create request: ", ed)
	}
	rcd, erd, errd := getResponse("localhost", leaderClientPort, "/create", pd, &ksr)
	if errd != nil {
		t.Fatal(errd)
	}
	if erd != nil || rcd != http.StatusCreated {
		t.Fatal("Response to valid create command returned error type or incorrect status code")
	}
	if ksr.Directory != "/" || ksr.Key != "dir" || !ksr.Success {
		t.Fatal("Response to valid create command does not have expected contents")
	}

	numModifies := 8

	// should return "success: true" and status code 201 Created
	ps, es := json.Marshal(KeyValueMessage{Directory: "/dir", Key: "modkey", Value: "0", SeqNumber: seq})
	seq++
	if es != nil {
		t.Fatal("Error encoding set request: ", es)
	}
	rcs, ers, errs := getResponse("localhost", leaderClientPort, "/set", ps, &ksr)
	if errs != nil {
		t.Fatal(errs)
	}
	if ers != nil || rcs != http.StatusCreated {
		t.Fatal("Response to valid set command returned error type or incorrect status code")
	}
	if ksr.Directory != "/dir" || ksr.Key != "modkey" || !ksr.Success {
		t.Fatal("Response to valid set command does not have expected contents")
	}

	for m := range numModifies {
		// should return "success: true" and status code 200 OK
		p, e := json.Marshal(KeyValueMessage{Directory: "/dir", Key: "modkey", Value: strconv.Itoa(m), SeqNumber: seq})
		seq++
		if e != nil {
			t.Fatal("Error encoding set request: ", e)
		}
		rc, er, err := getResponse("localhost", leaderClientPort, "/set", p, &ksr)
		if err != nil {
			t.Fatal(err)
		}
		if er != nil || rc != http.StatusOK {
			t.Fatal("Response to valid set command returned error type or incorrect status code")
		}
		if ksr.Directory != "/dir" || ksr.Key != "modkey" || !ksr.Success {
			t.Fatal("Response to valid set command does not have expected contents")
		}
	}

	addrList := make([]string, clusterSize)
	for i := range clusterSize {
		addrList[i] = ctrl.setupInfo[i].ClientAddr
	}

	// get_metadata request to validate version, addresses, leader
	mr := MetadataResponse{}
	pm, em := json.Marshal(KeyRequest{Directory: "/dir", Key: "modkey", SeqNumber: seq})
	seq++
	if em != nil {
		t.Fatal("Error encoding get_metadata request: ", em)
	}
	rcm, erm, errm := getResponse("localhost", leaderClientPort, "/get_metadata", pm, &mr)
	if errm != nil {
		t.Fatal(errm)
	}
	if erm != nil || rcm != http.StatusOK {
		t.Fatal("Response to valid get_metadata command returned error type or incorrect status code")
	}
	if mr.Directory != "/dir" || mr.Key != "modkey" || mr.IsDirectory {
		t.Fatal("Metadata response has incorrect directory, key, or is_directory value")
	}
	if mr.Version < uint64(numModifies) {
		t.Fatal("Metadata response has incorrect version number")
	}
	if !sameStringSlices(mr.PAddrList, addrList) {
		t.Fatal("Metadata response has incorrect participant address list values")
	}
	if mr.LeaderIdx != leader {
		t.Fatal("Metadata response has incorrect leader index")
	}
	fmt.Println("ok")

	fmt.Print("Checking clients can find new leader with consistent state...\n ")
	failureRounds := 4

	// print all client addresses

	for f := range failureRounds {
		leader, _ = ctrl.getGroupLeaderCommit(0)
		leaderClientPort = ctrl.basePort + (3+ctrl.nAddlGroups)*leader
		ctrl.disconnect(leader)
		time.Sleep(WaitForRaft)

		kvm := KeyValueMessage{}
		for range numModifies {
			pg, eg := json.Marshal(KeyRequest{Directory: "/dir", Key: "modkey", SeqNumber: seq})
			seq++
			if eg != nil {
				t.Fatal("Error encoding get request: ", eg)
			}
			_, _, errg := getResponse("localhost", leaderClientPort, "/get", pg, &kvm)
			if errg == nil {
				t.Fatal("Failed leader accepted an HTTP get request")
			}
		}

		// client can find the leader by calling any api and checking for error
		clientLeader := -1
		for i := range clusterSize {
			addrTokens := strings.Split(mr.PAddrList[i], ":")
			port, errport := strconv.Atoi(addrTokens[len(addrTokens)-1])
			if errport != nil {
				t.Fatal("Error extracting port number from string: ", errport)
			}
			pg, eg := json.Marshal(KeyRequest{Directory: "/dir", Key: "modkey", SeqNumber: seq})
			seq++
			if eg != nil {
				t.Fatal("Error encoding get request: ", eg)
			}
			rcg, erg, errg := getResponse("localhost", port, "/get", pg, &kvm)

			if i == leader && errg == nil {
				t.Fatal("Failed leader accepted an HTTP get request")
			}
			// skip anyone who is not the new leader
			if i == leader || (erg != nil && erg.ErrorType == NonLeaderError) {
				continue
			}
			if erg == nil && rcg == http.StatusOK {
				if clientLeader != -1 {
					t.Fatal("Multiple participants claim to be the leader")
				}
				clientLeader = i
			}
		}

		newLeader, comIdx := ctrl.getGroupLeaderCommit(0)
		if newLeader == leader || newLeader == -1 || clientLeader != newLeader {
			t.Fatal("Client discovery of new leader is inconsistent with state reported to controller")
		}
		// prev leader must have committed at least 1 create, 1+numModifies set, and 1 get_metadata request
		// new leader must have committed at least 1+f get requests
		if comIdx < 4+f+numModifies {
			t.Fatal("New leader has not committed all commands from previous leader")
		}

		ctrl.connect(leader)
		time.Sleep(WaitForRaft) // in case prev leader returns and causes a new election
	}

	fmt.Println("ok")
}

// test directory and key-value state is correctly managed when keys and directories are deleted
// and subsequently redefined. all return values and version numbers should reflect freshness of
// redefined contents, not maintained across deletion
func TestFinal_DeleteAndRebuild(t *testing.T) {
	clusterSize := 5
	ctrl := NewHKVCController(t, clusterSize, 0, 0)
	leader, _ := ctrl.getGroupLeaderCommit(0)
	leaderClientPort := ctrl.basePort + (3+ctrl.nAddlGroups)*leader

	fmt.Print("Checking that keys are properly deleted along with their metadata ... ")

	ksr := KeySuccessResponse{}
	mr := MetadataResponse{}
	kvm := KeyValueMessage{}
	numModifies := 8
	seq := 0

	// should return "success: true" and status code 201 Created
	pd, ed := json.Marshal(KeyRequest{Directory: "/", Key: "d", SeqNumber: seq})
	seq++
	if ed != nil {
		t.Fatal("Error encoding create request: ", ed)
	}
	rcd, erd, errd := getResponse("localhost", leaderClientPort, "/create", pd, &ksr)
	if errd != nil {
		t.Fatal(errd)
	}
	if erd != nil || rcd != http.StatusCreated {
		t.Fatal("Response to valid create command returned error type or incorrect status code")
	}
	if ksr.Directory != "/" || ksr.Key != "d" || !ksr.Success {
		t.Fatal("Response to valid create command does not have expected contents")
	}

	// get_metadata request to validate is_directory and contents
	pmd, emd := json.Marshal(KeyRequest{Directory: "/", Key: "d", SeqNumber: seq})
	seq++
	if emd != nil {
		t.Fatal("Error encoding get_metadata request: ", emd)
	}
	rcmd, ermd, errmd := getResponse("localhost", leaderClientPort, "/get_metadata", pmd, &mr)
	if errmd != nil {
		t.Fatal(errmd)
	}
	if ermd != nil || rcmd != http.StatusOK {
		t.Fatal("Response to valid get_metadata command returned error type or incorrect status code")
	}
	if mr.Directory != "/" || mr.Key != "d" || !mr.IsDirectory {
		t.Fatal("Metadata response has incorrect directory, key, or is_directory value")
	}
	if mr.LeaderIdx != leader {
		t.Fatal("Metadata response has incorrect leader index")
	}

	// should return "success: true" and status code 201 Created
	ps, es := json.Marshal(KeyValueMessage{Directory: "/d", Key: "k", Value: "v", SeqNumber: seq})
	seq++
	if es != nil {
		t.Fatal("Error encoding set request: ", es)
	}
	rcs, ers, errs := getResponse("localhost", leaderClientPort, "/set", ps, &ksr)
	if errs != nil {
		t.Fatal(errs)
	}
	if ers != nil || rcs != http.StatusCreated {
		t.Fatal("Response to valid set command returned error type or incorrect status code")
	}
	if ksr.Directory != "/d" || ksr.Key != "k" || !ksr.Success {
		t.Fatal("Response to valid set command does not have expected contents")
	}

	for m := range numModifies {
		// should return "success: true" and status code 200 OK
		p, e := json.Marshal(KeyValueMessage{Directory: "/d", Key: "k", Value: "v" + strconv.Itoa(m), SeqNumber: seq})
		seq++
		if e != nil {
			t.Fatal("Error encoding set request: ", e)
		}
		rc, er, err := getResponse("localhost", leaderClientPort, "/set", p, &ksr)
		if err != nil {
			t.Fatal(err)
		}
		if er != nil || rc != http.StatusOK {
			t.Fatal("Response to valid set command returned error type or incorrect status code")
		}
		if ksr.Directory != "/d" || ksr.Key != "k" || !ksr.Success {
			t.Fatal("Response to valid set command does not have expected contents")
		}
	}

	pm, em := json.Marshal(KeyRequest{Directory: "/d", Key: "k", SeqNumber: seq})
	seq++
	if em != nil {
		t.Fatal("Error encoding get_metadata request: ", em)
	}
	rcm, erm, errm := getResponse("localhost", leaderClientPort, "/get_metadata", pm, &mr)
	if errm != nil {
		t.Fatal(errm)
	}
	if erm != nil || rcm != http.StatusOK {
		t.Fatal("Response to valid get_metadata command returned error type or incorrect status code")
	}
	if mr.Directory != "/d" || mr.Key != "k" || mr.IsDirectory {
		t.Fatal("Metadata response has incorrect directory, key, or is_directory value")
	}
	if mr.Version < uint64(numModifies) {
		t.Fatal("Metadata response has incorrect version number")
	}
	if mr.LeaderIdx != leader {
		t.Fatal("Metadata response has incorrect leader index")
	}

	kVersion := mr.Version

	// delete request on key /d/k should succeed with return code 200 OK
	pd2, ed2 := json.Marshal(KeyRequest{Directory: "/d", Key: "k", SeqNumber: seq})
	seq++
	if ed2 != nil {
		t.Fatal("Error encoding delete request: ", ed2)
	}
	rcd2, erd2, errd2 := getResponse("localhost", leaderClientPort, "/delete", pd2, &ksr)
	if errd2 != nil {
		t.Fatal(errd2)
	}
	if erd2 != nil || rcd2 != http.StatusOK {
		t.Fatal("Response to valid delete command returned error type or incorrect status code")
	}
	if ksr.Directory != "/d" || ksr.Key != "k" || !ksr.Success {
		t.Fatal("Response to valid delete command does not have expected contents")
	}

	pg, eg := json.Marshal(KeyRequest{Directory: "/d", Key: "k", SeqNumber: seq})
	seq++
	if eg != nil {
		t.Fatal("Error encoding get request: ", eg)
	}
	rcg, erg, errg := getResponse("localhost", leaderClientPort, "/get", pg, &kvm)
	if errg != nil {
		t.Fatal(errg)
	}
	if erg == nil || rcg == http.StatusOK {
		t.Fatal("Get endpoint accepted request for deleted key without error")
	}

	pmdel, emdel := json.Marshal(KeyRequest{Directory: "/d", Key: "k", SeqNumber: seq})
	seq++
	if emdel != nil {
		t.Fatal("Error encoding get_metadata request: ", emdel)
	}
	rcmdel, ermdel, errmdel := getResponse("localhost", leaderClientPort, "/get_metadata", pmdel, &mr)
	if errmdel != nil {
		t.Fatal(errmdel)
	}
	if ermdel == nil || rcmdel == http.StatusOK {
		t.Fatal("Get-metadata endpoint accepted request for deleted key without error")
	}

	// create same key that was just deleted, should return "success: true" and status code 201 Created
	ps2, es2 := json.Marshal(KeyValueMessage{Directory: "/d", Key: "k", Value: "v", SeqNumber: seq})
	seq++
	if es2 != nil {
		t.Fatal("Error encoding set request: ", es2)
	}
	rcs2, ers2, errs2 := getResponse("localhost", leaderClientPort, "/set", ps2, &ksr)
	if errs2 != nil {
		t.Fatal(errs2)
	}
	if ers2 != nil || rcs2 != http.StatusCreated {
		t.Fatal("Response to valid set command after initial deletion returned error type or incorrect status code")
	}
	if ksr.Directory != "/d" || ksr.Key != "k" || !ksr.Success {
		t.Fatal("Response to valid set command after initial deletion does not have expected contents")
	}

	pm2, em2 := json.Marshal(KeyRequest{Directory: "/d", Key: "k", SeqNumber: seq})
	seq++
	if em2 != nil {
		t.Fatal("Error encoding get_metadata request: ", em2)
	}
	rcm2, erm2, errm2 := getResponse("localhost", leaderClientPort, "/get_metadata", pm2, &mr)
	if errm2 != nil {
		t.Fatal(errm2)
	}
	if erm2 != nil || rcm2 != http.StatusOK {
		t.Fatal("Response to valid get_metadata command after initial deletion returned error type or incorrect status code")
	}
	if mr.Directory != "/d" || mr.Key != "k" || mr.IsDirectory {
		t.Fatal("Metadata response after initial deletion has incorrect directory, key, or is_directory value")
	}
	if mr.Version > kVersion {
		t.Fatal("Metadata response after initial deletion suggests it was not reset when deleted")
	}
	if mr.LeaderIdx != leader {
		t.Fatal("Metadata response has incorrect leader index")
	}

	fmt.Println("ok")

	fmt.Print("Checking that directories are properly deleted along with their metadata ... ")

	dir := "/d"
	levels := 3
	for l := range levels {
		// all of these should return "success: true" and status code 201 Created
		p, e := json.Marshal(KeyRequest{Directory: dir, Key: "subdir" + strconv.Itoa(l), SeqNumber: seq})
		seq++
		if e != nil {
			t.Fatal("Error encoding create request: ", e)
		}
		rc, er, err := getResponse("localhost", leaderClientPort, "/create", p, &ksr)
		if err != nil {
			t.Fatal(err)
		}
		if er != nil || rc != http.StatusCreated {
			t.Fatal("Response to valid create command returned error type or incorrect status code")
		}
		if ksr.Directory != dir || ksr.Key != "subdir"+strconv.Itoa(l) || !ksr.Success {
			t.Fatal("Response to valid create command does not have expected contents")
		}
		dir += "/subdir" + strconv.Itoa(l)
	}

	// delete request on directory /d/subdir0 should succeed with return code 200 OK
	pdd, edd := json.Marshal(KeyRequest{Directory: "/d", Key: "subdir0", SeqNumber: seq})
	seq++
	if edd != nil {
		t.Fatal("Error encoding delete request: ", edd)
	}
	rcdd, erdd, errdd := getResponse("localhost", leaderClientPort, "/delete", pdd, &ksr)
	if errdd != nil {
		t.Fatal(errdd)
	}
	if erdd != nil || rcdd != http.StatusOK {
		t.Fatal("Response to valid delete directory command returned error type or incorrect status code")
	}
	if ksr.Directory != "/d" || ksr.Key != "subdir0" || !ksr.Success {
		t.Fatal("Response to valid delete directory command does not have expected contents")
	}

	lr := ListResponse{}
	pl, el := json.Marshal(DirectoryRequest{Directory: "/d", SeqNumber: seq})
	seq++
	if el != nil {
		t.Fatal("Error encoding directory request: ", el)
	}
	rcl, erl, errl := getResponse("localhost", leaderClientPort, "/list", pl, &lr)
	if errl != nil {
		t.Fatal(errl)
	}
	if erl != nil || rcl != http.StatusOK {
		t.Fatal("Response to valid list command returned error type or incorrect status code")
	}
	if slices.Contains(lr.List, "subdir0") {
		t.Fatal("List response includes previously deleted directory")
	}

	// delete request on directory /d should succeed with return code 200 OK
	pdd2, edd2 := json.Marshal(KeyRequest{Directory: "/", Key: "d", SeqNumber: seq})
	seq++
	if edd2 != nil {
		t.Fatal("Error encoding delete request: ", edd2)
	}
	rcdd2, erdd2, errdd2 := getResponse("localhost", leaderClientPort, "/delete", pdd2, &ksr)
	if errdd2 != nil {
		t.Fatal(errdd2)
	}
	if erdd2 != nil || rcdd2 != http.StatusOK {
		t.Fatal("Response to valid delete directory command returned error type or incorrect status code")
	}
	if ksr.Directory != "/" || ksr.Key != "d" || !ksr.Success {
		t.Fatal("Response to valid delete directory command does not have expected contents")
	}

	pgdk, egdk := json.Marshal(KeyRequest{Directory: "/d", Key: "k", SeqNumber: seq})
	seq++
	if egdk != nil {
		t.Fatal("Error encoding get request: ", egdk)
	}
	rcgdk, ergdk, errgdk := getResponse("localhost", leaderClientPort, "/get", pgdk, &kvm)
	if errgdk != nil {
		t.Fatal(errgdk)
	}
	if ergdk == nil || rcgdk == http.StatusOK {
		t.Fatal("Get endpoint accepted request for deleted key without error")
	}

	pmdk, emdk := json.Marshal(KeyRequest{Directory: "/d", Key: "k", SeqNumber: seq})
	seq++
	if emdk != nil {
		t.Fatal("Error encoding get_metadata request: ", emdk)
	}
	rcmdk, ermdk, errmdk := getResponse("localhost", leaderClientPort, "/get_metadata", pmdk, &mr)
	if errmdk != nil {
		t.Fatal(errmdk)
	}
	if ermdk == nil || rcmdk == http.StatusOK {
		t.Fatal("Get-metadata endpoint accepted request for deleted key without error")
	}

	pmdd, emdd := json.Marshal(KeyRequest{Directory: "/", Key: "d", SeqNumber: seq})
	seq++
	if emdd != nil {
		t.Fatal("Error encoding get_metadata request: ", emdd)
	}
	rcmdd, ermdd, errmdd := getResponse("localhost", leaderClientPort, "/get_metadata", pmdd, &mr)
	if errmdd != nil {
		t.Fatal(errmdd)
	}
	if ermdd == nil || rcmdd == http.StatusOK {
		t.Fatal("Get-metadata endpoint accepted request for deleted directory without error")
	}

	fmt.Println("ok")
}
