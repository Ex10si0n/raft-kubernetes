package main

import (
	"flag"
	"fmt"
	"log"
	"strconv"
	"strings"

	"raft-k8s/src/rk8s/runtime"
)

// WorkerFlag CLI flags
type WorkerFlag struct {
	id          int
	controlAddr string
	raftAddr    string
	clusterStr  string
}

// parseCluster parses the --cluster flag.
// format:
//
//	id:raftAddr:controlAddr,id2:raftAddr2:controlAddr2,...
func parseCluster(str string) ([]runtime.WorkerInfo, error) {
	if str == "" {
		return nil, fmt.Errorf("cluster string is empty")
	}
	parts := strings.Split(str, ",")
	infos := make([]runtime.WorkerInfo, len(parts))

	for i, p := range parts {
		sub := strings.Split(p, ":")
		switch len(sub) {

		case 3: // old style: id raftAddr ctrlAddr  (address里不含":")
			infos[i] = runtime.WorkerInfo{
				Id:          mustAtoi(sub[0]),
				RaftAddr:    sub[1],
				ControlAddr: sub[2],
			}

		case 5: // new style: id ipRaft portRaft ipCtrl portCtrl
			infos[i] = runtime.WorkerInfo{
				Id:          mustAtoi(sub[0]),
				RaftAddr:    sub[1] + ":" + sub[2],
				ControlAddr: sub[3] + ":" + sub[4],
			}

		default:
			return nil, fmt.Errorf("invalid peer '%s'", p)
		}
	}
	return infos, nil
}

// mustAtoi converts string to int and panics on error
func mustAtoi(s string) int {
	v, err := strconv.Atoi(s)
	if err != nil {
		panic(fmt.Sprintf("invalid id '%s': %v", s, err))
	}
	return v
}

func main() {
	var f WorkerFlag

	flag.IntVar(&f.id, "id", 0, "node id in cluster")
	flag.StringVar(&f.controlAddr, "control-addr", "0.0.0.0:7000", "HTTP control address")
	flag.StringVar(&f.raftAddr, "raft-addr", "0.0.0.0:7100", "Raft RPC address")
	flag.StringVar(&f.clusterStr, "cluster", "", "cluster peers list id:raft:ctrl,... (include self)")
	flag.Parse()

	// build WorkerInfo slice
	peers, err := parseCluster(f.clusterStr)
	if err != nil {
		log.Fatalf("parse cluster: %v", err)
	}

	// override self addresses
	if f.id < 0 || f.id >= len(peers) {
		log.Fatalf("invalid --id %d", f.id)
	}
	peers[f.id].RaftAddr = f.raftAddr
	peers[f.id].ControlAddr = f.controlAddr

	// create and start the worker
	worker := runtime.NewWorker(peers, f.id)
	if worker == nil {
		log.Fatalf("failed to create worker")
	}
	select {}
}
