package main

import (
	"raft-k8s/src/rk8s/runtime"
	"reflect"
	"testing"
)

func TestU1_Input(t *testing.T) {
	in := "0:127.0.0.1:7002:127.0.0.1:7001,1:127.0.0.1:8002:127.0.0.1:8001"
	want := []runtime.WorkerInfo{
		{Id: 0, RaftAddr: "127.0.0.1:7002", ControlAddr: "127.0.0.1:7001"},
		{Id: 1, RaftAddr: "127.0.0.1:8002", ControlAddr: "127.0.0.1:8001"},
	}

	got, err := parseCluster(in)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("mismatch\nwant: %+v\ngot : %+v", want, got)
	}
}

func TestU1_InvalidInput(t *testing.T) {
	_, err := parseCluster("0:a:b:c")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestU1_EmptyInput(t *testing.T) {
	_, err := parseCluster("")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}
