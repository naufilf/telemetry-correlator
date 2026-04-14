package main

import (
	"time"
	pb "github.com/naufilf/correlator/proto"
)

type Correlator struct {
	// Channels to catch data coming from both streams
	HostChannel chan *pb.HostHeartbeat
	BMCChannel chan *pb.BMCEvent

	// Sliding windows to store events of the ingestion stream
	HostBuffer []*pb.HostHeartbeat
	BMCBuffer []*pb.BMCEvent
	
	// Egress map to prevent spams to repair the event queue downstream
	EgressMap map[string]time.Time

	ClockDrift time.Duration
	DuplicationAlertSupressionTime time.Duration
}

// Constructor fxn
func NewCorrelator() *Correlator {
	return &Correlator {
		HostChannel: make(chan *pb.HostHeartbeat, 1024), // Adding length makes this a buffered channel
		BMCChannel: make(chan *pb.BMCEvent, 1024),
		HostBuffer: make([]*pb.HostHeartbeat,0),
		BMCBuffer: make([]*pb.BMCEvent, 0),
		EgressMap: make(map[string]time.Time),
		ClockDrift: 3 * time.Second,
		DuplicationAlertSupressionTime: 15 * time.Minute,
	}
}

func main() {

}