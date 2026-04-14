package main

import (
	"fmt"
	"time"

	pb "github.com/naufilf/telemetry-correlator/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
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

func (c *Correlator) Run() {
	// Clean up buffer so memory doesnt crash, aka garbage collection
	cleanupTicker := time.NewTicker(1 * time.Second)
	defer cleanupTicker.Stop()
	for {
		select {

		// Handle host message
		case hostEvent := <-c.HostChannel:
			c.HostBuffer = append(c.HostBuffer, hostEvent)
			for _, bmcEvent := range c.BMCBuffer{
				// Check if a host crash is actually correlated with a physical BMC hardware error
				timeDiff := hostEvent.EventTime.AsTime().Sub(bmcEvent.EventTime.AsTime()).Abs()
				if (timeDiff <= c.ClockDrift) {
					// Create unique key for the host
					var hostKey string = hostEvent.Hostname + "-" + fmt.Sprintf("%v", bmcEvent.FaultType)
					lastAlertTime, exists := c.EgressMap[hostKey]
					// If new alert, add it OR if cooldown time expired, re-send error alert upsteam
					if !exists || time.Since(lastAlertTime) > c.DuplicationAlertSupressionTime {
						// Send upstream alert
						c.EgressMap[hostKey] = time.Now()
					}
					break // Once a host crash can be correlated to a certain physical hardware error, searching rest of array is meaningless
				}
			}		
		
		// Handle BMC message
		case bmcEvent := <-c.BMCChannel:
			c.BMCBuffer = append(c.BMCBuffer, bmcEvent)
			// Mirror the logic above the so the order events come in doesn't matter
            for _, hostEvent := range c.HostBuffer {
                timeDiff := bmcEvent.EventTime.AsTime().Sub(hostEvent.EventTime.AsTime()).Abs()
                if timeDiff <= c.ClockDrift {
                    
                    // The key must be constructed identically
                    hostKey := hostEvent.Hostname + "-" + fmt.Sprintf("%v", bmcEvent.FaultType)
                    lastAlertTime, exists := c.EgressMap[hostKey]
                    
                    if !exists || time.Since(lastAlertTime) > c.DuplicationAlertSupressionTime {
                        c.EgressMap[hostKey] = time.Now()
                    }
                    break 
                }
            }

		// Handle cleanup
		case <-cleanupTicker.C:
			var cutIndex int = 0

			for _, v := range c.HostBuffer {
				// Find the last index to cut the array from in order to evict all old events
				if time.Since(v.EventTime.AsTime()) > c.ClockDrift * 2 {
					cutIndex++
				} else {
					break // Last old event found
				}
			}
			// Edge cases:
			// 1) If no events are too old, none get cut
			// 2) If all events are too old, all get cut (IMPORTANT)
			c.HostBuffer = c.HostBuffer[cutIndex:]

			cutIndex = 0

			// Same logic as above but BMC buffer
			for _, v := range c.BMCBuffer {
				// Find the last index to cut the array from in order to evict all old events
				if time.Since(v.EventTime.AsTime()) > c.ClockDrift * 2 {
					cutIndex++
				} else {
					break // Last old event found
				}
			}
			// Edge cases:
			// 1) If no events are too old, none get cut
			// 2) If all events are too old, all get cut (IMPORTANT)
			c.BMCBuffer = c.BMCBuffer[cutIndex:]
		}
	}
}

func main() {
    c := NewCorrelator()
	go c.Run()

    fmt.Println("[Ingest] Receiving Host heartbeat...")
    c.HostChannel <- &pb.HostHeartbeat{
        Hostname:       "server-01",
        EventTime:      timestamppb.Now(),
        CpuUtilization: 99.9,
    }

    fmt.Println("[Ingest] Receiving BMC Thermal Fault...")
    c.BMCChannel <- &pb.BMCEvent{
        Hostname:  "server-01",
        EventTime: timestamppb.Now(),
        FaultType: pb.BMCEvent_THERMAL_THROTTLE_CRITICAL,
    }

    time.Sleep(1 * time.Second)

    fmt.Println("\n--- Correlation Results ---")
    for key, cooldownTime := range c.EgressMap {
        fmt.Printf("Alert Fired & Suppressed For: %s (Cooldown expires at %s)\n", key, cooldownTime.Format(time.TimeOnly))
    }
}
