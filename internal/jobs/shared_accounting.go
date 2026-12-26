package jobs

import "time"

// SharedReport totals physical work once per wave. Requested bytes count
// each descriptor once per job, independent of the number of receivers.
type SharedReport struct {
	Jobs           int           `json:"jobs"`
	RequestedBytes uint64        `json:"requested_bytes"`
	UniqueBytes    uint64        `json:"unique_bytes"`
	CoalescedBytes uint64        `json:"coalesced_bytes"`
	RegistryGETs   int           `json:"registry_gets"`
	OriginBytes    uint64        `json:"origin_bytes"`
	RetryGETs      int           `json:"retry_gets"`
	RetryBytes     uint64        `json:"retry_bytes"`
	Casts          int           `json:"casts"`
	DataBytes      uint64        `json:"multicast_data_bytes"`
	ParityBytes    uint64        `json:"multicast_parity_bytes"`
	FallbackBytes  uint64        `json:"fallback_bytes"`
	QueueAge       time.Duration `json:"queue_age_ns"`
	StagedBytes    uint64        `json:"staged_bytes"`
	PeakSlots      int           `json:"peak_slots"`
	SlotCapacity   int           `json:"slot_capacity"`
}
