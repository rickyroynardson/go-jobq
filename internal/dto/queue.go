package dto

// QueueStats covers all queues at one PostgreSQL snapshot.
type QueueStats struct {
	Depth, Ready, Scheduled  int64
	Running, Expired, Failed int64
	OldestReadySeconds       float64
}
