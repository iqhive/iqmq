package iqmq

// GaveBackForTest is how many messages the lanes of c's run remember that they
// gave back, for this package's tests only.
func GaveBackForTest(c *ConsumerHandle) int64 { return c.run.Load().guard.back.Load() }
