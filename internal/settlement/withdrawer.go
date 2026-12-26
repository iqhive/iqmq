package settlement

// Withdrawer is a method that a driver's source may have beside the SPI's
// Source, when a requeue takes back more than the delivery it was asked for.
//
// A FIFO queue on SQS keeps the order of a group only while the later messages
// of the group stay behind the one that comes back. The driver has some of them
// already, from the same answer, and gives those back with it. The service has
// counted a receive of each, and counts another as it hands them out again. The
// ones that a Fetch has handed out stay where they are.
//
// So it matters to the core how much it leaves waiting in such a source. A
// broker that takes messages back wherever they are, or that counts only the
// ones a consumer gave back itself, has no need of this.
//
// It is not part of the SPI yet. The page for driver authors describes the
// method, and a driver outside this module needs no name for it. A wrapper
// around a source has to pass it on.
type Withdrawer interface {
	// RequeueWithdraws reports whether a requeue of one delivery takes back
	// others that wait in the source for a Fetch, and uses up one of the
	// attempts that the broker counts for each.
	RequeueWithdraws() bool
}

// Withdraws reports whether src is a [Withdrawer] and says that a requeue
// withdraws others.
func Withdraws(src any) bool {
	w, ok := src.(Withdrawer)
	return ok && w.RequeueWithdraws()
}
