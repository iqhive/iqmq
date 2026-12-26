package settlement

// Dropper is a method that a driver's source may have beside the SPI's Source, when
// its broker drops a message for good after a number of deliveries.
//
// JetStream does so at a consumer's MaxDeliver. A run that lets a delivery go has
// another consumer in mind that gets the message then, and after the last one there
// is none: the message is gone, and no handler may have seen it. So the core keeps a
// last delivery for its handler, whatever has become of the lease.
//
// Where the message ends up in a dead-letter queue instead there is nothing to keep,
// and the source has no need of this.
//
// It is not part of the SPI yet, as [Withdrawer] is not, and the page for driver
// authors describes both. A wrapper around a source has to pass it on.
type Dropper interface {
	// DropsAfter is how many times the broker delivers a message before it drops
	// it, by the broker's own count (DeliveryInfo.Attempt). Zero is for a broker
	// that has no such limit, or that dead-letters the message there.
	DropsAfter() int
}

// DropsAfter is what src says as a [Dropper], and zero when it is none.
func DropsAfter(src any) int {
	d, ok := src.(Dropper)
	if !ok {
		return 0
	}
	return max(d.DropsAfter(), 0)
}
