package settlement

import (
	"context"
	"time"
)

// Keeper is a method that a driver's settler may have beside the SPI's
// DeadlineExtender, when its Extend adds to what is left of the lease. D is the
// SPI's DriverDelivery, which this package cannot name because the root package
// imports it.
//
// The core's lease scheduler extends a lease again and again, by its whole
// length and some time before it runs out. Where Extend adds, what was left each
// time stays on top, and the lease grows for as long as the delivery is held:
// when the process dies, the message stays hidden for all of it. Where Extend
// counts by from now, as with a broker that starts its redelivery timer over, it
// does not grow, and the driver has no need of this.
//
// Only the scheduler uses it. Delivery.Extend always calls Extend, and a settler
// that has this and is not a DeadlineExtender extends nothing. A wrapper around
// a settler has to pass both of them on.
//
// It is not part of the SPI yet. The page for driver authors describes the
// method, and a driver outside this module needs no name for it.
type Keeper[D any] interface {
	// Keep has d's lease end no sooner than by from now, and leaves one that
	// ends later as it is.
	Keep(ctx context.Context, d *D, by time.Duration) error
}
