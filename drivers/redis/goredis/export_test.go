package goredis

import (
	"time"

	redis "github.com/redis/go-redis/v9"

	"github.com/iqhive/iqmq/internal/streams"
)

// CommanderOverForTest is a commander over any go-redis client, a Ring
// included, for this package's tests only.
//
// The driver refuses a Ring, and a Ring is still the one go-redis client that
// shards by key without a cluster, which is what makes key routing observable
// in a unit test: a command routed at random spreads one stream over two
// servers. The commander does not own the client.
func CommanderOverForTest(client redis.UniversalClient) streams.Commander {
	return &commander{client: client}
}

// BoundedCommanderForTest is the commander of a backend over a client without
// a read timeout, with bound in its place, for this package's tests only.
func BoundedCommanderForTest(client redis.UniversalClient, bound time.Duration) streams.Commander {
	return &commander{client: client, bound: bound}
}

// ReplicaReadForTest is replicaRead, for this package's tests only.
func ReplicaReadForTest(verb string) bool {
	return replicaRead(streams.Cmd{Tokens: []string{verb}})
}
