package rabbitmq

import (
	"context"
	"strings"

	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
	"github.com/iqhive/iqmq/internal/rabbit"
)

// OldNamesForTest is the name set the subscription sub of topic had up to
// v1.1.5, before a subscription named like a delay queue was refused: another
// subscription's names with only the subscription changed, so that every
// other setting of b shapes them as it shapes the names it derives.
func OldNamesForTest(b *Backend, topic, sub string) (rabbit.Names, error) {
	const standIn = "standin"
	n, err := b.names(topic, standIn)
	if err != nil {
		return rabbit.Names{}, err
	}
	old := n.Queue
	queue := strings.TrimSuffix(old, standIn) + sub
	rename := func(name string) string {
		if rest, ok := strings.CutPrefix(name, old); ok {
			return queue + rest
		}
		return name
	}
	n.Queue = queue
	n.DeadLetterExchange = rename(n.DeadLetterExchange)
	n.DeadLetterQueue = rename(n.DeadLetterQueue)
	return n, nil
}

// EnsureOldSubscriptionForTest declares the subscription sub of topic as
// EnsureSubscription did up to v1.1.5, for a pair this version refuses. A
// broker can still hold such a queue, made by an older client or another tool.
// It skips EnsureSubscription's Config.Declare check: every caller sets Declare.
func EnsureOldSubscriptionForTest(ctx context.Context, b *Backend, topic, sub string) error {
	n, err := OldNamesForTest(b, topic, sub)
	if err != nil {
		return err
	}
	return b.onChannel(ctx, topic, sub, func(ch client.Channel) error {
		return b.ensure(ctx, ch, n, true)
	})
}
