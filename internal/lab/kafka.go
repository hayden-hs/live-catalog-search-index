package lab

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const Broker = "127.0.0.1:59093"

func CreateTopic(ctx context.Context, topic string, partitions int32) error {
	c, err := kgo.NewClient(kgo.SeedBrokers(Broker))
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_, err = kadm.NewClient(c).CreateTopic(ctx, partitions, 1, nil, topic)
	return err
}

func Producer(topic string) (*kgo.Client, error) {
	return kgo.NewClient(kgo.SeedBrokers(Broker), kgo.DefaultProduceTopic(topic), kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)), kgo.ProducerLinger(3*time.Millisecond), kgo.RecordDeliveryTimeout(30*time.Second))
}

func Consumer(topic, group string, minBytes int32, extra ...kgo.Opt) (*kgo.Client, error) {
	opts := []kgo.Opt{kgo.SeedBrokers(Broker), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.SessionTimeout(6 * time.Second), kgo.HeartbeatInterval(1500 * time.Millisecond),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.FetchMinBytes(minBytes), kgo.FetchMaxWait(40 * time.Millisecond),
		kgo.FetchMaxBytes(8 << 20), kgo.FetchMaxPartitionBytes(2 << 20)}
	return kgo.NewClient(append(opts, extra...)...)
}

// Consume never advances a group offset before its corresponding durable writes.
// The stop flag is used for deterministic replays, not as an error signal.
func Consume(ctx context.Context, c *kgo.Client, size int, fn func([]*kgo.Record) (bool, error)) error {
	defer c.CloseAllowingRebalance()
	for {
		f := c.PollRecords(ctx, size)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if es := f.Errors(); len(es) > 0 {
			return fmt.Errorf("fetch %s/%d: %w", es[0].Topic, es[0].Partition, es[0].Err)
		}
		rs := f.Records()
		if len(rs) == 0 {
			c.AllowRebalance()
			continue
		}
		done, err := fn(rs)
		if err != nil {
			return err
		}
		if err = c.CommitRecords(ctx, rs...); err != nil {
			return fmt.Errorf("offset commit: %w", err)
		}
		c.AllowRebalance()
		if done {
			return nil
		}
	}
}
