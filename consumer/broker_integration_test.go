//go:build integration

package consumer

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bus "github.com/tsarna/vinculum-bus"
	wire "github.com/tsarna/vinculum-wire"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"
)

// These tests run the consumer against a real Kafka. ci/brokers.yml provides
// one and ci/kafka.env says where it is:
//
//	KAFKA_BROKERS  comma-separated bootstrap addresses
//
// Without KAFKA_BROKERS they skip, except under CI, where they fail instead —
// see brokerAddrs.
//
// What they are for is the three things franz-go's in-process kfake cannot
// answer, and which the rest of this package's suite therefore does not cover:
//
//   - OnPartitionsLost. It fires when the group session is gone rather than
//     rebalanced — a fenced member, an unknown one — which kfake does not
//     produce, so until this file existed the handler had never run once.
//   - A multi-member, multi-partition group under a real coordinator. The
//     tracker keeping partitions apart is unit-tested against a map; here the
//     assignment comes from the group protocol and the committed offsets are
//     read back from the broker rather than reconstructed by replay.
//   - The leader epoch on a commit. The tracker builds EpochOffset{epoch,
//     offset} by hand, and a real broker is the only thing that can say what
//     becomes of it.
//
// Deliberately out of scope: leader election and log truncation, which is what
// the epoch ultimately exists for. That needs a multi-broker cluster, and no
// amount of single-broker testing approaches it.

const (
	// awaitTimeout bounds every wait on the broker. Generous, because what it
	// guards against is a hang, and a slow runner is not one.
	awaitTimeout = 30 * time.Second
	pollInterval = 50 * time.Millisecond
)

// brokerAddrs returns the bootstrap addresses, or skips — except under CI,
// where it fails instead.
//
// The skip is for a developer running `go test -tags integration ./...` with no
// broker up, which is the normal thing to do. In CI it would be the one outcome
// nobody notices: the job starts a broker, every test in it skips for want of
// the variable that says where, and `ok` is printed. A green run that observed
// nothing is exactly what this file exists to stop happening to the receiver,
// and it is worth not doing to the file itself.
func brokerAddrs(t *testing.T) []string {
	t.Helper()
	v := os.Getenv("KAFKA_BROKERS")
	if v == "" {
		if os.Getenv("CI") != "" {
			t.Fatal("KAFKA_BROKERS is not set under CI; ci/kafka.env was not sourced, " +
				"so this test would have skipped in a job that started a broker for it")
		}
		t.Skip("KAFKA_BROKERS not set; skipping Kafka integration test")
	}
	return strings.Split(v, ",")
}

// admin returns a kadm client, which is how these tests ask the broker what it
// thinks rather than asking a client about itself.
func admin(t *testing.T, addrs []string) *kadm.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.ClientID("vinculum-kafka-test-admin"))
	require.NoError(t, err)
	t.Cleanup(cl.Close)
	return kadm.NewClient(cl)
}

// uniqueNames numbers the topics and groups a run creates, so a test that runs
// twice against the same broker — a rerun, or `-count=2` — does not inherit
// the committed offsets of its own last attempt.
var uniqueNames atomic.Int64

func uniqueName(t *testing.T, kind string) string {
	t.Helper()
	// The test name carries the slashes of its subtests and the dots a Go
	// identifier cannot have; Kafka accepts neither in a topic name.
	safe := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			return r
		default:
			return '-'
		}
	}, t.Name())
	return fmt.Sprintf("%s-%s-%d-%d", kind, safe, time.Now().UnixNano(), uniqueNames.Add(1))
}

// newTopic creates a topic of its own for one test, with the partition count
// that test is about, and deletes it afterwards. The broker has topic
// auto-creation off, so this is the only way one comes into existence — which
// is the point: a partition count arrived at by accident would read as the
// code keeping partitions apart that were never there.
func newTopic(t *testing.T, adm *kadm.Client, partitions int32) string {
	t.Helper()
	topic := uniqueName(t, "topic")

	ctx, cancel := context.WithTimeout(context.Background(), awaitTimeout)
	defer cancel()
	resp, err := adm.CreateTopics(ctx, partitions, 1, nil, topic)
	require.NoError(t, err)
	require.NoError(t, resp.Error())

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), awaitTimeout)
		defer cancel()
		_, _ = adm.DeleteTopics(ctx, topic)
	})
	return topic
}

// startConsumer builds and starts a consumer against one topic, with whatever
// group options the test needs on top of the seeds. Stopped by cleanup, which
// is best-effort: a test about a fenced member stops it itself.
func startConsumer(
	t *testing.T,
	addrs []string,
	clientID, group, topic string,
	mode AckMode,
	sub bus.Subscriber,
	extra ...kgo.Opt,
) *KafkaConsumer {
	t.Helper()

	opts := append([]kgo.Opt{
		kgo.SeedBrokers(addrs...),
		// Named, so DescribeGroups says which member of a group is which and a
		// broker log line can be traced back to the test that caused it.
		kgo.ClientID(clientID),
	}, extra...)

	c, err := NewConsumer().
		WithBaseOpts(opts).
		WithGroupID(group).
		// From the beginning, so a member reads what the group committed
		// rather than wherever the log happens to be when it joins.
		WithStartOffset(kgo.NewOffset().AtStart()).
		WithSubscription(TopicSubscription{
			KafkaTopic: topic,
			VinculumTopicFunc: func(string, *string, map[string]string, any) (string, error) {
				return "t", nil
			},
		}).
		WithSubscriber(sub).
		WithAckMode(mode).
		WithWireFormat(wire.Auto).
		WithLogger(zap.NewNop()).
		Build()
	require.NoError(t, err)
	require.NoError(t, c.Start(context.Background()))
	t.Cleanup(func() { _ = c.Stop() })
	return c
}

// producerFor returns a function that puts records on named partitions of one
// topic, and closes its client at the end of the test. Named apart from
// drain_test.go's newProducer, which is the same idea against the in-process
// fake and does not take a partition.
//
// Manual partitioning, because every test here is about which partition a
// record landed on, and the default partitioner would decide that by hashing a
// key these records do not have.
func producerFor(t *testing.T, addrs []string, topic string) func(partition int32, bodies ...string) {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(addrs...),
		kgo.ClientID("vinculum-kafka-test-producer"),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	require.NoError(t, err)
	t.Cleanup(cl.Close)

	return func(partition int32, bodies ...string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), awaitTimeout)
		defer cancel()
		for _, body := range bodies {
			require.NoError(t, cl.ProduceSync(ctx, &kgo.Record{
				Topic:     topic,
				Partition: partition,
				Value:     []byte(body),
			}).FirstErr())
		}
	}
}

// committed reads the group's committed offsets for one topic from the broker.
//
// Partitions the group has never committed are left out rather than reported
// as zero, which is a distinction every assertion here depends on — a mark
// that was never written and a mark of 0 are different claims, and the second
// is one this suite deliberately causes to be false. The broker answers for
// both with an entry, so it is the offset of -1 that has to be filtered and
// not the absence of a row.
func committed(t *testing.T, adm *kadm.Client, group, topic string) map[int32]kadm.Offset {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), awaitTimeout)
	defer cancel()
	resp, err := adm.FetchOffsetsForTopics(ctx, group, topic)
	require.NoError(t, err)

	out := make(map[int32]kadm.Offset)
	resp.Each(func(o kadm.OffsetResponse) {
		if o.Err == nil && o.Topic == topic && o.Offset.At >= 0 {
			out[o.Partition] = o.Offset
		}
	})
	return out
}

// assignmentOf is the partitions a described member holds of one topic, and
// whether it has an assignment at all — a member mid-join has none, which is
// not the same as holding none.
func assignmentOf(m kadm.DescribedGroupMember, topic string) ([]int32, bool) {
	c, ok := m.Assigned.AsConsumer()
	if !ok {
		return nil, false
	}
	for _, at := range c.Topics {
		if at.Topic == topic {
			return at.Partitions, true
		}
	}
	return nil, true
}

// awaitMember waits for the group's member with this client id to satisfy
// want, and returns it. This is how every wait in this file is made: on what
// the coordinator says, rather than on a sleep long enough to be probably
// right.
//
// describe is what the member looked like on the last poll, for the failure
// message — the useful half of which is usually that the member was not there.
func awaitMember(
	t *testing.T,
	adm *kadm.Client,
	group, clientID, what string,
	want func(kadm.DescribedGroupMember) bool,
	describe func(kadm.DescribedGroupMember) string,
) kadm.DescribedGroupMember {
	t.Helper()

	var found kadm.DescribedGroupMember
	var last string
	require.Eventuallyf(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), awaitTimeout)
		defer cancel()
		groups, err := adm.DescribeGroups(ctx, group)
		if err != nil {
			last = err.Error()
			return false
		}
		for _, m := range groups[group].Members {
			if m.ClientID != clientID {
				continue
			}
			last = describe(m)
			if want(m) {
				found = m
				return true
			}
			return false
		}
		last = fmt.Sprintf("%s is not in the group (state %s)", clientID, groups[group].State)
		return false
	}, awaitTimeout, pollInterval, "%s never %s (last: %s)", clientID, what, &last)
	return found
}

// awaitAssignment waits until a member holds n partitions of the topic, and
// returns which, so a test can produce to a partition that member is already
// fetching.
func awaitAssignment(t *testing.T, adm *kadm.Client, group, topic, clientID string, n int) []int32 {
	t.Helper()
	m := awaitMember(t, adm, group, clientID, fmt.Sprintf("held %d partitions of %s", n, topic),
		func(m kadm.DescribedGroupMember) bool {
			held, ok := assignmentOf(m, topic)
			return ok && len(held) == n
		},
		func(m kadm.DescribedGroupMember) string {
			held, ok := assignmentOf(m, topic)
			if !ok {
				return "it has no assignment yet"
			}
			return fmt.Sprintf("it holds %v", held)
		})
	held, _ := assignmentOf(m, topic)
	return held
}

// awaitRejoin waits until a member is in the group under a member id other
// than the one it had, which is what a member that was removed and came back
// looks like from the coordinator.
func awaitRejoin(t *testing.T, adm *kadm.Client, group, clientID, was string) {
	t.Helper()
	awaitMember(t, adm, group, clientID, "rejoined under a new member id",
		func(m kadm.DescribedGroupMember) bool { return m.MemberID != was },
		func(m kadm.DescribedGroupMember) string {
			return fmt.Sprintf("it is still %s", m.MemberID)
		})
}

// ── subscribers ───────────────────────────────────────────────────────────────

// delivery is one record as the subscriber saw it, taken from the settler on
// its context rather than from the record, because that is all a subscriber
// has.
type delivery struct {
	// ctx is what carries the settler, so settling a delivery from a test is
	// the same act as settling it from a configuration several bus hops away.
	ctx     context.Context
	payload string
}

// recorder keeps every delivery. It settles nothing itself: under AckManual
// the test is the configuration, and settling in a particular order is what
// several of these tests are about.
type recorder struct {
	bus.BaseSubscriber

	mu   sync.Mutex
	seen []delivery
}

func newRecorder() *recorder { return &recorder{} }

func (r *recorder) OnEvent(ctx context.Context, _ string, msg any, _ map[string]string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seen = append(r.seen, delivery{ctx: ctx, payload: fmt.Sprint(msg)})
	return nil
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.seen)
}

// deliveries returns a copy, so a caller can read it while the poll loop is
// still appending.
func (r *recorder) deliveries() []delivery {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]delivery(nil), r.seen...)
}

func (r *recorder) await(t *testing.T, n int) []delivery {
	t.Helper()
	require.Eventuallyf(t, func() bool { return r.count() >= n },
		awaitTimeout, pollInterval, "only %d of %d records were delivered", r.count(), n)
	return r.deliveries()
}

// ── 1. OnPartitionsLost ───────────────────────────────────────────────────────

// A member that loses its partitions to a fencing rather than to an orderly
// revoke must still forget them, or a settle arriving afterwards advances a
// mark another member of the group now owns — committing past records that
// member is still working on, permanently and silently. The revoke half of
// that is unit-tested; this is the other half, and until this test existed
// OnPartitionsLost had never run once.
//
// Reaching it takes more than a rebalance, which is the thing worth recording
// here. franz-go revokes cleanly before it rejoins a group, however the
// rebalance came about — a member blocked past its rebalance timeout and
// dropped from the group included, which is the obvious way to arrange this
// and goes down the revoke path all the same. OnPartitionsLost is reached only
// from a heartbeat refused for a reason that is *not* a rebalance in progress:
// an unknown member or a fenced instance, where the group has already moved on
// without this member and nothing it writes can be trusted.
//
// So the fencing here is the broker's own doing rather than a timing accident.
// The member joins as a static member, and the group is told to drop that
// instance id through the admin API — the same call an operator makes to retire
// one. Its next heartbeat is then refused as a fenced instance, which is
// exactly the condition OnPartitionsLost exists for.
func TestAFencedMemberRefusesToSettleThePartitionsItLost(t *testing.T) {
	addrs := brokerAddrs(t)
	adm := admin(t, addrs)
	topic := newTopic(t, adm, 2)
	group := uniqueName(t, "group")

	// A static member can be named by the admin API, which is what makes the
	// fencing something a test can cause rather than wait for. The heartbeat is
	// brought in so the fenced member hears about it promptly; the session
	// timeout is left at the broker's own floor, because nothing here needs it
	// shorter and a member on a one-second session is how this test would start
	// failing on a loaded runner.
	member := func(instance string) []kgo.Opt {
		return []kgo.Opt{
			kgo.InstanceID(instance),
			kgo.SessionTimeout(6 * time.Second),
			kgo.HeartbeatInterval(500 * time.Millisecond),
		}
	}

	// AckManual on both, so a record stays unsettled until this test settles
	// it — after the fencing, which is the interleaving under test.
	fenced := newRecorder()
	a := startConsumer(t, addrs, "member-a", group, topic, AckManual, fenced, member("a")...)
	survivor := newRecorder()
	startConsumer(t, addrs, "member-b", group, topic, AckManual, survivor, member("b")...)

	// One partition each, so the record below goes to a partition member-a is
	// already fetching and member-b is the one it will be handed to.
	mine := awaitAssignment(t, adm, group, topic, "member-a", 1)
	awaitAssignment(t, adm, group, topic, "member-b", 1)
	lost := mine[0]

	producerFor(t, addrs, topic)(lost, "held")
	held := fenced.await(t, 1)[0]
	require.Equal(t, 1, a.Unsettled())

	was := awaitMember(t, adm, group, "member-a", "was in the group",
		func(kadm.DescribedGroupMember) bool { return true },
		func(m kadm.DescribedGroupMember) string { return m.MemberID }).MemberID

	// The fencing. The group drops the instance id, and member-a learns of it
	// from its next heartbeat.
	ctx, cancel := context.WithTimeout(context.Background(), awaitTimeout)
	defer cancel()
	left, err := adm.LeaveGroup(ctx, kadm.LeaveGroup(group).
		InstanceIDs("a").
		Reason("vinculum-kafka integration test: fencing member-a"))
	require.NoError(t, err)
	require.NoError(t, left.Error())

	// A barrier on the handler having run that does not depend on what the
	// handler did. A fenced session is torn down — OnPartitionsLost included —
	// before the client rejoins, so a new member id for the same instance means
	// every callback the loss runs has returned, whether or not it dropped
	// anything. Waiting on the drop itself would make a dropless build fail
	// here, on the wait, rather than on the assertion below that is the subject.
	awaitRejoin(t, adm, group, "member-a", was)

	// The point of all of it. The settle is refused, and says which of the two
	// things that retire a window happened to this one.
	settled, err := bus.SettlerFromContext(held.ctx).Ack(context.Background())
	require.Error(t, err, "a fenced member settled a record whose partition it had lost")
	assert.True(t, bus.IsStale(err))
	assert.Contains(t, err.Error(), reasonReassigned)
	assert.False(t, settled)

	// And the mark it would have moved was never written, which is the harm the
	// refusal avoids rather than a restatement of it: whoever holds that
	// partition now is working from the offset the group last committed, and
	// the record is theirs to handle.
	assert.NotContains(t, committed(t, adm, group, topic), lost,
		"the fenced member committed a mark for a partition it had lost")
}

// ── 2. a multi-member, multi-partition group ──────────────────────────────────

// The tracker holding one window per partition is unit-tested against a map it
// is handed. What it has never met is a real coordinator: an assignment it did
// not choose, split across two members, with the marks read back from the
// broker rather than reconstructed by replaying the log.
//
// Four partitions and four different settle orders, so the expected answer
// differs per partition and a tracker that kept one window for the lot, or
// advanced to the highest completion rather than over a contiguous prefix,
// cannot produce it:
//
//	p0  every record settled in order        → the mark passes all three
//	p1  the first and last settled           → the mark stops at the gap
//	p2  only the last settled                → nothing is committable at all
//	p3  every record settled in reverse      → the mark passes all three
//
// p1 against p3 is the pair that matters: the same two outcomes under the two
// orders that a "highest completed offset" would confuse.
func TestAGroupOfTwoKeepsItsPartitionsApart(t *testing.T) {
	addrs := brokerAddrs(t)
	adm := admin(t, addrs)
	const partitions = 4
	const perPartition = 3
	topic := newTopic(t, adm, partitions)
	group := uniqueName(t, "group")

	// AckManual, because the settle order is the subject: under
	// AckAfterHandling the framework settles each record as its delivery
	// returns, and every partition would commit the same prefix.
	left, right := newRecorder(), newRecorder()
	a := startConsumer(t, addrs, "member-a", group, topic, AckManual, left)
	b := startConsumer(t, addrs, "member-b", group, topic, AckManual, right)

	// Two each, from the coordinator. Which member holds which is its decision
	// and not this test's, so the test reads it rather than assuming it.
	aHolds := awaitAssignment(t, adm, group, topic, "member-a", partitions/2)
	bHolds := awaitAssignment(t, adm, group, topic, "member-b", partitions/2)
	require.ElementsMatch(t, []int32{0, 1, 2, 3}, append(append([]int32{}, aHolds...), bHolds...),
		"the two members between them should hold every partition exactly once")

	// A fresh topic, so the i'th record on a partition is at offset i, and the
	// payload names the record a settle is about.
	produce := producerFor(t, addrs, topic)
	for p := int32(0); p < partitions; p++ {
		bodies := make([]string, perPartition)
		for i := range bodies {
			bodies[i] = recordName(p, int64(i))
		}
		produce(p, bodies...)
	}

	// Each member sees its own partitions and no others, which is the first
	// half of keeping them apart — before any settling, and asserted against
	// what the coordinator said rather than against a constant.
	assert.ElementsMatch(t, aHolds, partitionsSeen(left.await(t, perPartition*len(aHolds))),
		"member-a was delivered records from partitions it does not hold")
	assert.ElementsMatch(t, bHolds, partitionsSeen(right.await(t, perPartition*len(bHolds))),
		"member-b was delivered records from partitions it does not hold")

	// The four settle orders. Every one of them is a settle a configuration
	// could make, from either member, in any order.
	held := map[string]delivery{}
	for _, d := range append(left.deliveries(), right.deliveries()...) {
		held[d.payload] = d
	}
	ack := func(p int32, offset int64) {
		t.Helper()
		d, ok := held[recordName(p, offset)]
		require.Truef(t, ok, "%s was never delivered", recordName(p, offset))
		settled, err := bus.SettlerFromContext(d.ctx).Ack(context.Background())
		require.NoError(t, err)
		require.True(t, settled)
	}
	ack(0, 0)
	ack(0, 1)
	ack(0, 2)
	ack(1, 0)
	ack(1, 2)
	ack(2, 2)
	ack(3, 2)
	ack(3, 1)
	ack(3, 0)

	// Every mark those settles moved has been accepted by Kafka. A barrier on
	// the commits having *landed* rather than on their values, so a build that
	// commits the wrong marks still reaches the assertion below instead of
	// failing here with nothing to say.
	require.Eventually(t, func() bool {
		return len(a.tracker.commitReady()) == 0 && len(b.tracker.commitReady()) == 0
	}, awaitTimeout, pollInterval, "the broker never accepted the marks the settles moved")

	// The broker's own answer. A committed offset is the next record to
	// consume, so a mark that passed all three of a partition's records is 3.
	got := map[int32]int64{}
	for p, o := range committed(t, adm, group, topic) {
		got[p] = o.At
	}
	assert.Equal(t, map[int32]int64{
		0: 3, // all three settled
		1: 1, // the gap at offset 1 holds the mark there
		3: 3, // all three settled, in reverse
		// p2 is absent: its oldest record never settled, so there is no prefix
		// to assert and nothing was ever committed for it.
	}, got)
}

// recordName is a record's payload, which names the partition and offset it
// was produced to so that a subscriber — which sees neither — can tell a
// settle for one record from a settle for another.
func recordName(partition int32, offset int64) string {
	return fmt.Sprintf("p%d-o%d", partition, offset)
}

// ── 3. the leader epoch on a commit ───────────────────────────────────────────

// The tracker does not hand Kafka a bare offset. It builds
// EpochOffset{epoch, offset} explicitly, carrying the leader epoch of the
// record the mark advanced past — which is what lets a broker refuse a commit
// made against a leadership the committer has fallen behind
// (FENCED_LEADER_EPOCH, UNKNOWN_LEADER_EPOCH). kfake does not validate it, so
// until this test the epoch was constructed and never checked by anything.
//
// Two halves, and the second is what makes the first worth asserting: the
// broker keeps the epoch it was given, and what it reports back changes with
// what it was sent. Without that, "the committed epoch is the log's epoch"
// would also hold of a receiver sending a constant, since a single broker's
// first leader epoch is zero.
func TestTheBrokerKeepsTheLeaderEpochTheTrackerCommits(t *testing.T) {
	addrs := brokerAddrs(t)
	adm := admin(t, addrs)
	topic := newTopic(t, adm, 1)
	group := uniqueName(t, "group")

	sub := newRecorder()
	c := startConsumer(t, addrs, "member", group, topic, AckManual, sub)
	awaitAssignment(t, adm, group, topic, "member", 1)

	producerFor(t, addrs, topic)(0, recordName(0, 0), recordName(0, 1))

	for _, d := range sub.await(t, 2) {
		settled, err := bus.SettlerFromContext(d.ctx).Ack(context.Background())
		require.NoError(t, err)
		require.True(t, settled)
	}
	require.Eventually(t, func() bool { return len(c.tracker.commitReady()) == 0 },
		awaitTimeout, pollInterval, "the broker never accepted the mark the settles moved")

	// The epoch these records actually carry, read straight off the log by a
	// client of its own. Taking it from the consumer's own tracker would make
	// the assertion below compare the code against itself.
	logEpoch := lastRecordEpoch(t, addrs, topic, 0, 2)
	require.GreaterOrEqual(t, logEpoch, int32(0),
		"sanity: the broker should report a leader epoch for a record it served")

	o, ok := committed(t, adm, group, topic)[0]
	require.True(t, ok, "nothing was committed")
	assert.EqualValues(t, 2, o.At, "the mark should have passed both records")
	assert.Equal(t, logEpoch, o.LeaderEpoch,
		"the broker did not keep the leader epoch the tracker committed")

	// What makes the assertion above mean something. A single broker's first
	// leader epoch is zero, so "the committed epoch is the log's epoch" would
	// also hold of a receiver that sent a constant zero, or of a broker that
	// reported one regardless of what it was sent. It does neither: commit the
	// same offset at an epoch that never existed and the broker hands *that*
	// back.
	//
	// Which is also the correction worth leaving here, because it is not what
	// this test was written expecting. **The coordinator does not validate the
	// leader epoch on a commit.** It stores it. The protocol lists
	// FENCED_LEADER_EPOCH and UNKNOWN_LEADER_EPOCH against OffsetCommit and
	// neither is raised by apache/kafka 4.4 for an epoch 50 above anything the
	// partition has had; the validation happens on the *fetch* side, where a
	// member compares the epoch it was given against the leader's own history
	// to detect a truncation. So the epoch is the committer's to get right, and
	// nothing downstream will catch it wrong — which is a reason for the
	// tracker to carry the record's own epoch rather than a weaker one.
	ctx, cancel := context.WithTimeout(context.Background(), awaitTimeout)
	defer cancel()
	accepted, err := c.commitTo(ctx, map[string]map[int32]kgo.EpochOffset{
		topic: {0: {Epoch: logEpoch + 50, Offset: 2}},
	})
	require.NoError(t, err)
	require.NotEmpty(t, accepted)
	assert.Equal(t, logEpoch+50, committed(t, adm, group, topic)[0].LeaderEpoch,
		"the epoch a commit carries is not what the broker reports back for it")
}

// lastRecordEpoch is the leader epoch of the n'th record on a partition, read
// with a client that is not in the group and settles nothing — an independent
// answer to what the log says, for comparing against what was committed.
func lastRecordEpoch(t *testing.T, addrs []string, topic string, partition int32, n int) int32 {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(addrs...),
		kgo.ClientID("vinculum-kafka-test-reader"),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			topic: {partition: kgo.NewOffset().At(0)},
		}),
	)
	require.NoError(t, err)
	defer cl.Close()

	ctx, cancel := context.WithTimeout(context.Background(), awaitTimeout)
	defer cancel()

	var epochs []int32
	for len(epochs) < n {
		fetches := cl.PollFetches(ctx)
		require.NoError(t, fetches.Err(), "reading the log back")
		fetches.EachRecord(func(r *kgo.Record) { epochs = append(epochs, r.LeaderEpoch) })
	}
	return epochs[n-1]
}

// partitionsSeen is the set of partitions a recorder's deliveries came from,
// read back out of the payloads.
func partitionsSeen(ds []delivery) []int32 {
	seen := map[int32]struct{}{}
	for _, d := range ds {
		var p int32
		var o int64
		if _, err := fmt.Sscanf(d.payload, "p%d-o%d", &p, &o); err == nil {
			seen[p] = struct{}{}
		}
	}
	out := make([]int32, 0, len(seen))
	for p := range seen {
		out = append(out, p)
	}
	return out
}
