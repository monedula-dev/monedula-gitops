//go:build spike

// Command leader-distribution is a throwaway probe for the leader distribution
// spike (docs/design/2026-12-01-leader-distribution-phase2-spike-plan.md). It
// uses the same admin client (franz-go kadm) the product would use, so a
// broker rejection seen here is the rejection the product would get.
//
//	go run -tags spike ./hack/spike/leader-distribution -brokers localhost:19091 show   <topic>
//	go run -tags spike ./hack/spike/leader-distribution -brokers localhost:19091 config <topic>
//	go run -tags spike ./hack/spike/leader-distribution -brokers localhost:19091 reorder <topic> <rack>
//	go run -tags spike ./hack/spike/leader-distribution -brokers localhost:19091 front   <topic> <partition> <broker>
//	go run -tags spike ./hack/spike/leader-distribution -brokers localhost:19091 assign  <topic> <partition> <b1,b2,...>
//	go run -tags spike ./hack/spike/leader-distribution -brokers localhost:19091 elect   <topic>
//	go run -tags spike ./hack/spike/leader-distribution -brokers localhost:19091 pending
//	go run -tags spike ./hack/spike/leader-distribution -brokers localhost:19091 observers <topic>
//	go run -tags spike ./hack/spike/leader-distribution -brokers localhost:19091 assignobs <topic> <partition> <b1,b2,...> <o1,o2,...>
//
// observers and assignobs use Confluent's tagged field 10000 ("Observers") on
// MetadataResponse and AlterPartitionReassignmentsRequest partitions, sent and
// read through franz-go's unknown-tags support.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"encoding/binary"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func main() {
	brokers := flag.String("brokers", "localhost:19091", "comma-separated bootstrap servers")
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		fail("usage: show|config|reorder|front|assign|elect|pending ...")
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...))
	if err != nil {
		fail("client: %v", err)
	}
	adm := kadm.NewClient(cl)
	defer adm.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	switch args[0] {
	case "show":
		need(args, 2)
		show(ctx, adm, args[1])
	case "config":
		need(args, 2)
		config(ctx, adm, args[1])
	case "reorder":
		need(args, 3)
		reorder(ctx, adm, args[1], args[2])
	case "front":
		need(args, 4)
		front(ctx, adm, args[1], atoi32(args[2]), atoi32(args[3]))
	case "assign":
		need(args, 4)
		var replicas []int32
		for _, s := range strings.Split(args[3], ",") {
			replicas = append(replicas, atoi32(s))
		}
		assign(ctx, adm, args[1], map[int32][]int32{atoi32(args[2]): replicas})
	case "elect":
		need(args, 2)
		elect(ctx, adm, args[1])
	case "pending":
		pending(ctx, cl)
	case "observers":
		need(args, 2)
		observers(ctx, cl, args[1])
	case "assignobs":
		need(args, 5)
		assignObs(ctx, cl, args[1], atoi32(args[2]), ids(args[3]), ids(args[4]))
	default:
		fail("unknown command %q", args[0])
	}
}

// racks returns broker id -> rack ("" when the broker has none).
func racks(ctx context.Context, adm *kadm.Client) map[int32]string {
	bs, err := adm.ListBrokers(ctx)
	if err != nil {
		fail("list brokers: %v", err)
	}
	out := map[int32]string{}
	for _, b := range bs {
		if b.Rack != nil {
			out[b.NodeID] = *b.Rack
		} else {
			out[b.NodeID] = ""
		}
	}
	return out
}

func partitions(ctx context.Context, adm *kadm.Client, topic string) []kadm.PartitionDetail {
	tds, err := adm.ListTopics(ctx, topic)
	if err != nil {
		fail("list topics: %v", err)
	}
	td, ok := tds[topic]
	if !ok || td.Err != nil {
		fail("topic %q: missing or error %v", topic, td.Err)
	}
	return td.Partitions.Sorted()
}

// show prints every partition with the rack of each replica, and the count of
// preferred leaders (first replica) and actual leaders per rack.
func show(ctx context.Context, adm *kadm.Client, topic string) {
	rk := racks(ctx, adm)
	preferred, actual := map[string]int{}, map[string]int{}
	for _, p := range partitions(ctx, adm, topic) {
		var reps []string
		for _, r := range p.Replicas {
			reps = append(reps, fmt.Sprintf("%d(%s)", r, rk[r]))
		}
		fmt.Printf("p%-3d leader=%d(%s) replicas=[%s] isr=%v\n",
			p.Partition, p.Leader, rk[p.Leader], strings.Join(reps, " "), p.ISR)
		if len(p.Replicas) > 0 {
			preferred[rk[p.Replicas[0]]]++
		}
		actual[rk[p.Leader]]++
	}
	fmt.Printf("preferred leaders by rack: %s\n", counts(preferred))
	fmt.Printf("actual leaders by rack:    %s\n", counts(actual))
}

// config prints the topic's placement-related configs with their source, to
// see whether a broker-level default constraint is visible on the topic.
func config(ctx context.Context, adm *kadm.Client, topic string) {
	rcs, err := adm.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		fail("describe configs: %v", err)
	}
	for _, rc := range rcs {
		if rc.Err != nil {
			fail("describe configs %s: %v", rc.Name, rc.Err)
		}
		for _, c := range rc.Configs {
			if !strings.Contains(c.Key, "placement") && c.Key != "min.insync.replicas" {
				continue
			}
			v := "<nil>"
			if c.Value != nil {
				v = *c.Value
			}
			fmt.Printf("%s = %s (source %v)\n", c.Key, v, c.Source)
		}
	}
}

// reorder moves, for every ODD partition, the first replica that sits in rack
// to the front of the replica list. The replica set is unchanged.
func reorder(ctx context.Context, adm *kadm.Client, topic, rack string) {
	rk := racks(ctx, adm)
	plan := map[int32][]int32{}
	for _, p := range partitions(ctx, adm, topic) {
		if p.Partition%2 == 0 || len(p.Replicas) == 0 || rk[p.Replicas[0]] == rack {
			continue
		}
		idx := -1
		for i, r := range p.Replicas {
			if rk[r] == rack {
				idx = i
				break
			}
		}
		if idx < 0 {
			fmt.Printf("p%d: no replica in rack %q, skipped\n", p.Partition, rack)
			continue
		}
		plan[p.Partition] = moveToFront(p.Replicas, idx)
	}
	assign(ctx, adm, topic, plan)
}

// front moves one named broker to the front of one partition's replica list.
func front(ctx context.Context, adm *kadm.Client, topic string, partition, broker int32) {
	for _, p := range partitions(ctx, adm, topic) {
		if p.Partition != partition {
			continue
		}
		for i, r := range p.Replicas {
			if r == broker {
				assign(ctx, adm, topic, map[int32][]int32{partition: moveToFront(p.Replicas, i)})
				return
			}
		}
		fail("broker %d is not a replica of %s-%d (%v)", broker, topic, partition, p.Replicas)
	}
	fail("partition %d not found", partition)
}

func moveToFront(replicas []int32, idx int) []int32 {
	out := []int32{replicas[idx]}
	out = append(out, replicas[:idx]...)
	return append(out, replicas[idx+1:]...)
}

// assign submits the given replica lists and prints the per-partition result,
// including the broker's error code and message on rejection.
func assign(ctx context.Context, adm *kadm.Client, topic string, plan map[int32][]int32) {
	if len(plan) == 0 {
		fmt.Println("nothing to assign")
		return
	}
	var req kadm.AlterPartitionAssignmentsReq
	for p, replicas := range plan {
		fmt.Printf("request p%d -> %v\n", p, replicas)
		req.Assign(topic, p, replicas)
	}
	resps, err := adm.AlterPartitionAssignments(ctx, req)
	if err != nil {
		fail("alter partition assignments (request level): %v", err)
	}
	for _, r := range resps.Sorted() {
		if r.Err != nil {
			fmt.Printf("result p%d REJECTED: %v (%s)\n", r.Partition, r.Err, r.ErrMessage)
		} else {
			fmt.Printf("result p%d accepted\n", r.Partition)
		}
	}
}

// elect triggers a preferred-leader election for every partition of the topic.
func elect(ctx context.Context, adm *kadm.Client, topic string) {
	var set kadm.TopicsSet
	for _, p := range partitions(ctx, adm, topic) {
		set.Add(topic, p.Partition)
	}
	res, err := adm.ElectLeaders(ctx, kadm.ElectPreferredReplica, set)
	if err != nil {
		fail("elect leaders (request level): %v", err)
	}
	var ps []int
	for p := range res[topic] {
		ps = append(ps, int(p))
	}
	sort.Ints(ps)
	for _, p := range ps {
		r := res[topic][int32(p)]
		if r.Err != nil {
			// ELECTION_NOT_NEEDED is expected when the preferred replica already leads.
			fmt.Printf("elect p%d: %v (%s)\n", p, r.Err, r.ErrMessage)
		} else {
			fmt.Printf("elect p%d: ok\n", p)
		}
	}
}

// pending lists every in-flight partition reassignment on the cluster. It
// sends the raw request with null topics ("list everything"):
// kadm.ListPartitionReassignments returns an empty result without contacting
// the broker when it is given no topics.
func pending(ctx context.Context, cl *kgo.Client) {
	req := kmsg.NewPtrListPartitionReassignmentsRequest()
	req.Topics = nil
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		fail("list partition reassignments: %v", err)
	}
	if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
		msg := ""
		if resp.ErrorMessage != nil {
			msg = *resp.ErrorMessage
		}
		fail("list partition reassignments: %v %s", err, msg)
	}
	sort.Slice(resp.Topics, func(i, j int) bool { return resp.Topics[i].Topic < resp.Topics[j].Topic })
	n := 0
	for _, t := range resp.Topics {
		sort.Slice(t.Partitions, func(i, j int) bool { return t.Partitions[i].Partition < t.Partitions[j].Partition })
		for _, p := range t.Partitions {
			n++
			fmt.Printf("%s-%d replicas=%v adding=%v removing=%v\n",
				t.Topic, p.Partition, p.Replicas, p.AddingReplicas, p.RemovingReplicas)
		}
	}
	fmt.Printf("%d reassignment(s) in flight\n", n)
}

// observersTag is Confluent Server's tagged field carrying the observers of a
// partition (kafka-clients-*-ce.jar, common/message/*.json).
const observersTag = 10000

// encodeIDs encodes a compact (flexible-version) int32 array.
func encodeIDs(v []int32) []byte {
	b := binary.AppendUvarint(nil, uint64(len(v))+1)
	for _, id := range v {
		b = binary.BigEndian.AppendUint32(b, uint32(id))
	}
	return b
}

func decodeIDs(b []byte) []int32 {
	n, w := binary.Uvarint(b)
	if w <= 0 || n == 0 {
		return nil
	}
	b = b[w:]
	out := make([]int32, 0, n-1)
	for i := uint64(0); i < n-1 && len(b) >= 4; i++ {
		out = append(out, int32(binary.BigEndian.Uint32(b)))
		b = b[4:]
	}
	return out
}

// observers prints, per partition, the replicas, ISR and the observers the
// broker reports in the tagged metadata field.
func observers(ctx context.Context, cl *kgo.Client, topic string) {
	req := kmsg.NewPtrMetadataRequest()
	rt := kmsg.NewMetadataRequestTopic()
	rt.Topic = kmsg.StringPtr(topic)
	req.Topics = append(req.Topics, rt)
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		fail("metadata: %v", err)
	}
	for _, t := range resp.Topics {
		sort.Slice(t.Partitions, func(i, j int) bool { return t.Partitions[i].Partition < t.Partitions[j].Partition })
		for _, p := range t.Partitions {
			var obs []int32
			tagged := false
			p.UnknownTags.Each(func(k uint32, v []byte) {
				if k == observersTag {
					tagged = true
					obs = decodeIDs(v)
				}
			})
			fmt.Printf("p%-3d leader=%d replicas=%v isr=%v observers=%v (tag present: %v)\n",
				p.Partition, p.Leader, p.Replicas, p.ISR, obs, tagged)
		}
	}
}

// assignObs submits one partition's replica list together with its observers
// in Confluent's tagged field.
func assignObs(ctx context.Context, cl *kgo.Client, topic string, partition int32, replicas, obs []int32) {
	req := kmsg.NewPtrAlterPartitionAssignmentsRequest()
	req.TimeoutMillis = 30000
	rp := kmsg.NewAlterPartitionAssignmentsRequestTopicPartition()
	rp.Partition = partition
	rp.Replicas = replicas
	rp.UnknownTags.Set(observersTag, encodeIDs(obs))
	rt := kmsg.NewAlterPartitionAssignmentsRequestTopic()
	rt.Topic = topic
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	fmt.Printf("request p%d -> replicas=%v observers=%v\n", partition, replicas, obs)
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		fail("alter partition assignments (request level): %v", err)
	}
	if e := kerr.ErrorForCode(resp.ErrorCode); e != nil {
		msg := ""
		if resp.ErrorMessage != nil {
			msg = *resp.ErrorMessage
		}
		fail("top-level error: %v (%s)", e, msg)
	}
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if e := kerr.ErrorForCode(p.ErrorCode); e != nil {
				msg := ""
				if p.ErrorMessage != nil {
					msg = *p.ErrorMessage
				}
				fmt.Printf("result p%d REJECTED: %v (%s)\n", p.Partition, e, msg)
			} else {
				fmt.Printf("result p%d accepted\n", p.Partition)
			}
		}
	}
}

func ids(s string) []int32 {
	var out []int32
	for _, x := range strings.Split(s, ",") {
		if x != "" {
			out = append(out, atoi32(x))
		}
	}
	return out
}

func counts(m map[string]int) string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	var parts []string
	for _, k := range ks {
		parts = append(parts, fmt.Sprintf("%s=%d", k, m[k]))
	}
	return strings.Join(parts, " ")
}

func need(args []string, n int) {
	if len(args) < n {
		fail("%s: expected %d argument(s)", args[0], n-1)
	}
}

func atoi32(s string) int32 {
	n, err := strconv.Atoi(s)
	if err != nil {
		fail("not a number: %q", s)
	}
	return int32(n)
}

func fail(format string, a ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", a...)
	os.Exit(1)
}
