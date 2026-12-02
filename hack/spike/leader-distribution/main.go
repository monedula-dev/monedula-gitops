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

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", "localhost:19091", "comma-separated bootstrap servers")
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		fail("usage: show|config|reorder|front|assign|elect|pending ...")
	}

	adm, err := kadm.NewOptClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...))
	if err != nil {
		fail("client: %v", err)
	}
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
		pending(ctx, adm)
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

// pending lists every in-flight partition reassignment on the cluster.
func pending(ctx context.Context, adm *kadm.Client) {
	resps, err := adm.ListPartitionReassignments(ctx, nil)
	if err != nil {
		fail("list partition reassignments: %v", err)
	}
	n := 0
	for _, r := range resps.Sorted() {
		n++
		fmt.Printf("%s-%d replicas=%v adding=%v removing=%v\n",
			r.Topic, r.Partition, r.Replicas, r.AddingReplicas, r.RemovingReplicas)
	}
	fmt.Printf("%d reassignment(s) in flight\n", n)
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
