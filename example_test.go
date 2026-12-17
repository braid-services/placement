package placement_test

import (
	"context"
	"fmt"

	"braid.services/placement"
	"braid.services/proc"
)

func Example() {
	// In an application, pass node.Members instead.
	members := func() []proc.Member {
		return []proc.Member{
			{Name: "billing-a", Metadata: map[string]string{
				"service": "billing", "track": "stable", "zone": "eu-west-1a",
			}},
			{Name: "billing-b", Metadata: map[string]string{
				"service": "billing", "track": "canary", "zone": "eu-west-1b",
			}},
		}
	}
	picker := placement.New(members, "billing", "eu-west-1a")
	for _, track := range []string{"stable", "canary"} {
		target, err := picker.Pick(track)
		if err != nil {
			panic(err)
		}
		fmt.Println(track, target.Name)
	}
	// Output:
	// stable billing-a
	// canary billing-b
}

// A customer on the canary track is served by stable while no canary can
// take work.
func ExamplePicker_Pick_fallback() {
	members := []proc.Member{
		{Name: "billing-a", Metadata: map[string]string{"service": "billing", "track": "stable"}},
		{Name: "billing-b", Metadata: map[string]string{"service": "billing", "track": "canary"}},
	}
	picker := placement.New(func() []proc.Member { return members }, "billing", "")

	for _, draining := range []string{"false", "true"} {
		members[1].Metadata["draining"] = draining
		target, err := picker.Pick("canary", "stable")
		if err != nil {
			panic(err)
		}
		fmt.Println(target.Name, "on", target.Metadata["track"])
	}
	// Output:
	// billing-b on canary
	// billing-a on stable
}

// The node counts its member changes, and the picker scans the members only
// after one.
func ExampleCached() {
	var changes placement.Changes
	node, err := proc.NewNode(proc.Config{
		Name:  "checkout",
		Hooks: []proc.Hooks{changes.Hooks()},
	})
	if err != nil {
		panic(err)
	}
	defer func() { _ = node.Stop(context.Background()) }()

	billing := placement.New(node.Members, "billing", "eu-west-1a", placement.Cached(&changes))

	// This node has no Membership, so it lists no members.
	_, err = billing.Pick("stable")
	fmt.Println(err)
	// Output:
	// placement: no eligible target
}

func ExamplePicker_Acquire() {
	labels := map[string]string{"service": "billing", "track": "stable"}
	members := []proc.Member{
		{Name: "billing-1", Metadata: labels},
		{Name: "billing-2", Metadata: labels},
	}
	picker := placement.New(func() []proc.Member { return members }, "billing", "", placement.PowerOfTwo())

	first, done, err := picker.Acquire("stable")
	if err != nil {
		panic(err)
	}
	defer done()

	// While the first call is outstanding, the other replica is less busy.
	second, done, err := picker.Acquire("stable")
	if err != nil {
		panic(err)
	}
	defer done()

	fmt.Println("different replicas:", first.Name != second.Name)
	// Output:
	// different replicas: true
}
