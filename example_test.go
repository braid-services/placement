package placement_test

import (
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
