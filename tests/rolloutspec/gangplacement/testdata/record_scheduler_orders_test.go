package gangpack

import "fmt"

// RecordSchedulerOrders prints the pair count and seed for each order that leaves a gang waiting.
func RecordSchedulerOrders(runOrder func(pairs int, seed uint64) bool) {
	for _, pairs := range []int{3, 4} {
		for seed := range uint64(2048) {
			if !runOrder(pairs, seed) {
				fmt.Printf("WAIT\t%d\t%d\n", pairs, seed)
			}
		}
	}
}
