package main

import (
	"math"
	"strconv"
	"strings"
)

func parseMemory(info string) map[string]float64 {
	mem := make(map[string]float64)
	for _, line := range strings.Split(info, "\n") {
		pair := strings.SplitN(strings.TrimSpace(line), ":", 2)
		if len(pair) != 2 {
			continue
		}
		switch pair[0] {
		case "used_memory", "used_memory_dataset", "maxmemory", "used_memory_peak", "used_memory_rss", "mem_fragmentation_ratio":
			if n, err := strconv.ParseFloat(pair[1], 64); err == nil && !math.IsInf(n, 0) && !math.IsNaN(n) {
				mem[pair[0]] = n
			}
		}
	}
	return mem
}
