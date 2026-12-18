package raft

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// go test -run=^$ -bench=. -benchtime=2000x ./raft/
// disk benchmarks write to RAFT_BENCH_DIR (default: the package dir), since /tmp is often tmpfs

type benchNode struct {
	n       *Node[string]
	applied atomic.Uint64
	notify  chan struct{}
}

func benchDir(b *testing.B) string {
	parent := os.Getenv("RAFT_BENCH_DIR")
	if parent == "" {
		parent = "."
	}
	dir, err := os.MkdirTemp(parent, "raftbench-")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func newBenchCluster(b *testing.B, size int, disk bool) []*benchNode {
	addrs := freeAddrs(b, size)
	dir := ""
	if disk {
		dir = benchDir(b)
	}
	stop := make(chan struct{})
	var nodes []*benchNode
	for id := uint64(1); id <= uint64(size); id++ {
		var st Storage[string] = NewMemoryStorage[string]()
		if disk {
			fs, err := NewFileStorage[string](filepath.Join(dir, fmt.Sprintf("node%d.gob", id)))
			if err != nil {
				b.Fatal(err)
			}
			st = fs
		}
		ch := make(chan ApplyMsg[string], 1024)
		n, err := NewNode[string](id, addrs[id], addrs, st, ch)
		if err != nil {
			b.Fatal(err)
		}
		if err := n.Start(); err != nil {
			b.Fatal(err)
		}
		bn := &benchNode{n: n, notify: make(chan struct{}, 1)}
		nodes = append(nodes, bn)
		go func() {
			for {
				select {
				case m := <-ch:
					bn.applied.Store(m.Index)
					select {
					case bn.notify <- struct{}{}:
					default:
					}
				case <-stop:
					return
				}
			}
		}()
	}
	b.Cleanup(func() {
		for _, bn := range nodes {
			bn.n.Stop()
		}
		close(stop)
	})
	return nodes
}

// waits for a leader whose no-op is applied
func benchLeader(b *testing.B, nodes []*benchNode) *benchNode {
	var leader *benchNode
	waitFor(b, 5*time.Second, func() bool {
		for _, bn := range nodes {
			if _, isLeader := bn.n.State(); isLeader && bn.applied.Load() >= 1 {
				leader = bn
				return true
			}
		}
		return false
	}, "a leader")
	return leader
}

func (bn *benchNode) waitApplied(b *testing.B, index uint64) {
	timeout := time.After(10 * time.Second)
	for bn.applied.Load() < index {
		select {
		case <-bn.notify:
		case <-timeout:
			b.Fatalf("index %d not applied after 10s", index)
		}
	}
}

func storageName(disk bool) string {
	if disk {
		return "disk"
	}
	return "memory"
}

// proposes b.N entries back to back, then waits for all of them to apply on the leader
func BenchmarkThroughput(b *testing.B) {
	for _, disk := range []bool{false, true} {
		for _, size := range []int{1, 3, 5} {
			b.Run(fmt.Sprintf("%s/nodes=%d", storageName(disk), size), func(b *testing.B) {
				leader := benchLeader(b, newBenchCluster(b, size, disk))
				b.ResetTimer()
				var last uint64
				for range b.N {
					index, _, ok := leader.n.Propose("set key value")
					if !ok {
						b.Fatal("lost leadership")
					}
					last = index
				}
				leader.waitApplied(b, last)
				b.StopTimer()
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "commits/s")
			})
		}
	}
}

// one entry at a time, propose until applied on the leader
func BenchmarkLatency(b *testing.B) {
	for _, disk := range []bool{false, true} {
		for _, size := range []int{1, 3, 5} {
			b.Run(fmt.Sprintf("%s/nodes=%d", storageName(disk), size), func(b *testing.B) {
				leader := benchLeader(b, newBenchCluster(b, size, disk))
				var lat []time.Duration
				for b.Loop() {
					start := time.Now()
					index, _, ok := leader.n.Propose("set key value")
					if !ok {
						b.Fatal("lost leadership")
					}
					leader.waitApplied(b, index)
					lat = append(lat, time.Since(start))
				}
				slices.Sort(lat)
				b.ReportMetric(float64(lat[len(lat)/2].Microseconds()), "p50-us")
				b.ReportMetric(float64(lat[len(lat)*99/100].Microseconds()), "p99-us")
			})
		}
	}
}

// Save rewrites the whole log, so cost grows with log length
func BenchmarkFileStorageSave(b *testing.B) {
	for _, size := range []int{1, 1000, 10000, 100000} {
		b.Run(fmt.Sprintf("log=%d", size), func(b *testing.B) {
			s, err := NewFileStorage[string](filepath.Join(benchDir(b), "state.gob"))
			if err != nil {
				b.Fatal(err)
			}
			st := PersistentState[string]{CurrentTerm: 1, Log: make([]LogEntry[string], size)}
			for i := range st.Log {
				st.Log[i] = LogEntry[string]{Command: "set key value", Term: 1}
			}
			for b.Loop() {
				if err := s.Save(st); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
