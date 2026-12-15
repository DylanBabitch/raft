// Storage[T] Interface & Disk/Memory impls
package raft

type Storage[T any] interface {
	Save(currentTerm uint64, votedFor uint64, log []LogEntry[T]) error
	Load() (uint64, uint64, []LogEntry[T], error)
}
