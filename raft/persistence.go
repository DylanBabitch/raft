// Storage[T] Interface & Disk/Memory impls
package raft

type Storage[T any] interface {
	Save(currentTerm uint64, votedFor *uint64, log []LogEntry[T]) error
	Load() (uint64, uint64, []LogEntry[T], error)
}

func (n *Node[T]) save() error {
	return n.storage.Save(n.currentTerm, n.votedFor, n.log)
}

func (n *Node[T]) load() (uint64, uint64, []LogEntry[T], error) {
	return n.storage.Load()
}
