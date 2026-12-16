// Storage[T] Interface & Disk/Memory impls
package raft

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"sync"
)

type PersistentState[T any] struct {
	CurrentTerm uint64
	HasVote     bool
	VotedFor    uint64 // valid only when HasVote is true
	Log         []LogEntry[T]
}

type MemoryStorage[T any] struct {
	Mu    sync.Mutex
	State PersistentState[T]
}

type Storage[T any] interface {
	//Returns nil when state would survive crash
	//Must copy Log from PersistentState[T]
	Save(PersistentState[T]) error
	Load() (PersistentState[T], error)
}

type FileStorage[T any] struct {
	path string
	mu   sync.Mutex
}

func NewFileStorage[T any](path string) (*FileStorage[T], error) {
	dir := filepath.Dir(path)
	info, err := os.Stat(dir)
	if err != nil {
		return nil, fmt.Errorf("file storage %s: check parent directory: %w", path, err)
	} else if !info.IsDir() {
		return nil, fmt.Errorf("file storage %s: parent %s is not a directory", path, dir)
	}

	return &FileStorage[T]{
		path: path,
		mu:   sync.Mutex{},
	}, nil
}

func (s *FileStorage[T]) Save(state PersistentState[T]) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var buf bytes.Buffer

	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(state); err != nil {
		return fmt.Errorf("file storage %s: encode state (term %d, %d log entries): %w",
			s.path, state.CurrentTerm, len(state.Log), err)
	}

	f, err := os.CreateTemp(filepath.Dir(s.path), "state-*.tmp")
	if err != nil {
		return fmt.Errorf("file storage %s: create temp file: %w", s.path, err)
	}

	tmpName := f.Name()

	defer func() {
		if tmpName != "" {
			os.Remove(tmpName)
		}
	}()

	if _, err := f.Write(buf.Bytes()); err != nil {
		f.Close()
		return fmt.Errorf("file storage %s: write %d bytes to temp file: %w", s.path, buf.Len(), err)
	}

	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("file storage %s: sync temp file: %w", s.path, err)
	}

	if err := f.Close(); err != nil {
		return fmt.Errorf("file storage %s: close temp file: %w", s.path, err)
	}

	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("file storage %s: replace state file with temp file: %w", s.path, err)
	}

	tmpName = ""

	if f, err = os.Open(filepath.Dir(s.path)); err != nil {
		return fmt.Errorf("file storage %s: open parent directory to sync rename: %w", s.path, err)
	}

	if err = f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("file storage %s: sync parent directory after rename: %w", s.path, err)
	}

	if err = f.Close(); err != nil {
		return fmt.Errorf("file storage %s: close parent directory: %w", s.path, err)
	}

	return nil
}

func (s *FileStorage[T]) Load() (PersistentState[T], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := os.Stat(s.path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return PersistentState[T]{}, nil
		} else {
			return PersistentState[T]{}, fmt.Errorf("fille store %s: error opening file: %w", s.path, err)
		}
	}

	data, err := os.ReadFile(s.path)
	if err != nil {
		return PersistentState[T]{}, fmt.Errorf("file storage %s: read file %w", s.path, err)
	}
	dec := gob.NewDecoder(bytes.NewReader(data))
	var state PersistentState[T]
	if err := dec.Decode(&state); err != nil {
		return PersistentState[T]{}, fmt.Errorf("file storage %s: decoding file: %w", s.path, err)
	}
	return state, nil
}

// Exits if save fails
func (n *Node[T]) mustSave() {
	has_vote := n.votedFor != nil
	voted_for := uint64(0)
	if has_vote {
		voted_for = *n.votedFor
	}
	if err := n.storage.Save(PersistentState[T]{n.currentTerm, has_vote, voted_for, n.log}); err != nil {
		log.Fatalf("raft: node %d: failed to persist state (term %d): %v", n.id, n.currentTerm, err)
	}
}

func restore[T any](storage Storage[T]) (uint64, *uint64, []LogEntry[T], error) {
	state, err := storage.Load()
	if err != nil {
		return 0, nil, nil, fmt.Errorf("Error while loading: %w", err)
	}
	log := state.Log
	if len(log) == 0 {
		log = []LogEntry[T]{{Term: 0}}
	}
	var voted_for *uint64
	if state.HasVote {
		voted_for = &state.VotedFor
	}
	return state.CurrentTerm, voted_for, log, nil
}
