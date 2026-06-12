package main

import (
	"strings"
	"sync"
	"time"
)

type LogEntry struct {
	ID          string    `json:"id"`
	ServiceName string    `json:"service_name"`
	Level       string    `json:"level"`
	Message     string    `json:"message"`
	Timestamp   time.Time `json:"timestamp"`
}

type Store struct {
	mu      sync.RWMutex
	entries []LogEntry
}

func NewStore() *Store {
	return &Store{entries: make([]LogEntry, 0, 1024)}
}

func (s *Store) Add(e LogEntry) {
	s.mu.Lock()
	s.entries = append(s.entries, e)
	s.mu.Unlock()
}

func (s *Store) Query(service, level string) []LogEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]LogEntry, 0)
	for _, e := range s.entries {
		if service != "" && !strings.EqualFold(e.ServiceName, service) {
			continue
		}
		if level != "" && !strings.EqualFold(e.Level, level) {
			continue
		}
		result = append(result, e)
	}
	return result
}

func (s *Store) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.entries)
}
