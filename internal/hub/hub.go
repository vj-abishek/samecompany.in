package hub

import (
	"encoding/json"
	"sync"
)

type Event struct {
	Name string
	Data []byte
}

type Hub struct {
	mu      sync.RWMutex
	clients map[chan Event]struct{}
	last    Event
}

func New() *Hub {
	return &Hub{clients: make(map[chan Event]struct{})}
}

func (h *Hub) Connect() chan Event {
	ch := make(chan Event, 4)
	h.mu.Lock()
	h.clients[ch] = struct{}{}
	count := len(h.clients)
	h.mu.Unlock()
	h.broadcastCount(count)
	return ch
}

func (h *Hub) Disconnect(ch chan Event) {
	h.mu.Lock()
	delete(h.clients, ch)
	count := len(h.clients)
	close(ch)
	h.mu.Unlock()
	h.broadcastCount(count)
}

func (h *Hub) Broadcast(name string, data []byte) {
	ev := Event{Name: name, Data: data}
	h.mu.RLock()
	defer h.mu.RUnlock()
	for ch := range h.clients {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (h *Hub) SetLast(e Event) {
	h.mu.Lock()
	h.last = e
	h.mu.Unlock()
}

func (h *Hub) Last() Event {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.last
}

func (h *Hub) Count() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

func (h *Hub) broadcastCount(count int) {
	data, _ := json.Marshal(map[string]int{"count": count})
	ev := Event{Name: "listeners", Data: data}
	h.mu.RLock()
	defer h.mu.RUnlock()
	for ch := range h.clients {
		select {
		case ch <- ev:
		default:
		}
	}
}
