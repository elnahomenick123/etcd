package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// ErrCompacted is returned when the requested revision has been compacted.
var ErrCompacted = errors.New("etcdserver: mvcc: required revision has been compacted")

// Event represents a key-value change.
type Event struct {
	Key      string
	Val      string
	Revision int64
}

// WatchRequest represents a request to start/resume a watch.
type WatchRequest struct {
	Key           string
	StartRevision int64
}

// WatchResponse represents a response sent to the client.
type WatchResponse struct {
	Events          []Event
	CompactRevision int64
	Canceled        bool
	Error           error
}

// Watcher represents an active watch subscription.
type Watcher struct {
	key           string
	startRevision int64
	ch            chan WatchResponse
	done          chan struct{}
}

// WatchableStore simulates the MVCC watchable store.
type WatchableStore struct {
	mu              sync.RWMutex
	revision        int64
	compactRevision int64
	history         []Event
	watchers        map[*Watcher]bool
}

func NewWatchableStore() *WatchableStore {
	return &WatchableStore{
		revision: 1,
		watchers: make(map[*Watcher]bool),
	}
}

func (s *WatchableStore) Put(key, val string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revision++
	ev := Event{Key: key, Val: val, Revision: s.revision}
	s.history = append(s.history, ev)

	for w := range s.watchers {
		if w.key == key || w.key == "" {
			select {
			case w.ch <- WatchResponse{Events: []Event{ev}}:
			case <-w.done:
			default:
			}
		}
	}
	return s.revision
}

func (s *WatchableStore) Compact(rev int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rev <= s.compactRevision {
		return nil
	}
	if rev > s.revision {
		rev = s.revision
	}
	s.compactRevision = rev

	var newHistory []Event
	for _, ev := range s.history {
		if ev.Revision >= rev {
			newHistory = append(newHistory, ev)
		}
	}
	s.history = newHistory

	for w := range s.watchers {
		if w.startRevision < rev {
			select {
			case w.ch <- WatchResponse{Canceled: true, CompactRevision: rev, Error: ErrCompacted}:
			case <-w.done:
			}
			close(w.done)
			delete(s.watchers, w)
		}
	}
	return nil
}

func (s *WatchableStore) Watch(key string, startRev int64) (*Watcher, error) { 
	s.mu.Lock()
	defer s.mu.Unlock()

	if startRev > 0 && startRev <= s.compactRevision {
		return nil, ErrCompacted
	}

	w := &Watcher{
		key:           key,
		startRevision: startRev,
		ch:            make(chan WatchResponse, 10),
		done:          make(chan struct{}),
	}

	if startRev > 0 {
		var catchup []Event
		for _, ev := range s.history {
			if ev.Revision >= startRev && (ev.Key == key || key == "") {
				catchup = append(catchup, ev)
			}
		}
		if len(catchup) > 0 {
			w.ch <- WatchResponse{Events: catchup}
		}
	}

	s.watchers[w] = true
	return w, nil
}

func (s *WatchableStore) CancelWatch(w *Watcher) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.watchers[w]; ok {
		close(w.done)
		delete(s.watchers, w)
	}
}

type WatchServer struct {
	store *WatchableStore
}

func NewWatchServer(store *WatchableStore) *WatchServer {
	return &WatchServer{store: store}
}

type WatchStream struct {
	ctx      context.Context
	cancel   context.CancelFunc
	server   *WatchServer
	reqCh    chan WatchRequest
	respCh   chan WatchResponse
	watchers map[int64]*Watcher
	nextID   int64
	mu       sync.Mutex
}

func (s *WatchServer) NewStream(ctx context.Context) *WatchStream {
	cCtx, cancel := context.WithCancel(ctx)
	stream := &WatchStream{
		ctx:      cCtx,
		cancel:   cancel,
		server:   s,
		reqCh:    make(chan WatchRequest, 10),
		respCh:   make(chan WatchResponse, 10),
		watchers: make(map[int64]*Watcher),
	}
	go stream.run()
	return stream
}

func (ws *WatchStream) Send(req WatchRequest) {
	select {
	case ws.reqCh <- req:
	case <-ws.ctx.Done():
	}
}

func (ws *WatchStream) Recv() <-chan WatchResponse {
	return ws.respCh
}

func (ws *WatchStream) Close() {
	ws.cancel()
}

func (ws *WatchStream) run() {
	defer func() {
		ws.mu.Lock()
		for _, w := range ws.watchers {
			ws.server.store.CancelWatch(w)
		}
		ws.mu.Unlock()
		close(ws.respCh)
	}()

	for {
		select {
		case <-ws.ctx.Done():
			return
		case req, ok := <-ws.reqCh:
			if !ok {
				return
			}
			ws.handleRequest(req)
		}
	}
}

func (ws *WatchStream) handleRequest(req WatchRequest) {
	ws.mu.Lock()
	defer ws.mu.Unlock()

	w, err := ws.server.store.Watch(req.Key, req.StartRevision)
	if err != nil {
		select {
		case ws.respCh <- WatchResponse{
			Canceled:        true,
			CompactRevision: ws.server.store.compactRevision,
			Error:           err,
		}:
		case <-ws.ctx.Done():
		}
		return
	}

	id := atomic.AddInt64(&ws.nextID, 1)
	ws.watchers[id] = w

	go func(id int64, w *Watcher) {
		for {
			select {
			case <-ws.ctx.Done():
				return
			case <-w.done:
				return
			case resp, ok := <-w.ch:
				if !ok {
					return
				}
				select {
				case ws.respCh <- resp:
				case <-ws.ctx.Done():
					return
				}
			}
		}
	}(id, w)
}

type ClientWatcher struct {
	server         *WatchServer
	key            string
	lastRev        int64
	eventCh        chan Event
	errCh          chan error
	ctx            context.Context
	cancel         context.CancelFunc
	stream         *WatchStream
	mu             sync.Mutex
	reconnectDelay time.Duration
}

func NewClientWatcher(ctx context.Context, server *WatchServer, key string, startRev int64) *ClientWatcher {
	cCtx, cancel := context.WithCancel(ctx)
	cw := &ClientWatcher{
		server:         server,
		key:            key,
		lastRev:        startRev,
		eventCh:        make(chan Event, 100),
		errCh:          make(chan error, 10),
		ctx:            cCtx,
		cancel:         cancel,
		reconnectDelay: 10 * time.Millisecond,
	}
	go cw.run()
	return cw
}

func (cw *ClientWatcher) run() {
	for {
		select {
		case <-cw.ctx.Done():
			return
		default:
		}

		stream := cw.server.NewStream(cw.ctx)
		cw.mu.Lock()
		cw.stream = stream
		cw.mu.Unlock()

		stream.Send(WatchRequest{Key: cw.key, StartRevision: cw.lastRev})

		err := cw.readStream(stream)
		if err != nil {
			if errors.Is(err, ErrCompacted) {
				select {
			case cw.errCh <- err:
			case <-cw.ctx.Done():
			}
			return
		}
			select {
			case <-time.After(cw.reconnectDelay):
			case <-cw.ctx.Done():
				return
			}
		}
	}
}

func (cw *ClientWatcher) readStream(stream *WatchStream) error {
	for {
		select {
		case <-cw.ctx.Done():
			return cw.ctx.Err()
		case resp, ok := <-stream.Recv():
			if !ok {
				return errors.New("stream closed")
			}
			if resp.Error != nil {
				return resp.Error
			}
			if resp.Canceled {
				if resp.CompactRevision > 0 {
					return ErrCompacted
				}
				return errors.New("watch canceled")
			}
			for _, ev := range resp.Events {
				if ev.Revision > cw.lastRev {
					cw.lastRev = ev.Revision
				}
				select {
				case cw.eventCh <- ev:
				case <-cw.ctx.Done():
					return cw.ctx.Err()
				}
			}
		}
	}
}

func (cw *ClientWatcher) Events() <-chan Event {
	return cw.eventCh
}

func (cw *ClientWatcher) Errors() <-chan error {
	return cw.errCh
}

func (cw *ClientWatcher) Close() {
	cw.cancel()
}

func runIntegrationTest() error { 
	store := NewWatchableStore()
	server := NewWatchServer(store)

	for i := 1; i <= 10; i++ {
		store.Put("foo", fmt.Sprintf("bar%d", i))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cw := NewClientWatcher(ctx, server, "foo", 2)

	select {
	case ev := <-cw.Events():
		if ev.Revision != 2 {
			return fmt.Errorf("expected revision 2, got %d", ev.Revision)
		}
	case <-time.After(1 * time.Second):
		return fmt.Errorf("timeout waiting for initial events")
	}

	cw.mu.Lock()
	if cw.stream != nil {
		cw.stream.Close()
	}
	cw.mu.Unlock()

	err := store.Compact(8)
	if err != nil {
		return fmt.Errorf("compaction failed: %w", err)
	}

	select {
	case err := <-cw.Errors():
		if !errors.Is(err, ErrCompacted) {
			return fmt.Errorf("expected ErrCompacted, got %v", err)
		}
	case <-time.After(2 * time.Second):
		return fmt.Errorf("timeout waiting for compaction error")
	}

	fmt.Println("Integration test passed successfully!")
	return nil
}

func main() {
	runtime.GC()
	initialGoroutines := runtime.NumGoroutine()

	if err := runIntegrationTest(); err != nil {
		fmt.Printf("Test failed: %v\n", err)
		os.Exit(1)
	}

	time.Sleep(100 * time.Millisecond)
	runtime.GC()
	finalGoroutines := runtime.NumGoroutine()

	if finalGoroutines > initialGoroutines+2 {
		fmt.Printf("Warning: potential goroutine leak. Initial: %d, Final: %d\n", initialGoroutines, finalGoroutines)
		os.Exit(1)
	}
	fmt.Println("No goroutine leaks detected.")
}
