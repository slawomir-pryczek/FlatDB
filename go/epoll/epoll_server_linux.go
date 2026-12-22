//go:build linux

// epoll_server_linux.go — a small, generic, multi-core TCP server built directly
// on Linux epoll. It knows NOTHING about FlatDB: no opcodes, keys, values or
// cache semantics. Protocols plug in through a single callback (EpollHandler).
//
// # Architecture at a glance
//
//		                 kernel (SO_REUSEPORT load-balances new connections)
//		                 ┌──────────────┬──────────────┬──────────────┐
//		listen socket →  │  worker 0    │  worker 1    │  worker N-1  │  (one listen fd each)
//		                 │  OS thread   │  OS thread   │  OS thread   │  (LockOSThread + pinned
//		                 │  pinned CPU0 │  pinned CPU1 │  pinned CPUk │   to one CPU core)
//		                 │  epoll fd    │  epoll fd    │  epoll fd    │
//		                 │  its conns   │  its conns   │  its conns   │
//		                 └──────────────┴──────────────┴──────────────┘
//
//	 1. Listeners: every worker opens its OWN listening socket on the same
//	    address with SO_REUSEPORT. The kernel then spreads incoming connections
//	    across those sockets, so workers never contend on a shared accept queue.
//	 2. Threads: each worker is a goroutine locked to an OS thread
//	    (runtime.LockOSThread) and that thread is pinned to one CPU core
//	    (sched_setaffinity). A connection is accepted, read, processed and written
//	    by exactly one thread for its whole life → no locks per connection and
//	    warm CPU caches.
//	 3. Event loop: each worker owns one epoll instance in LEVEL-triggered mode
//	    (simpler than edge-triggered: if we leave data unread, epoll simply
//	    reports the fd again). We wait with a 250 ms timeout so Stop() is noticed.
//	 4. Sockets: all sockets are non-blocking. read/write return EAGAIN instead
//	    of blocking the thread, which is what lets one thread serve many clients.
//	 5. Buffers: every connection has an input buffer (inBuf) that accumulates
//	    bytes until the protocol can parse full requests, and an output buffer
//	    (outBuf) that queues responses which have not been written yet.
//	 6. Callback: after reading, the worker calls the EpollHandler with all
//	    unread bytes. The handler parses as many complete requests as it can,
//	    writes/queues responses via *EpollConn, and returns how many bytes it
//	    consumed. Unconsumed bytes (a partial request) stay in inBuf for later.
//	    After the handler returns, anything left in outBuf is flushed.
//	 7. Housekeeping: about once a minute each worker closes connections that were
//	    silent for longer than EpollConfig.IdleTimeout and gives back large buffers.
//	 8. Limits: when the process runs out of file descriptors, workers stop accepting
//	    for a moment and log which limit to raise. Waiting clients stay in the
//	    kernel's queue and are served as soon as a descriptor is free.
//	 9. Backpressure: while a client has more than EpollConfig.MaxPendingOut bytes of
//	    replies it has not read yet, the server takes no new requests from it. We stop
//	    reading from that client, so its requests wait in the kernel, and TCP makes the
//	    client wait, too. The handler helps by stopping at c.OutputFull().
//	10. End of a connection: when a client closes (or only shuts down its sending side),
//	    everything it sent is still processed and its replies are delivered, if it is
//	    still there to read them. Only then do we close.
//
// The goal of this file is readability. Where a micro-optimisation would make
// the code harder to follow, we chose the plain version.
package main

import (
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

// EpollHandler is called on a connection's owning worker thread whenever new bytes
// arrive in the connection's read buffer.
//
// Parameters:
//   - c:  connection handle for queueing/writing responses and accessing per-conn scratch memory.
//   - in: unread bytes currently buffered from the client (valid only during this call).
//
// Returns:
//   - consumed: how many leading bytes of `in` were parsed and should be discarded.
//   - reqs:     how many logical requests were processed (added to per-worker stats).
//   - errs:     how many request/protocol errors occurred (added to per-worker stats).
//   - ok:       return false to close the connection (e.g., fatal framing error). Replies queued
//     so far, such as an error message, are still delivered; further input is ignored.
//
// Backpressure: once the client has more than EpollConfig.MaxPendingOut bytes of replies
// it has not read yet, c.OutputFull() is true, and the handler must stop taking requests
// and return what it has consumed so far. It can only become true when the handler queues
// a reply, so checking right after that is enough, and requests without a reply cost
// nothing extra:
//
//	c.Append(reply)
//	if c.OutputFull() {
//		return consumed, reqs, errs, true // consumed includes this request
//	}
//
// The server calls the handler again with the rest as soon as the client has read enough.
// Without the check, one read of many small requests for large values (up to 1 MB of
// requests at a time) could still queue gigabytes of replies. Use c.OutputFull() itself,
// not a limit of your own: the server keeps reading as long as it is false, so a handler
// that stops earlier makes it buffer the client's requests instead.
type EpollHandler func(c *EpollConn, in []byte) (consumed int, reqs uint64, errs uint64, ok bool)

const (
	// soReusePort is Linux's SO_REUSEPORT option number (not exported by package syscall).
	soReusePort = 15

	// epollInitialBuf is the starting size of each connection's in/out buffers.
	epollInitialBuf = 64 * 1024

	// epollMinFreeSpace: before each read we make sure at least this many bytes
	// are free at the end of inBuf (compacting or growing it if needed).
	epollMinFreeSpace = 4096

	// epollKeepBuf: reading ahead never grows inBuf beyond this, only a single request
	// that needs more does. It is also the most memory per buffer that sweep lets an
	// active connection keep.
	epollKeepBuf = 1024 * 1024

	// epollSweepEvery is how often each worker runs sweep.
	epollSweepEvery = time.Minute

	// epollAcceptRetry: how long a worker stops accepting after accept failed for lack
	// of file descriptors or memory.
	epollAcceptRetry = 250 * time.Millisecond

	// epollLimitLogEvery: while accept keeps failing, log it at most this often. The same
	// goes for clients dropped by abandon.
	epollLimitLogEvery = time.Minute

	// epollDefaultMaxPendingOut is used when EpollConfig.MaxPendingOut is 0.
	epollDefaultMaxPendingOut = 1024 * 1024
)

// EpollConfig holds the settings of a server.
type EpollConfig struct {
	// IdleTimeout closes a connection on which nothing moved for this long: no byte was
	// received, sent or acknowledged by the client. 0 means never. It is checked by sweep,
	// so with 3600 s a connection is closed after 3600 to 3660 s (timeouts under 4 minutes
	// are checked more often).
	//
	// Careful with clients that keep a connection open but do not wait for replies:
	// if one stays silent for longer than this, its next request is sent into a closed
	// connection and lost, and the client does not notice.
	IdleTimeout time.Duration

	// MaxPendingOut: while a client has more than this many bytes of replies it has not
	// read yet, the server takes no new requests from it. 0 means 1 MB. A reply is never
	// split, so a client can have up to MaxPendingOut plus its largest reply waiting.
	//
	// Clients that read each reply before sending the next request, or that send requests
	// without replies, never notice it. A client that sends many requests with replies
	// before reading any of them gets stuck: it waits for us to read, we wait for it.
	// Such a client is dropped after IdleTimeout (with IdleTimeout 0 it stays): its
	// requests are still processed, its replies are thrown away, and it gets a reset.
	MaxPendingOut int
}

// ---------------------------------------------------------------------------
// Connection
// ---------------------------------------------------------------------------

// EpollConn is one client connection. It is owned by exactly one worker thread,
// so none of its fields need locking. Handlers use its methods to send replies.
type EpollConn struct {
	fd int
	w  *epollWorker // owning worker (for epoll_ctl and stats)

	// inBuf[inStart:inEnd] holds bytes read from the socket but not yet consumed.
	inBuf   []byte
	inStart int
	inEnd   int

	// outBuf[outOff:] holds response bytes not yet accepted by the kernel.
	outBuf        []byte
	outOff        int
	maxPendingOut int // EpollConfig.MaxPendingOut, kept here because OutputFull is called per request

	events     uint32 // what epoll reports for this fd, see watch
	closed     bool   // set once the socket was closed; further writes are ignored
	closing    bool   // only delivers what is in outBuf, then closes, see closeAfterFlush
	clientGone bool   // replies cannot be delivered any more and are dropped, see dropOutput
	eof        bool   // the client has sent everything, see closeIfDone

	lastActive time.Duration // epollWorker.clock when bytes were last received or sent
	unacked    int           // bytes the client had not acknowledged at the last sweep
	wrote      bool          // we sent it something since the last sweep

	scratch []byte // reusable per-connection memory, see Scratch
}

// Append queues response bytes. They are written after the handler returns.
// This is the simple, always-correct way to answer a request.
func (c *EpollConn) Append(b []byte) {
	if c.closed || c.clientGone {
		return
	}
	if len(c.outBuf)+len(b) > cap(c.outBuf) && c.outOff > 0 && c.outOff >= c.PendingOut() {
		// Reuse the part that was sent already instead of growing the buffer. Otherwise a
		// client that is always a little behind would make it grow forever, since it never
		// becomes empty. A byte is moved only after at least as many were sent, so this
		// stays cheap.
		n := copy(c.outBuf, c.outBuf[c.outOff:])
		c.outBuf, c.outOff = c.outBuf[:n], 0
	}
	c.outBuf = append(c.outBuf, b...)
}

// HasPendingOut reports whether unsent bytes are already queued in outBuf.
// If so, a direct write would overtake them, so handlers must use Append.
func (c *EpollConn) HasPendingOut() bool {
	return c.outOff < len(c.outBuf)
}

// PendingOut returns how many bytes of replies are queued and not yet taken by the kernel.
func (c *EpollConn) PendingOut() int { return len(c.outBuf) - c.outOff }

// OutputFull reports whether the client has more than EpollConfig.MaxPendingOut bytes of
// replies waiting. A handler then stops taking requests, see EpollHandler.
func (c *EpollConn) OutputFull() bool { return c.PendingOut() > c.maxPendingOut }

// CanDirectWrite reports whether WriteDirect/WritevDirect may be used now
// (i.e. nothing is queued ahead of us and the connection is open).
func (c *EpollConn) CanDirectWrite() bool {
	return !c.closed && !c.HasPendingOut()
}

// WriteDirect is an optional fast path: write b straight to the socket, skipping
// the copy into outBuf. Use it only when CanDirectWrite() is true.
// If the kernel accepts only part of b (or returns EAGAIN), the remainder is
// queued in outBuf and EPOLLOUT is armed, so the data is never lost.
// Returns false only if the connection is already closed. If the client has gone away,
// b is dropped and the result is still true: the handler should carry on, because the
// requests that client sent earlier must be processed anyway.
func (c *EpollConn) WriteDirect(b []byte) bool {
	return c.WritevDirect(b, nil)
}

// WritevDirect is WriteDirect for two slices (e.g. header + payload), sent with
// one writev syscall so neither slice has to be copied into a combined buffer.
func (c *EpollConn) WritevDirect(a, b []byte) bool {
	if c.closed {
		return false
	}
	if c.clientGone {
		return true
	}
	if !c.CanDirectWrite() { // safety net: never reorder output
		c.Append(a)
		c.Append(b)
		return true
	}
	written, errno := c.w.writev(c.fd, a, b)
	c.wrote = c.wrote || written > 0
	switch {
	case errno == 0:
		// fully or partially written; queue whatever the kernel did not take
	case errno == syscall.EAGAIN || errno == syscall.EINTR:
		written = 0 // socket buffer full (or interrupted): queue everything
	default:
		c.w.writeFailed(c)
		return true
	}
	if written < len(a) {
		c.Append(a[written:])
		c.Append(b)
	} else if rest := written - len(a); rest < len(b) {
		c.Append(b[rest:])
	}
	if c.HasPendingOut() {
		c.w.watch(c)
	}
	return true
}

// Scratch returns a reusable per-connection slice of length n. It is safe to
// use without locks because a connection is only touched by its own worker.
// Contents are overwritten by the next Scratch call.
func (c *EpollConn) Scratch(n int) []byte {
	if cap(c.scratch) < n {
		c.scratch = make([]byte, n)
	}
	return c.scratch[:n]
}

// shrink replaces buffers larger than max by new ones of the initial size, keeping the few
// bytes that may still be in them. A buffer that is really in use (a large request or
// reply that is still incomplete) is left alone.
func (c *EpollConn) shrink(max int) {
	if len(c.inBuf) > max && c.inEnd-c.inStart <= epollInitialBuf/2 {
		nb := make([]byte, epollInitialBuf)
		c.inEnd = copy(nb, c.inBuf[c.inStart:c.inEnd])
		c.inBuf, c.inStart = nb, 0
	}
	if cap(c.outBuf) > max && len(c.outBuf)-c.outOff <= epollInitialBuf/2 {
		c.outBuf = append(make([]byte, 0, epollInitialBuf), c.outBuf[c.outOff:]...)
		c.outOff = 0
	}
	if cap(c.scratch) > max {
		c.scratch = nil
	}
}

// ---------------------------------------------------------------------------
// Per-worker statistics
// ---------------------------------------------------------------------------

// epollWorkerStats is written only by its owning worker and read (atomically)
// by Stats(). The 64-byte padding on both sides puts each worker's counters on
// their own CPU cache lines; otherwise two workers updating neighbouring
// structs would keep stealing the same cache line from each other ("false
// sharing"), which is slow even though they never touch the same variable.
type epollWorkerStats struct {
	_           [64]byte
	pinnedCPU   atomic.Int32
	activeConns atomic.Int64
	totalConns  atomic.Uint64
	requests    atomic.Uint64
	bytesIn     atomic.Uint64
	bytesOut    atomic.Uint64
	errors      atomic.Uint64
	acceptErrs  atomic.Uint64
	_           [64]byte
}

// EpollWorkerStat is a point-in-time snapshot of one worker's counters.
type EpollWorkerStat struct {
	ID          int
	PinnedCPU   int32 // -1 until the worker thread has pinned itself
	ActiveConns int64
	TotalConns  uint64
	Requests    uint64
	BytesIn     uint64
	BytesOut    uint64
	Errors      uint64

	// AcceptErrors counts failed attempts to accept a client, in practice because of a
	// lack of file descriptors. Anything above 0 means clients had to wait: raise the limit.
	AcceptErrors uint64
}

// EpollStats is a snapshot of the whole server: per-worker rows plus totals.
type EpollStats struct {
	Addr    string
	Total   EpollWorkerStat // ID and PinnedCPU are -1 for the total row
	Workers []EpollWorkerStat
}

// ---------------------------------------------------------------------------
// Worker
// ---------------------------------------------------------------------------

// epollWorker runs one event loop on one pinned OS thread.
type epollWorker struct {
	id       int
	listenFD int
	epfd     int
	conns    []*EpollConn // indexed by fd; fds are small integers so a slice beats a map
	handler  EpollHandler
	srv      *EpollServer
	stats    epollWorkerStats

	nextSweep     time.Duration
	acceptRetryAt time.Duration // when to watch the listener again; 0 = watching it now
}

// clock is the time since the server started. It is monotonic, so changes of the system
// time do not matter.
func (w *epollWorker) clock() time.Duration { return time.Since(w.srv.started) }

// run is the event loop. It returns after Stop() sets *stopped.
func (w *epollWorker) run(wg *sync.WaitGroup) {
	defer wg.Done()

	// Keep this goroutine on one OS thread, then pin that thread to one core,
	// so the kernel never migrates our hot loop (and its caches) between CPUs.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	w.stats.pinnedCPU.Store(int32(pinThreadToCPU(w.id)))

	waitMs := 250
	if ms := int(w.srv.sweepEvery / time.Millisecond); ms < waitMs {
		waitMs = max(ms, 1) // never pass 0: EpollWait(..., 0) busy-spins
	}

	var events [128]syscall.EpollEvent
	for !w.srv.stopped.Load() {
		n, err := syscall.EpollWait(w.epfd, events[:], waitMs)
		if err != nil {
			if err == syscall.EINTR { // a signal interrupted the wait: just retry
				continue
			}
			break
		}
		w.handle(events[:n])
		if now := w.clock(); now >= w.nextSweep {
			w.sweep(now)
		}
		if w.acceptRetryAt != 0 && w.clock() >= w.acceptRetryAt {
			w.acceptRetryAt = 0
			w.watchListener(syscall.EPOLLIN) // clients still waiting? epoll reports it at once
		}
	}

	// Shutdown: close everything this worker owns.
	for _, c := range w.conns {
		if c != nil {
			_ = syscall.Close(c.fd)
		}
	}
	w.stats.activeConns.Store(0)
	w.closeFDs()
}

func (w *epollWorker) closeFDs() {
	_ = syscall.Close(w.epfd)
	_ = syscall.Close(w.listenFD)
}

// handle serves the events returned by epoll_wait.
func (w *epollWorker) handle(events []syscall.EpollEvent) {
	for i := range events {
		fd := int(events[i].Fd)
		if fd == w.listenFD {
			w.acceptAll()
			continue
		}
		if c := w.connFor(fd); c != nil {
			w.serve(c, events[i].Events)
		}
	}
}

// serve handles what epoll reported for c.
func (w *epollWorker) serve(c *EpollConn, ev uint32) {
	if ev&syscall.EPOLLOUT != 0 && c.HasPendingOut() {
		if !w.flush(c) {
			return
		}
		w.resume(c) // it read some replies: go on with the requests that were held back
	}
	// EPOLLERR and EPOLLHUP are handled by reading, too. The client may be gone,
	// but read() first returns the requests it sent before that, and only then
	// the error or EOF.
	if ev&(syscall.EPOLLIN|syscall.EPOLLERR|syscall.EPOLLHUP) != 0 {
		w.onReadable(c)
	}
}

// sweep runs about once a minute, after the ready events were handled. It closes
// connections that were silent for longer than IdleTimeout and shrinks large buffers.
//
// A client is idle when nothing moved for IdleTimeout: no bytes came in from it, none
// went out to it, and it acknowledged none of the data the kernel holds for it. The last
// one matters for a client that reads slowly: epoll reports room to write only after
// about half of the kernel's send buffer was taken. It is not idle either while it waits
// for this worker: when a slow request kept the worker busy, its input or the room for
// its replies may be there, and we just did not get to it yet.
//
// Shrinking here and not as soon as a buffer is empty is deliberate: a connection that
// keeps sending large requests re-grows its buffer at most once a minute, instead of
// allocating megabytes for every request and keeping the garbage collector busy.
func (w *epollWorker) sweep(now time.Duration) {
	w.nextSweep = now + w.srv.sweepEvery
	timeout := w.srv.cfg.IdleTimeout
	for _, c := range w.conns {
		if c == nil {
			continue
		}
		if c.closing {
			if now-c.lastActive >= epollSweepEvery {
				w.closeConn(c) // see closeAfterFlush
			}
			continue
		}
		if timeout > 0 {
			// The kernel can hold data the client has not acknowledged only if we sent it
			// something since the last sweep, or if it held some then.
			if c.wrote || c.unacked > 0 {
				q := unackedOutput(c.fd)
				if q < c.unacked {
					c.lastActive = now // it took some of the data the kernel holds for it
				}
				c.unacked, c.wrote = q, false
			}
			if now-c.lastActive >= timeout && !w.waitsForUs(c) {
				if c.HasPendingOut() {
					w.abandon(c) // it does not read its replies, see there
				} else {
					w.closeConn(c)
				}
				continue
			}
		}
		if now-c.lastActive >= epollSweepEvery {
			c.shrink(epollInitialBuf)
		} else {
			c.shrink(epollKeepBuf)
		}
	}
}

// acceptAll accepts every pending connection (the listen socket is non-blocking,
// so Accept4 returns EAGAIN once the queue is empty). TCP_NODELAY and keepalive are
// inherited from the listener, see listenReusePort.
func (w *epollWorker) acceptAll() {
	for {
		fd, _, err := syscall.Accept4(w.listenFD, syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC)
		switch err {
		case nil:
		case syscall.EAGAIN:
			return
		case syscall.EINTR, syscall.ECONNABORTED: // interrupted, or this client gave up: next
			continue
		default:
			w.pauseAccept(err)
			return
		}

		c := &EpollConn{
			fd:      fd,
			w:       w,
			inBuf:   make([]byte, epollInitialBuf),
			outBuf:  make([]byte, 0, epollInitialBuf),
			scratch: make([]byte, 0, 8192),
			events:  syscall.EPOLLIN,

			maxPendingOut: w.srv.cfg.MaxPendingOut,

			lastActive: w.clock(),
		}
		ev := syscall.EpollEvent{Events: syscall.EPOLLIN, Fd: int32(fd)}
		if err := syscall.EpollCtl(w.epfd, syscall.EPOLL_CTL_ADD, fd, &ev); err != nil {
			_ = syscall.Close(fd)
			w.stats.acceptErrs.Add(1)
			w.srv.reportLimit("epoll_ctl", err, w.clock())
			continue
		}
		w.setConn(fd, c)
		w.stats.activeConns.Add(1)
		w.stats.totalConns.Add(1)
	}
}

// pauseAccept is called when accept failed because the process is out of file
// descriptors (or the kernel is out of memory). The client stays in the kernel's queue,
// so level-triggered epoll would report the listener again at once and this thread would
// spin at 100% CPU. Instead we stop watching the listener for epollAcceptRetry. Nothing is
// dropped: waiting clients and the data they already sent stay queued until there is
// a free descriptor.
func (w *epollWorker) pauseAccept(err error) {
	now := w.clock()
	w.stats.acceptErrs.Add(1)
	w.srv.reportLimit("accept4", err, now)
	w.watchListener(0)
	w.acceptRetryAt = now + epollAcceptRetry
}

// watchListener sets the events epoll reports for the listen socket.
func (w *epollWorker) watchListener(events uint32) {
	ev := syscall.EpollEvent{Events: events, Fd: int32(w.listenFD)}
	_ = syscall.EpollCtl(w.epfd, syscall.EPOLL_CTL_MOD, w.listenFD, &ev)
}

// onReadable reads what is currently available, hands it to the handler,
// then flushes queued output.
func (w *epollWorker) onReadable(c *EpollConn) {
	if c.closed {
		return
	}
	if c.closing { // see closeAfterFlush: ignore input, wait for EOF
		n, errno := rawRead(c.fd, c.inBuf)
		if errno == syscall.EAGAIN || errno == syscall.EINTR {
			return
		}
		if errno != 0 {
			w.closeConn(c) // peer is gone; replies cannot be delivered
			return
		}
		if n == 0 {
			c.eof = true
			if !c.HasPendingOut() {
				w.closeConn(c)
				return
			}
			w.watch(c) // disarm EPOLLIN (no EOF spin); flush() closes once outBuf drains
		}
		return
	}
	if !c.wantInput() {
		return // it has to read its replies first (see OutputFull), or it sent its EOF
	}
	if w.read(c) > 0 || c.eof {
		w.process(c)
	}
}

// read reads what the kernel has for c, at most epollKeepBuf at a time unless a single
// request needs more, and returns how many bytes it read. It sets c.eof once the client
// has sent everything: at its EOF, or when the connection failed (then the replies can
// no longer be delivered, so they are dropped).
func (w *epollWorker) read(c *EpollConn) (got int) {
	for {
		c.makeRoom()
		n, errno := rawRead(c.fd, c.inBuf[c.inEnd:])
		if errno == syscall.EINTR {
			continue // interrupted by a signal before reading anything: retry
		}
		if errno == syscall.EAGAIN {
			break // nothing more to read right now; epoll will tell us later
		}
		if errno != 0 || n == 0 { // n == 0 means the peer closed its side
			c.eof = true
			if errno != 0 {
				c.dropOutput()
			}
			break
		}
		got += n
		w.stats.bytesIn.Add(uint64(n))
		c.inEnd += n
		if c.inEnd < len(c.inBuf) || len(c.inBuf) >= epollKeepBuf {
			break // drained, or enough for now: epoll reports the rest again
		}
	}
	if got > 0 {
		c.lastActive = w.clock()
	}
	return got
}

// process runs the handler on the requests in inBuf and sends the replies, until the
// handler needs more input or the client has too many replies waiting (see OutputFull).
// Requests held back that way are taken up again by resume.
func (w *epollWorker) process(c *EpollConn) {
	for c.inStart < c.inEnd && !c.closed && !c.closing && !c.OutputFull() {
		consumed, reqs, errs, ok := w.handler(c, c.inBuf[c.inStart:c.inEnd])
		if reqs > 0 {
			w.stats.requests.Add(reqs)
		}
		if errs > 0 {
			w.stats.errors.Add(errs)
		}
		if !ok {
			w.closeAfterFlush(c) // an error reply queued by the handler still goes out
			return
		}
		c.inStart += consumed
		if c.inStart == c.inEnd { // fully drained: rewind for free (no copy)
			c.inStart, c.inEnd = 0, 0
		}
		if c.HasPendingOut() && !w.flush(c) {
			return
		}
		if consumed == 0 {
			break // an incomplete request: wait for more input (or for its replies to go out)
		}
	}
	w.watch(c)
	w.closeIfDone(c)
}

// resume is called after replies were sent: if requests are left in inBuf, the handler may
// have stopped because too many replies were waiting, so it gets them again.
func (w *epollWorker) resume(c *EpollConn) {
	if c.inStart < c.inEnd {
		w.process(c)
		return
	}
	w.closeIfDone(c)
}

// closeIfDone closes c after the client's EOF (or a failed connection), as soon as every
// reply has been delivered (or dropped) and the handler has taken every request it can.
// So a client that only shut down its sending side still gets all its replies.
func (w *epollWorker) closeIfDone(c *EpollConn) {
	if c.eof && !c.closed && !c.closing && !c.HasPendingOut() {
		w.closeConn(c)
	}
}

// waitsForUs reports whether c has input we would read or room for its waiting replies,
// which this worker did not get to yet (see sweep).
func (w *epollWorker) waitsForUs(c *EpollConn) bool {
	return (c.wantInput() && queuedInput(c.fd) > 0) || (c.HasPendingOut() && writable(c.fd))
}

// abandon drops a client that has had replies waiting for IdleTimeout without reading any
// of them. The replies are thrown away, but the requests it sent are still processed,
// those in inBuf and those waiting in the kernel, so none of its sets are lost. Then it
// gets a reset, which also makes the kernel throw away its copy of the replies.
func (w *epollWorker) abandon(c *EpollConn) {
	w.srv.reportAbandoned(c.fd, c.PendingOut(), w.clock())
	c.dropOutput()
	w.process(c)
	for queued := queuedInput(c.fd); queued > 0 && !c.closed && !c.eof; {
		got := w.read(c)
		if got == 0 {
			break
		}
		queued -= got
		w.process(c)
	}
	if !c.closed {
		_ = syscall.SetsockoptLinger(c.fd, syscall.SOL_SOCKET, syscall.SO_LINGER, &syscall.Linger{Onoff: 1, Linger: 0})
		w.closeConn(c)
	}
}

// unackedOutput returns how many bytes in the kernel's send queue for fd the client has
// not acknowledged yet (sent or not).
func unackedOutput(fd int) int {
	var n int32
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), syscall.TIOCOUTQ, uintptr(unsafe.Pointer(&n))); errno != 0 {
		return 0
	}
	return int(n)
}

// writable reports whether the kernel would report EPOLLOUT for fd right now.
func writable(fd int) bool {
	p := struct {
		fd      int32
		events  int16
		revents int16
	}{fd: int32(fd), events: 0x4} // POLLOUT
	var dontWait syscall.Timespec
	n, _, errno := syscall.Syscall6(syscall.SYS_PPOLL, uintptr(unsafe.Pointer(&p)), 1, uintptr(unsafe.Pointer(&dontWait)), 0, 0, 0)
	return errno == 0 && n == 1 && p.revents&0x4 != 0
}

// queuedInput returns how many received bytes are waiting in the kernel for fd.
func queuedInput(fd int) int {
	var n int32
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), syscall.TIOCINQ, uintptr(unsafe.Pointer(&n))); errno != 0 {
		return 0
	}
	return int(n)
}

// makeRoom guarantees epollMinFreeSpace free bytes at the end of inBuf.
// First it compacts (moves the unconsumed tail of a partial request to the
// front, reclaiming space already parsed); only if that is not enough does it
// grow the buffer by doubling. Large requests therefore grow the buffer
// naturally, a few KiB of free space at a time.
func (c *EpollConn) makeRoom() {
	if len(c.inBuf)-c.inEnd >= epollMinFreeSpace {
		return
	}
	if c.inStart > 0 {
		n := copy(c.inBuf, c.inBuf[c.inStart:c.inEnd])
		c.inStart, c.inEnd = 0, n
		if len(c.inBuf)-c.inEnd >= epollMinFreeSpace {
			return
		}
	}
	nb := make([]byte, len(c.inBuf)*2)
	copy(nb, c.inBuf[:c.inEnd])
	c.inBuf = nb
}

// flush writes queued output. If the socket buffer is full (EAGAIN) we wait for
// epoll to report EPOLLOUT. Once outBuf is empty we stop watching EPOLLOUT,
// otherwise level-triggered epoll would wake us continuously because an idle
// socket is almost always writable (see watch).
// Returns false if the connection was closed.
func (w *epollWorker) flush(c *EpollConn) bool {
	for c.HasPendingOut() {
		n, errno := w.writev(c.fd, c.outBuf[c.outOff:], nil)
		if errno == syscall.EINTR {
			continue
		}
		if errno == syscall.EAGAIN {
			w.watch(c)
			return true
		}
		if errno != 0 {
			w.writeFailed(c)
			return !c.closed
		}
		c.outOff += n
		c.lastActive = w.clock()
		c.wrote = true
	}
	c.outBuf, c.outOff = c.outBuf[:0], 0
	if c.closing {
		if c.eof {
			w.closeConn(c) // it has sent its EOF already, see closeAfterFlush
			return false
		}
		_ = syscall.Shutdown(c.fd, syscall.SHUT_WR) // our EOF, see closeAfterFlush
	}
	w.watch(c)
	return true
}

// closeAfterFlush closes c once the client has received everything queued so far.
//
// Calling close() right after the last write would not do: if the client has sent more
// data that we did not read, the kernel answers with a reset and throws away all
// replies it has not delivered yet. So flush sends our EOF behind the last reply, and
// onReadable ignores further input until the client closes its side, too. A client that
// makes no progress for epollSweepEvery is closed by sweep.
func (w *epollWorker) closeAfterFlush(c *EpollConn) {
	c.closing = true
	w.flush(c)
}

// writeFailed is called when the client is gone and replies have nowhere to go. We must not
// close yet: requests it sent before that may still wait in the kernel. So drop the
// output and keep reading; the connection is closed once its EOF is read, see closeIfDone.
func (w *epollWorker) writeFailed(c *EpollConn) {
	c.dropOutput()
	_ = syscall.Shutdown(c.fd, syscall.SHUT_RDWR) // whatever the error was, reads end with EOF now
	if c.closing {
		w.closeConn(c)
		return
	}
	w.watch(c)
}

// dropOutput throws away the replies waiting for c, and every reply the handler queues
// from now on (see Append). Its requests are still processed.
func (c *EpollConn) dropOutput() {
	c.outBuf, c.outOff = nil, 0
	c.clientGone = true
}

// watch tells epoll what to report for c: input while we take requests from it (see
// wantInput), and room to write while replies are waiting. epoll_ctl is only called when
// that changes.
func (w *epollWorker) watch(c *EpollConn) {
	if c.closed {
		return // its fd number may already belong to something else
	}
	var events uint32
	if c.wantInput() {
		events |= syscall.EPOLLIN
	}
	if c.HasPendingOut() {
		events |= syscall.EPOLLOUT
	}
	if events != c.events {
		ev := syscall.EpollEvent{Events: events, Fd: int32(c.fd)}
		_ = syscall.EpollCtl(w.epfd, syscall.EPOLL_CTL_MOD, c.fd, &ev)
		c.events = events
	}
}

// wantInput reports whether we read from c. Not after its EOF, and not while it has too
// many replies waiting, unless they are dropped anyway or we only wait for its EOF.
func (c *EpollConn) wantInput() bool {
	return !c.eof && (c.closing || c.clientGone || !c.OutputFull())
}

// closeConn unregisters and closes c. Safe to call more than once.
func (w *epollWorker) closeConn(c *EpollConn) {
	if c.closed {
		return
	}
	c.closed = true
	_ = syscall.EpollCtl(w.epfd, syscall.EPOLL_CTL_DEL, c.fd, nil)
	_ = syscall.Close(c.fd)
	if w.connFor(c.fd) == c {
		w.conns[c.fd] = nil
		w.stats.activeConns.Add(-1)
	}
}

func (w *epollWorker) connFor(fd int) *EpollConn {
	if fd < 0 || fd >= len(w.conns) {
		return nil
	}
	return w.conns[fd]
}

func (w *epollWorker) setConn(fd int, c *EpollConn) {
	if fd >= len(w.conns) {
		grown := make([]*EpollConn, fd+64)
		copy(grown, w.conns)
		w.conns = grown
	}
	w.conns[fd] = c
}

// writev sends a then b with one syscall and counts bytes out.
// (b may be nil.) It returns bytes written or an errno.
func (w *epollWorker) writev(fd int, a, b []byte) (int, syscall.Errno) {
	var iov [2]syscall.Iovec
	cnt := 0
	for _, s := range [2][]byte{a, b} {
		if len(s) > 0 {
			iov[cnt].Base = &s[0]
			iov[cnt].SetLen(len(s))
			cnt++
		}
	}
	if cnt == 0 {
		return 0, 0
	}
	r, _, errno := syscall.Syscall(syscall.SYS_WRITEV, uintptr(fd), uintptr(unsafe.Pointer(&iov[0])), uintptr(cnt))
	if errno != 0 {
		return 0, normErrno(errno)
	}
	w.stats.bytesOut.Add(uint64(r))
	return int(r), 0
}

// rawRead is read(2) without the allocation/error wrapping of syscall.Read.
func rawRead(fd int, b []byte) (int, syscall.Errno) {
	r, _, errno := syscall.Syscall(syscall.SYS_READ, uintptr(fd), uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)))
	if errno != 0 {
		return 0, normErrno(errno)
	}
	return int(r), 0
}

// normErrno folds EWOULDBLOCK into EAGAIN (identical on Linux, but this keeps
// the callers' checks to a single comparison).
func normErrno(e syscall.Errno) syscall.Errno {
	if e == syscall.EWOULDBLOCK {
		return syscall.EAGAIN
	}
	return e
}

// pinThreadToCPU pins the calling OS thread (already locked with
// runtime.LockOSThread) to the workerID-th CPU the process may run on.
// We read the allowed set with sched_getaffinity first so that containers or
// taskset-restricted processes pin only to CPUs they actually own.
// Returns the chosen CPU.
func pinThreadToCPU(workerID int) int {
	var allowed [16]uint64 // bitmask for up to 1024 CPUs
	var cpus []int
	_, _, errno := syscall.RawSyscall(syscall.SYS_SCHED_GETAFFINITY, 0, uintptr(len(allowed)*8), uintptr(unsafe.Pointer(&allowed[0])))
	if errno == 0 {
		for word, bits := range allowed {
			for bit := 0; bit < 64; bit++ {
				if bits&(1<<uint(bit)) != 0 {
					cpus = append(cpus, word*64+bit)
				}
			}
		}
	}
	target := workerID % runtime.NumCPU()
	if len(cpus) > 0 {
		target = cpus[workerID%len(cpus)]
	}
	var mask [16]uint64
	mask[target/64] = 1 << uint(target%64)
	_, _, _ = syscall.RawSyscall(syscall.SYS_SCHED_SETAFFINITY, 0, uintptr(len(mask)*8), uintptr(unsafe.Pointer(&mask[0])))
	return target
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

// EpollServer is a running set of workers sharing one address via SO_REUSEPORT.
type EpollServer struct {
	addr    string
	cfg     EpollConfig
	workers []*epollWorker
	stopped atomic.Bool
	wg      sync.WaitGroup

	started         time.Time
	sweepEvery      time.Duration
	limitLoggedAt   atomic.Int64 // epollWorker.clock of the last reportLimit message
	abandonLoggedAt atomic.Int64 // epollWorker.clock of the last reportAbandoned message
	lock            net.Listener // see lockAddress
}

// StartEpollServer listens on bindAddr ("host:port", IPv4) with numWorkers
// pinned workers (numWorkers <= 0 means one per CPU) and calls handler for
// incoming data. It returns once all listeners are open, or an error if another
// server is already running on bindAddr.
func StartEpollServer(bindAddr string, numWorkers int, handler EpollHandler, cfg EpollConfig) (*EpollServer, error) {
	tcpAddr, err := net.ResolveTCPAddr("tcp4", bindAddr)
	if err != nil {
		return nil, err
	}
	if numWorkers <= 0 {
		numWorkers = runtime.NumCPU()
	}
	lock, tcpAddr, err := lockAddress(tcpAddr)
	if errors.Is(err, syscall.EADDRINUSE) {
		return nil, fmt.Errorf("another server is already running on %s: %w", bindAddr, err)
	}
	if err != nil {
		return nil, err
	}
	if cfg.MaxPendingOut <= 0 {
		cfg.MaxPendingOut = epollDefaultMaxPendingOut
	}
	s := &EpollServer{addr: tcpAddr.String(), cfg: cfg, lock: lock, started: time.Now(), sweepEvery: epollSweepEvery}
	if cfg.IdleTimeout > 0 {
		s.sweepEvery = min(s.sweepEvery, cfg.IdleTimeout/4)
	}
	s.started.Zone() // loads the time zone file now; without free descriptors Go would silently use UTC

	// First open all listeners, then start the workers: they read s.workers.
	for i := 0; i < numWorkers; i++ {
		w, err := newEpollWorker(i, tcpAddr, handler, s)
		if err != nil {
			for _, w := range s.workers {
				w.closeFDs()
			}
			if lock != nil {
				_ = lock.Close()
			}
			return nil, err
		}
		s.workers = append(s.workers, w)
	}
	for _, w := range s.workers {
		s.wg.Add(1)
		go w.run(&s.wg)
	}
	return s, nil
}

// lockAddress makes sure this is the only server on addr.
//
// We DO NOT want to be able to start another server on the same address, not even under
// the same user. Our workers need SO_REUSEPORT to share the port, but it also lets
// a second process of the same user bind the port without any error. The kernel would then
// split new connections between the two processes, and with them the data.
//
// Two checks, because neither is enough alone:
//  1. An abstract unix socket named after the address. Only one process can hold it, and
//     the kernel frees it when the process ends, however it ends. This is what makes two
//     servers started at the same moment safe. It has to come first, otherwise the
//     second server's probe could get in the way of the first server's workers.
//  2. A bind without SO_REUSEPORT. It fails if anything already listens on the port, also
//     programs that know nothing about our lock (e.g. an older version of this server).
//
// When addr.Port == 0 (tests), the unix-socket lock is skipped and the probe resolves
// port 0 to one concrete ephemeral port shared by all workers.
// It returns the lock (nil for port 0), which must stay open while the server runs, and
// addr with the real port.
func lockAddress(addr *net.TCPAddr) (net.Listener, *net.TCPAddr, error) {
	var lock net.Listener
	if addr.Port != 0 {
		name := "@epoll-server-" + addr.String()
		lock_, err := net.Listen("unix", name)
		if err != nil {
			return nil, nil, err
		}
		lock = lock_
	}
	probe, err := net.ListenTCP("tcp4", addr)
	if err != nil {
		if lock != nil {
			_ = lock.Close()
		}
		return nil, nil, err
	}
	addr = probe.Addr().(*net.TCPAddr)
	_ = probe.Close()
	return lock, addr, nil
}

// reportLimit logs why clients cannot connect and which limit to raise. While the problem
// lasts it logs once per epollLimitLogEvery for the whole server; EpollStats.AcceptErrors
// counts every failed attempt.
func (s *EpollServer) reportLimit(op string, err error, now time.Duration) {
	last := s.limitLoggedAt.Load()
	if last != 0 && now-time.Duration(last) < epollLimitLogEvery {
		return
	}
	if !s.limitLoggedAt.CompareAndSwap(last, int64(now)) {
		return // another worker is just logging it
	}
	switch err {
	case syscall.EMFILE:
		var limit syscall.Rlimit
		_ = syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit)
		conns := int64(0)
		for _, w := range s.workers {
			conns += w.stats.activeConns.Load()
		}
		// Both numbers matter: if clients use only a small part of the limit, something
		// else in this process leaks descriptors and a higher limit will not help for long.
		n := max(4*limit.Cur, 65536)
		log.Printf("WARNING: epoll server %s: OUT OF FILE DESCRIPTORS, new clients have to wait. "+
			"The limit of this process is %d, and %d are used by clients of this server. "+
			"To raise it now, without a restart, run as root: prlimit --pid %d --nofile=%d:%d (above 1048576 raise sysctl fs.nr_open first). "+
			"To raise it for good: LimitNOFILE= in the systemd unit or ulimit -n, and any limit the program sets itself.",
			s.addr, limit.Cur, conns, os.Getpid(), n, n)
	case syscall.ENFILE:
		log.Printf("WARNING: epoll server %s: THE WHOLE SYSTEM IS OUT OF FILE DESCRIPTORS, new clients have to wait. "+
			"Raise sysctl fs.file-max; /proc/sys/fs/file-nr shows how many are in use.", s.addr)
	default:
		log.Printf("WARNING: epoll server %s: cannot accept new clients: %s: %v", s.addr, op, err)
	}
}

// reportAbandoned logs a client dropped by abandon, at most once per epollLimitLogEvery.
func (s *EpollServer) reportAbandoned(fd, pending int, now time.Duration) {
	last := s.abandonLoggedAt.Load()
	if last != 0 && now-time.Duration(last) < epollLimitLogEvery {
		return
	}
	if !s.abandonLoggedAt.CompareAndSwap(last, int64(now)) {
		return // another worker is just logging it
	}
	peer := "unknown"
	if sa, err := syscall.Getpeername(fd); err == nil {
		if in, ok := sa.(*syscall.SockaddrInet4); ok {
			peer = fmt.Sprintf("%s:%d", net.IP(in.Addr[:]), in.Port)
		}
	}
	log.Printf("WARNING: epoll server %s: dropped client %s, it did not read its replies for %v (%.1f MB were waiting). "+
		"Its requests were processed, its replies thrown away. If a client sends many requests before reading "+
		"their replies, raise MaxPendingOut (now %d bytes).", s.addr, peer, s.cfg.IdleTimeout, float64(pending)/(1<<20), s.cfg.MaxPendingOut)
}

// newEpollWorker opens the worker's own SO_REUSEPORT listener and epoll fd.
func newEpollWorker(id int, addr *net.TCPAddr, handler EpollHandler, srv *EpollServer) (*epollWorker, error) {
	lfd, err := listenReusePort(addr)
	if err != nil {
		return nil, err
	}
	epfd, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
	if err != nil {
		_ = syscall.Close(lfd)
		return nil, err
	}
	ev := syscall.EpollEvent{Events: syscall.EPOLLIN, Fd: int32(lfd)}
	if err := syscall.EpollCtl(epfd, syscall.EPOLL_CTL_ADD, lfd, &ev); err != nil {
		_ = syscall.Close(epfd)
		_ = syscall.Close(lfd)
		return nil, err
	}
	w := &epollWorker{id: id, listenFD: lfd, epfd: epfd, conns: make([]*EpollConn, 1024), handler: handler, srv: srv, nextSweep: srv.sweepEvery}
	w.stats.pinnedCPU.Store(-1)
	return w, nil
}

// listenReusePort creates a non-blocking listening socket with SO_REUSEPORT,
// which lets several sockets bind the same port; the kernel hashes each new
// connection to one of them (no shared accept lock, no thundering herd).
func listenReusePort(addr *net.TCPAddr) (int, error) {
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		return -1, err
	}
	fail := func(err error) (int, error) { _ = syscall.Close(fd); return -1, err }
	if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
		return fail(err)
	}
	if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, soReusePort, 1); err != nil {
		return fail(err)
	}
	// Accepted sockets inherit these options.
	for _, o := range [][3]int{
		// TCP_NODELAY disables Nagle's algorithm: small replies are sent at once
		// instead of waiting ~40 ms to be merged with later data.
		{syscall.IPPROTO_TCP, syscall.TCP_NODELAY, 1},
		// Keepalive finds clients that vanished without closing (crash, power, network):
		// after 60 silent seconds probe every 15 s, close after 4 probes without an answer.
		{syscall.SOL_SOCKET, syscall.SO_KEEPALIVE, 1},
		{syscall.IPPROTO_TCP, syscall.TCP_KEEPIDLE, 60},
		{syscall.IPPROTO_TCP, syscall.TCP_KEEPINTVL, 15},
		{syscall.IPPROTO_TCP, syscall.TCP_KEEPCNT, 4},
	} {
		if err := syscall.SetsockoptInt(fd, o[0], o[1], o[2]); err != nil {
			return fail(err)
		}
	}
	sa := &syscall.SockaddrInet4{Port: addr.Port}
	if ip4 := addr.IP.To4(); ip4 != nil {
		copy(sa.Addr[:], ip4)
	}
	if err := syscall.Bind(fd, sa); err != nil {
		return fail(err)
	}
	if err := syscall.Listen(fd, 4096); err != nil {
		return fail(err)
	}
	return fd, nil
}

// Addr returns the address the server listens on.
func (s *EpollServer) Addr() string { return s.addr }

// Stop signals all workers and waits (up to one epoll timeout) for them
// to close their sockets and exit.
func (s *EpollServer) Stop() {
	s.stopped.Store(true)
	s.wg.Wait()
	if s.lock != nil {
		_ = s.lock.Close()
	}
}

// Stats returns a snapshot of all per-worker counters plus totals. Safe to
// call from any goroutine at any time.
func (s *EpollServer) Stats() EpollStats {
	out := EpollStats{Addr: s.addr, Workers: make([]EpollWorkerStat, 0, len(s.workers))}
	out.Total.ID, out.Total.PinnedCPU = -1, -1
	for _, w := range s.workers {
		st := EpollWorkerStat{
			ID:          w.id,
			PinnedCPU:   w.stats.pinnedCPU.Load(),
			ActiveConns: w.stats.activeConns.Load(),
			TotalConns:  w.stats.totalConns.Load(),
			Requests:    w.stats.requests.Load(),
			BytesIn:     w.stats.bytesIn.Load(),
			BytesOut:    w.stats.bytesOut.Load(),
			Errors:      w.stats.errors.Load(),

			AcceptErrors: w.stats.acceptErrs.Load(),
		}
		out.Workers = append(out.Workers, st)
		out.Total.ActiveConns += st.ActiveConns
		out.Total.TotalConns += st.TotalConns
		out.Total.Requests += st.Requests
		out.Total.BytesIn += st.BytesIn
		out.Total.BytesOut += st.BytesOut
		out.Total.Errors += st.Errors
		out.Total.AcceptErrors += st.AcceptErrors
	}
	return out
}
