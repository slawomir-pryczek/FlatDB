//go:build !linux

// epoll_server_other.go — portable twin of epoll_server_linux.go for every OS other than
// Linux (Windows, macOS, the BSDs). Same types, functions and methods, so the protocol code
// does not care which one it runs on. It is built on the net package: one goroutine per
// connection reads, calls the EpollHandler and writes the replies, in that order. It is
// meant to be simple and correct, not fast.
//
// What behaves the same: the handler contract (including c.OutputFull()), IdleTimeout,
// MaxPendingOut, requests processed even when the client goes away, all replies delivered
// after a half-close, error replies delivered before closing, a second server on the same
// address is refused, Stats.
//
// What differs:
//   - no epoll, no SO_REUSEPORT, no CPU pinning; numWorkers only sets how many rows Stats has
//   - replies are written as soon as the handler returns, and the connection's goroutine
//     waits until the kernel takes them, so a client that does not read stops being read
//     (that is the backpressure); MaxPendingOut limits what a single handler call queues
//   - large buffers are given back as soon as they are empty, not by a once-a-minute sweep
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// EpollHandler: see epoll_server_linux.go, the contract is the same. In short: parse as many
// complete requests as possible, queue replies with c.Append, stop when c.OutputFull() is
// true, and return how many bytes were consumed.
type EpollHandler func(c *EpollConn, in []byte) (consumed int, reqs uint64, errs uint64, ok bool)

const (
	epollInitialBuf           = 64 * 1024   // starting size of each connection's buffers
	epollMinFreeSpace         = 4096        // free bytes in inBuf before each read
	epollKeepBuf              = 1024 * 1024 // empty buffers larger than this are given back
	epollAcceptRetry          = 250 * time.Millisecond
	epollLimitLogEvery        = time.Minute
	epollDefaultMaxPendingOut = 1024 * 1024
	epollClosingWait          = time.Minute            // see closeAfterFlush
	epollAbandonDrain         = 100 * time.Millisecond // see write
)

// EpollConfig: same settings and meaning as on Linux.
type EpollConfig struct {
	// IdleTimeout closes a connection on which nothing moved for this long. 0 means never.
	IdleTimeout time.Duration

	// MaxPendingOut: how many bytes of replies one handler call may queue before
	// c.OutputFull() asks it to stop. 0 means 1 MB.
	MaxPendingOut int
}

// ---------------------------------------------------------------------------
// Connection
// ---------------------------------------------------------------------------

// EpollConn is one client connection. Only its own goroutine touches it.
type EpollConn struct {
	conn net.Conn
	srv  *EpollServer
	st   *epollWorkerStats

	inBuf   []byte // inBuf[inStart:inEnd] holds bytes read but not yet consumed
	inStart int
	inEnd   int

	outBuf        []byte // replies queued by the handler, written when it returns
	maxPendingOut int

	closed     bool // further writes are ignored
	clientGone bool // replies cannot be delivered any more and are dropped
	abandoned  bool // it did not read its replies for IdleTimeout, see write

	scratch []byte
}

// Append queues response bytes. They are written after the handler returns.
func (c *EpollConn) Append(b []byte) {
	if c.closed || c.clientGone {
		return
	}
	c.outBuf = append(c.outBuf, b...)
}

// HasPendingOut reports whether replies are queued and not written yet.
func (c *EpollConn) HasPendingOut() bool { return len(c.outBuf) > 0 }

// PendingOut returns how many bytes of replies are queued and not written yet.
func (c *EpollConn) PendingOut() int { return len(c.outBuf) }

// OutputFull reports whether more than EpollConfig.MaxPendingOut bytes of replies are
// queued. A handler then stops taking requests, see EpollHandler.
func (c *EpollConn) OutputFull() bool { return len(c.outBuf) > c.maxPendingOut }

// CanDirectWrite reports whether WriteDirect/WritevDirect may be used now.
func (c *EpollConn) CanDirectWrite() bool { return !c.closed && !c.HasPendingOut() }

// WriteDirect writes b straight to the client, without copying it into outBuf.
// Here it waits until the kernel has taken all of b.
func (c *EpollConn) WriteDirect(b []byte) bool { return c.WritevDirect(b, nil) }

// WritevDirect is WriteDirect for two slices, sent with one writev where the OS has it.
// Returns false only if the connection is already closed.
func (c *EpollConn) WritevDirect(a, b []byte) bool {
	if c.closed {
		return false
	}
	if c.clientGone {
		return true
	}
	if !c.CanDirectWrite() { // never reorder output
		c.Append(a)
		c.Append(b)
		return true
	}
	c.write(net.Buffers{a, b})
	return true
}

// Scratch returns a reusable per-connection slice of length n.
func (c *EpollConn) Scratch(n int) []byte {
	if cap(c.scratch) < n {
		c.scratch = make([]byte, n)
	}
	return c.scratch[:n]
}

// write sends bufs, waiting until the kernel has taken everything. With IdleTimeout set,
// a client that takes nothing for that long is abandoned: its replies are thrown away, the
// requests it has already sent are still processed, then it gets a reset (see close).
func (c *EpollConn) write(bufs net.Buffers) {
	timeout := c.srv.cfg.IdleTimeout
	for len(bufs) > 0 && !c.clientGone {
		if timeout > 0 {
			_ = c.conn.SetWriteDeadline(time.Now().Add(timeout))
		}
		n, err := bufs.WriteTo(c.conn) // consumes what was written
		c.st.bytesOut.Add(uint64(n))
		switch {
		case err == nil:
			return
		case errors.Is(err, os.ErrDeadlineExceeded) && n > 0:
			continue // slow, but it still takes data
		case errors.Is(err, os.ErrDeadlineExceeded):
			c.srv.reportAbandoned(c, len(c.outBuf))
			c.abandoned = true
			c.dropOutput()
		default:
			c.dropOutput() // the client is gone
		}
	}
}

// flush writes the queued replies and gives back a large buffer.
func (c *EpollConn) flush() {
	if len(c.outBuf) > 0 {
		c.write(net.Buffers{c.outBuf})
	}
	if cap(c.outBuf) > epollKeepBuf {
		c.outBuf = make([]byte, 0, epollInitialBuf)
	} else {
		c.outBuf = c.outBuf[:0]
	}
}

// dropOutput throws away the queued replies and every reply queued from now on.
func (c *EpollConn) dropOutput() {
	c.outBuf = nil
	c.clientGone = true
}

// makeRoom guarantees epollMinFreeSpace free bytes at the end of inBuf: it compacts first,
// and grows the buffer only for a request that does not fit.
func (c *EpollConn) makeRoom() {
	if c.inStart == c.inEnd {
		c.inStart, c.inEnd = 0, 0
		if len(c.inBuf) > epollKeepBuf {
			c.inBuf = make([]byte, epollInitialBuf)
		}
	}
	if len(c.inBuf)-c.inEnd >= epollMinFreeSpace {
		return
	}
	if c.inStart > 0 {
		c.inEnd = copy(c.inBuf, c.inBuf[c.inStart:c.inEnd])
		c.inStart = 0
		if len(c.inBuf)-c.inEnd >= epollMinFreeSpace {
			return
		}
	}
	nb := make([]byte, len(c.inBuf)*2)
	copy(nb, c.inBuf[:c.inEnd])
	c.inBuf = nb
}

// readDeadline is the time by which the next read must return something.
func (c *EpollConn) readDeadline() time.Time {
	switch {
	case c.abandoned:
		return time.Now().Add(epollAbandonDrain) // only take what it has sent already
	case c.srv.cfg.IdleTimeout > 0:
		return time.Now().Add(c.srv.cfg.IdleTimeout)
	}
	return time.Time{} // no deadline
}

// close closes the connection; an abandoned client gets a reset.
func (c *EpollConn) close() {
	c.closed = true
	if tc, ok := c.conn.(*net.TCPConn); ok && c.abandoned {
		_ = tc.SetLinger(0)
	}
	_ = c.conn.Close()
	c.srv.forget(c)
	c.st.activeConns.Add(-1)
}

// ---------------------------------------------------------------------------
// Statistics (same types as on Linux)
// ---------------------------------------------------------------------------

type epollWorkerStats struct {
	activeConns atomic.Int64
	totalConns  atomic.Uint64
	requests    atomic.Uint64
	bytesIn     atomic.Uint64
	bytesOut    atomic.Uint64
	errors      atomic.Uint64
	acceptErrs  atomic.Uint64
}

// EpollWorkerStat is a point-in-time snapshot of one worker's counters.
type EpollWorkerStat struct {
	ID           int
	PinnedCPU    int32 // always -1 here: no pinning
	ActiveConns  int64
	TotalConns   uint64
	Requests     uint64
	BytesIn      uint64
	BytesOut     uint64
	Errors       uint64
	AcceptErrors uint64
}

// EpollStats is a snapshot of the whole server: per-worker rows plus totals.
type EpollStats struct {
	Addr    string
	Total   EpollWorkerStat // ID and PinnedCPU are -1 for the total row
	Workers []EpollWorkerStat
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

// EpollServer is a running server.
type EpollServer struct {
	addr    string
	cfg     EpollConfig
	handler EpollHandler
	ln      net.Listener
	stats   []epollWorkerStats // connections are spread over them, so Stats looks like on Linux
	stopped atomic.Bool
	wg      sync.WaitGroup

	mu    sync.Mutex
	conns map[*EpollConn]struct{} // for Stop

	limitLoggedAt   atomic.Int64 // UnixNano of the last reportLimit message
	abandonLoggedAt atomic.Int64 // UnixNano of the last reportAbandoned message
}

// StartEpollServer listens on bindAddr ("host:port", IPv4) and calls handler for incoming
// data. numWorkers <= 0 means one per CPU; here it only sets the number of rows in Stats.
// It returns an error if another server is already running on bindAddr.
func StartEpollServer(bindAddr string, numWorkers int, handler EpollHandler, cfg EpollConfig) (*EpollServer, error) {
	if numWorkers <= 0 {
		numWorkers = 1
	}
	if cfg.MaxPendingOut <= 0 {
		cfg.MaxPendingOut = epollDefaultMaxPendingOut
	}
	// No SO_REUSEPORT here, so the bind itself fails if anything listens on the address.
	lc := net.ListenConfig{KeepAliveConfig: net.KeepAliveConfig{
		Enable: true, Idle: 60 * time.Second, Interval: 15 * time.Second, Count: 4,
	}}
	ln, err := lc.Listen(context.Background(), "tcp4", bindAddr)
	if err != nil {
		return nil, fmt.Errorf("cannot listen on %s (is another server already running?): %w", bindAddr, err)
	}
	s := &EpollServer{
		addr: ln.Addr().String(), cfg: cfg, handler: handler, ln: ln,
		stats: make([]epollWorkerStats, numWorkers), conns: map[*EpollConn]struct{}{},
	}
	s.wg.Add(1)
	go s.acceptLoop()
	return s, nil
}

func (s *EpollServer) acceptLoop() {
	defer s.wg.Done()
	for i := 0; ; i++ {
		conn, err := s.ln.Accept()
		st := &s.stats[i%len(s.stats)]
		if err != nil {
			if s.stopped.Load() || errors.Is(err, net.ErrClosed) {
				return
			}
			// In practice: out of file descriptors (sockets on Windows). The client stays
			// in the kernel's queue; try again in a moment instead of spinning.
			st.acceptErrs.Add(1)
			s.reportLimit(err)
			time.Sleep(epollAcceptRetry)
			continue
		}
		c := &EpollConn{
			conn: conn, srv: s, st: st,
			inBuf:         make([]byte, epollInitialBuf),
			outBuf:        make([]byte, 0, epollInitialBuf),
			maxPendingOut: s.cfg.MaxPendingOut,
		}
		if !s.track(c) {
			_ = conn.Close()
			return
		}
		st.activeConns.Add(1)
		st.totalConns.Add(1)
		go s.serve(c)
	}
}

// serve is the life of one connection: read, let the handler process, write, repeat.
func (s *EpollServer) serve(c *EpollConn) {
	defer s.wg.Done()
	defer c.close()
	for {
		if !s.process(c) {
			s.closeAfterFlush(c)
			return
		}
		c.makeRoom()
		_ = c.conn.SetReadDeadline(c.readDeadline())
		n, err := c.conn.Read(c.inBuf[c.inEnd:])
		if n > 0 {
			c.inEnd += n
			c.st.bytesIn.Add(uint64(n))
		}
		switch {
		case err == nil:
			continue
		case errors.Is(err, os.ErrDeadlineExceeded):
			s.process(c) // idle (or abandoned and drained): handle what is left, then close
			return
		case !errors.Is(err, io.EOF):
			c.dropOutput() // the connection failed: replies cannot be delivered
		}
		// The client has sent everything (or is gone). Process it all and deliver the
		// replies: a client that only shut down its sending side still gets them.
		if !s.process(c) {
			s.closeAfterFlush(c)
		}
		return
	}
}

// process runs the handler on the requests in inBuf and writes the replies after each
// call. Returns false if the handler asked to close the connection.
func (s *EpollServer) process(c *EpollConn) bool {
	for c.inStart < c.inEnd && !c.closed {
		consumed, reqs, errs, ok := s.handler(c, c.inBuf[c.inStart:c.inEnd])
		c.st.requests.Add(reqs)
		c.st.errors.Add(errs)
		c.inStart += consumed
		c.flush()
		if !ok {
			return false
		}
		if consumed == 0 {
			break // an incomplete request: wait for more input
		}
	}
	return true
}

// closeAfterFlush is used after the handler returned ok=false; its replies, such as an
// error message, are written already. Closing right away could make the kernel send a
// reset and throw those replies away if the client has sent more, so we send our EOF and
// ignore further input until the client closes, or for at most epollClosingWait.
func (s *EpollServer) closeAfterFlush(c *EpollConn) {
	if c.clientGone {
		return
	}
	if tc, ok := c.conn.(*net.TCPConn); ok {
		_ = tc.CloseWrite()
	}
	for {
		_ = c.conn.SetReadDeadline(time.Now().Add(epollClosingWait))
		if _, err := c.conn.Read(c.inBuf); err != nil {
			return
		}
	}
}

// track registers c for Stop; false if the server is stopping.
func (s *EpollServer) track(c *EpollConn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped.Load() {
		return false
	}
	s.conns[c] = struct{}{}
	s.wg.Add(1)
	return true
}

func (s *EpollServer) forget(c *EpollConn) {
	s.mu.Lock()
	delete(s.conns, c)
	s.mu.Unlock()
}

// reportLimit logs why clients cannot connect, at most once per epollLimitLogEvery.
func (s *EpollServer) reportLimit(err error) {
	if !logDue(&s.limitLoggedAt) {
		return
	}
	log.Printf("WARNING: epoll server %s: cannot accept new clients, they have to wait: %v. "+
		"If this says too many open files (or sockets), raise the limit of this process.", s.addr, err)
}

// reportAbandoned logs a client that did not read its replies, at most once per epollLimitLogEvery.
func (s *EpollServer) reportAbandoned(c *EpollConn, pending int) {
	if !logDue(&s.abandonLoggedAt) {
		return
	}
	log.Printf("WARNING: epoll server %s: dropped client %s, it did not read its replies for %v (%.1f MB were waiting). "+
		"Its requests were processed, its replies thrown away.", s.addr, c.conn.RemoteAddr(), s.cfg.IdleTimeout, float64(pending)/(1<<20))
}

func logDue(last *atomic.Int64) bool {
	now, prev := time.Now().UnixNano(), last.Load()
	return (prev == 0 || time.Duration(now-prev) >= epollLimitLogEvery) && last.CompareAndSwap(prev, now)
}

// Addr returns the address the server listens on.
func (s *EpollServer) Addr() string { return s.addr }

// Stop closes the listener and every connection, and waits for their goroutines.
func (s *EpollServer) Stop() {
	s.mu.Lock()
	s.stopped.Store(true)
	for c := range s.conns {
		_ = c.conn.Close() // unblocks its goroutine
	}
	s.mu.Unlock()
	_ = s.ln.Close()
	s.wg.Wait()
}

// Stats returns a snapshot of all counters plus totals. Safe to call at any time.
func (s *EpollServer) Stats() EpollStats {
	out := EpollStats{Addr: s.addr, Workers: make([]EpollWorkerStat, 0, len(s.stats))}
	out.Total.ID, out.Total.PinnedCPU = -1, -1
	for i := range s.stats {
		w := &s.stats[i]
		st := EpollWorkerStat{
			ID:           i,
			PinnedCPU:    -1,
			ActiveConns:  w.activeConns.Load(),
			TotalConns:   w.totalConns.Load(),
			Requests:     w.requests.Load(),
			BytesIn:      w.bytesIn.Load(),
			BytesOut:     w.bytesOut.Load(),
			Errors:       w.errors.Load(),
			AcceptErrors: w.acceptErrs.Load(),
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
