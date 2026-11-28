package sdsnet

import (
	"context"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"
)

// The tests below reproduce the race the shared-pool stress reports as
//
//	WRITE of size 8 in sdsnet.(*Server).Close / (*Daemon).Close
//	Previous read of size 8 in sdsnet.(*Server).ServeListeners
//
// The accessed word is Server+152: Server.wg sits at offset 144 and
// sync.WaitGroup.sema is its second word, so the pair is
//
//	accept loop: s.wg.Add(1)     (right after an Accept that won the race)
//	Close/Shutdown: s.wg.Wait()  (the first waiter writes wg.sema)
//
// Go deliberately models those two paths as a race: Add does
// race.Read(&wg.sema) on its first increment from zero, Wait does
// race.Write(&wg.sema) for the first waiter. The underlying bug is that
// ServeListeners keeps its accept-loop WaitGroup in a local variable, so
// neither Close nor Shutdown ever waits for the accept loops: an accept
// loop can still be inside Accept() when Close begins, can be handed a
// connection that completed before the listener went away, and then
// touches s.wg and s.conns while or after Close has passed s.wg.Wait().
//
// Both tests also assert the contract the fix must provide: once
// Close/Shutdown returns, the accept loops are done, so no server goroutine
// can touch server state any more.

// shutdownStorm hammers a listener with short-lived connections while the
// server is being shut down, the way a client pool reconnects during an
// osd shutdown. Two things are needed for the race to be visible:
//
//   - connections that complete while (or just after) Close/Shutdown has
//     closed the listener, so an accept loop comes out of Accept() with a
//     live conn and runs s.wg.Add(1) late; and
//   - the connection count dropping back to zero around that moment,
//     because WaitGroup only reads wg.sema in Add when the counter goes
//     from 0 to positive (and only the first waiter in Wait writes it).
//
// Short-lived connections give both: the count oscillates around zero, and
// new sockets keep arriving between the listener close and the accept
// loop's exit.
func shutdownStorm(t *testing.T, s *Server, lns []net.Listener, shutdown func() error) {
	t.Helper()
	serveDone := make(chan error, 1)
	go func() { serveDone <- s.ServeListeners(lns) }()

	stop := make(chan struct{})
	var dialers sync.WaitGroup
	for _, ln := range lns {
		dialers.Add(1)
		go func() {
			defer dialers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				c, err := net.Dial("tcp", ln.Addr().String())
				if err != nil {
					return
				}
				c.Close()
			}
		}()
	}

	if err := shutdown(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	close(stop)
	dialers.Wait()

	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("ServeListeners: %v", err)
		}
	case <-time.After(5 * time.Second):
		buf := make([]byte, 1<<16)
		t.Fatalf("ServeListeners still running after shutdown:\n%s", buf[:runtime.Stack(buf, true)])
	}
}

// TestCloseAndShutdownJoinAcceptLoops: Close/Shutdown must not return while
// an accept loop of the same server can still register a connection or
// touch s.wg.
func TestCloseAndShutdownJoinAcceptLoops(t *testing.T) {
	const listeners = 4
	for _, mode := range []string{"Close", "Shutdown"} {
		t.Run(mode, func(t *testing.T) {
			for i := 0; i < 200; i++ {
				s := &Server{Backend: newMemBackend(1 << 16)}
				lns := make([]net.Listener, 0, listeners)
				for j := 0; j < listeners; j++ {
					ln, err := net.Listen("tcp", "127.0.0.1:0")
					if err != nil {
						t.Fatalf("listen: %v", err)
					}
					lns = append(lns, ln)
				}
				switch mode {
				case "Close":
					shutdownStorm(t, s, lns, s.Close)
				case "Shutdown":
					shutdownStorm(t, s, lns, func() error {
						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						defer cancel()
						return s.Shutdown(ctx)
					})
				}
			}
		})
	}
}

// TestServeConnRacesClose covers the other entry point that reaches s.wg
// outside the shutdown wait: a connection handed to ServeConn directly, the
// way cmd/unistord serves socketpair peers.
func TestServeConnRacesClose(t *testing.T) {
	for i := 0; i < 200; i++ {
		s := &Server{Backend: newMemBackend(1 << 16)}
		var wg sync.WaitGroup
		for j := 0; j < 32; j++ {
			a, b, err := Socketpair()
			if err != nil {
				t.Skipf("socketpair: %v", err)
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer a.Close()
				s.ServeConn(a)
			}()
			go func() {
				b.Write([]byte{0, 0, 0, 0})
				b.Close()
			}()
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		wg.Wait()
	}
}
