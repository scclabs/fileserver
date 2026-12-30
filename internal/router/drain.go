/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package router

import (
	"context"
	"net"
	"sync/atomic"
	"time"
)

const lingerPoll = 20 * time.Millisecond

// drainListener makes shutdown wait for data the kernel has buffered.
// http.Server.Shutdown returns once handlers have, but up to several megabytes
// of a response may still be in a socket's send buffer, and they are lost when
// the Pod's network is removed right after the process exits.
type drainListener struct {
	net.Listener
	// deadline is when draining ends, in Unix nanoseconds; zero before then.
	deadline atomic.Int64
	closing  atomic.Int64
}

func (l *drainListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if tcp, ok := c.(*net.TCPConn); ok {
		return &drainConn{TCPConn: tcp, l: l}, nil
	}
	return c, nil
}

// drain makes connections closed from now on linger until timeout has passed.
func (l *drainListener) drain(timeout time.Duration) {
	l.deadline.Store(time.Now().Add(timeout).UnixNano())
}

// wait blocks until every lingering connection is closed or ctx ends.
func (l *drainListener) wait(ctx context.Context) error {
	t := time.NewTicker(lingerPoll)
	defer t.Stop()
	for l.closing.Load() > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
	return nil
}

type drainConn struct {
	*net.TCPConn
	l      *drainListener
	closed atomic.Bool
}

// Close lingers in the background while draining, because http.Server closes
// idle connections one after another with its lock held.
func (c *drainConn) Close() error {
	deadline := c.l.deadline.Load()
	if deadline == 0 {
		return c.TCPConn.Close()
	}
	if !c.closed.CompareAndSwap(false, true) {
		return net.ErrClosed
	}
	c.l.closing.Add(1)
	go func() {
		defer c.l.closing.Add(-1)
		if left := time.Until(time.Unix(0, deadline)); left > 0 {
			_ = c.SetLinger(int(left/time.Second) + 1)
		}
		_ = c.TCPConn.Close()
	}()
	return nil
}
