// A TCP proxy that adds a fixed delay to every HTTP request, like
// latency_proxy.py but able to carry thousands of requests at once (one
// goroutine per direction of each connection, no shared state).
//
// Usage: go run latency_proxy.go LISTEN_PORT TARGET_HOST:PORT DELAY_MS
//
// A request is "new" when the client sends after the server has answered
// (or first on a connection): it is held for DELAY_MS before being passed
// on. The rest of a large upload is not delayed again.
//
// With STATS=1 it prints, every second in which there was traffic, how
// many requests started and the bytes sent each way. With STATS_PORT=n it
// answers GET http://127.0.0.1:n/ with the totals since it started:
// "requests up down now" (bytes from clients, bytes to clients, and
// microseconds since the proxy started, the clock REQLOG uses).
//
// With REQLOG=path it appends one line per request to that file:
// "connection start_us first_byte_us last_byte_us bytes_down", times in
// microseconds since the proxy started (start is when the request was
// passed on, after the delay).
package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var requests, up, down atomic.Int64
var totalRequests, totalUp, totalDown atomic.Int64
var connIDs atomic.Int64
var began = time.Now()
var reqlog chan string

func main() {
	if len(os.Args) != 4 {
		fmt.Fprintln(os.Stderr, "usage: latency_proxy LISTEN_PORT TARGET_HOST:PORT DELAY_MS")
		os.Exit(2)
	}
	ms, err := strconv.Atoi(os.Args[3])
	if err != nil {
		panic(err)
	}
	delay := time.Duration(ms) * time.Millisecond
	ln, err := net.Listen("tcp", "127.0.0.1:"+os.Args[1])
	if err != nil {
		panic(err)
	}
	if path := os.Getenv("REQLOG"); path != "" {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			panic(err)
		}
		reqlog = make(chan string, 1<<16)
		go func() {
			for l := range reqlog {
				f.WriteString(l)
			}
		}()
	}
	if p := os.Getenv("STATS_PORT"); p != "" {
		go http.ListenAndServe("127.0.0.1:"+p, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			fmt.Fprintf(w, "%d %d %d %d\n", totalRequests.Load(), totalUp.Load(), totalDown.Load(), time.Since(began).Microseconds())
		}))
	}
	if os.Getenv("STATS") == "1" {
		go func() {
			for range time.Tick(time.Second) {
				r := requests.Swap(0)
				u, d := up.Swap(0), down.Swap(0)
				if r > 0 || u > 0 || d > 0 {
					fmt.Printf("%s requests=%d up=%d down=%d\n", time.Now().Format("15:04:05"), r, u, d)
				}
			}
		}()
	}
	for {
		c, err := ln.Accept()
		if err != nil {
			continue
		}
		go handle(c, os.Args[2], delay)
	}
}

func handle(client net.Conn, target string, delay time.Duration) {
	server, err := net.Dial("tcp", target)
	if err != nil {
		client.Close()
		return
	}
	// Set by the response side when the server has sent something: the
	// client's next bytes start a new request.
	var answered atomic.Bool
	answered.Store(true)
	id := connIDs.Add(1)
	// The current request: when it was passed on, first and last byte of
	// its answer, bytes of answer.
	var mu sync.Mutex
	var cur struct {
		on                bool
		start, first, last time.Duration
		bytes             int64
	}
	flush := func() {
		if reqlog != nil && cur.on {
			reqlog <- fmt.Sprintf("%d %d %d %d %d\n", id, cur.start.Microseconds(), cur.first.Microseconds(), cur.last.Microseconds(), cur.bytes)
		}
		cur.on = false
	}
	done := make(chan struct{}, 2)
	go func() {
		buf := make([]byte, 1<<16)
		for {
			n, err := client.Read(buf)
			if n > 0 {
				if answered.Swap(false) {
					requests.Add(1)
					totalRequests.Add(1)
					time.Sleep(delay)
					mu.Lock()
					flush()
					cur.on, cur.start, cur.first, cur.last, cur.bytes = true, time.Since(began), 0, 0, 0
					mu.Unlock()
				}
				up.Add(int64(n))
				totalUp.Add(int64(n))
				if _, werr := server.Write(buf[:n]); werr != nil {
					break
				}
			}
			if err != nil {
				break
			}
		}
		server.(*net.TCPConn).CloseWrite()
		done <- struct{}{}
	}()
	go func() {
		buf := make([]byte, 1<<16)
		for {
			n, err := server.Read(buf)
			if n > 0 {
				answered.Store(true)
				mu.Lock()
				now := time.Since(began)
				if cur.first == 0 {
					cur.first = now
				}
				cur.last = now
				cur.bytes += int64(n)
				mu.Unlock()
				down.Add(int64(n))
				totalDown.Add(int64(n))
				if _, werr := client.Write(buf[:n]); werr != nil {
					break
				}
			}
			if err != nil {
				if err != io.EOF {
					break
				}
				break
			}
		}
		client.(*net.TCPConn).CloseWrite()
		done <- struct{}{}
	}()
	<-done
	<-done
	mu.Lock()
	flush()
	mu.Unlock()
	client.Close()
	server.Close()
}
