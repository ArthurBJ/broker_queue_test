package main

import (
	"flag"
	"fmt"
	"net/http"
	"sync"
	"time"
)

type Queue struct {
	mu      sync.Mutex
	msgs    []string
	waiters []chan string
}

var (
	queues   = make(map[string]*Queue)
	queuesMu sync.Mutex
)

func getQueue(name string) *Queue {
	queuesMu.Lock()
	defer queuesMu.Unlock()
	if q, ok := queues[name]; ok {
		return q
	}
	queues[name] = &Queue{}
	return queues[name]
}

func main() {
	port := flag.String("port", "8080", "Port to listen on")
	flag.Parse()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		name := r.URL.Path[1:]
		q := getQueue(name)

		switch r.Method {
		case http.MethodPut:
			msg := r.URL.Query().Get("v")
			if msg == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			q.mu.Lock()
			if len(q.waiters) > 0 {
				ch := q.waiters[0]
				q.waiters = q.waiters[1:]
				q.mu.Unlock()
				ch <- msg
			} else {
				q.msgs = append(q.msgs, msg)
				q.mu.Unlock()
			}

		case http.MethodGet:
			timeout := 0
			fmt.Sscanf(r.URL.Query().Get("timeout"), "%d", &timeout)

			q.mu.Lock()
			if len(q.msgs) > 0 {
				msg := q.msgs[0]
				q.msgs = q.msgs[1:]
				q.mu.Unlock()
				fmt.Fprint(w, msg)
				return
			}

			if timeout == 0 {
				q.mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				return
			}

			ch := make(chan string, 1)
			q.waiters = append(q.waiters, ch)
			q.mu.Unlock()

			select {
			case msg := <-ch:
				fmt.Fprint(w, msg)
			case <-time.After(time.Duration(timeout) * time.Second):
				q.mu.Lock()
				for i, c := range q.waiters {
					if c == ch {
						q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
						break
					}
				}
				q.mu.Unlock()
				select {
				case msg := <-ch:
					q.mu.Lock()
					q.msgs = append([]string{msg}, q.msgs...)
					q.mu.Unlock()
				default:
				}
				w.WriteHeader(http.StatusNotFound)
			}

		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	if err := http.ListenAndServe(":"+*port, nil); err != nil {
		fmt.Println(err)
	}
}
