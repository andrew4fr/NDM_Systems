package main

import (
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type broker struct {
	mu        sync.RWMutex
	queueList map[string]*queue
}

func newBroker() *broker {
	return &broker{queueList: make(map[string]*queue)}
}

func (b *broker) getQueue(name string) *queue {
	b.mu.Lock()
	defer b.mu.Unlock()

	if q, ok := b.queueList[name]; ok {
		return q
	}

	q := &queue{}
	b.queueList[name] = q

	return q
}

type queue struct {
	mu       sync.Mutex
	messages []string
	readers  []chan string
}

func (q *queue) put(msg string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.readers) > 0 {
		reader := q.readers[0]
		q.readers = q.readers[1:]
		reader <- msg
	} else {
		q.messages = append(q.messages, msg)
	}
}

func (q *queue) get(timeout int) (string, bool) {
	q.mu.Lock()

	if len(q.messages) > 0 {
		msg := q.messages[0]
		q.messages = q.messages[1:]
		q.mu.Unlock()

		return msg, true
	}

	if timeout == 0 {
		q.mu.Unlock()

		return "", false
	}

	ch := make(chan string, 1)
	q.readers = append(q.readers, ch)
	q.mu.Unlock()

	select {
	case msg := <-ch:
		return msg, true
	case <-time.After(time.Duration(timeout) * time.Second):
		q.mu.Lock()
		for i, v := range q.readers {
			if v == ch {
				q.readers = append(q.readers[:i], q.readers[i+1:]...)
				break
			}
		}
		q.mu.Unlock()

		return "", false
	}
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "Usage: go run main.go <port>")
		os.Exit(1)
	}
	port := os.Args[1]

	b := newBroker()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		queueName := strings.Trim(r.URL.Path, "/")
		if queueName == "" {
			w.WriteHeader(http.StatusNotFound)

			return
		}

		switch r.Method {
		case http.MethodPut:
			v := r.URL.Query().Get("v")
			if v == "" {
				w.WriteHeader(http.StatusBadRequest)

				return
			}
			b.getQueue(queueName).put(v)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			timeout := 0
			if t := r.URL.Query().Get("timeout"); t != "" {
				var err error
				timeout, err = strconv.Atoi(t)
				if err != nil || timeout < 0 {
					w.WriteHeader(http.StatusBadRequest)

					return
				}
			}

			msg, ok := b.getQueue(queueName).get(timeout)
			if !ok {
				w.WriteHeader(http.StatusNotFound)

				return
			}
			w.Write([]byte(msg))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	fmt.Printf("Server is listening on port %s\n", port)
	if err := http.ListenAndServe(":"+port, nil); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}
