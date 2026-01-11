package main

import (
	"encoding/json"
	"fmt"
	"net/http"
)

type Client struct {
	ID         string
	EventsChan chan Event
}

type Event struct {
	ClientID string `json:"client_id"`
	From     string `json:"from"`
	Message  string `json:"message"`
}

var (
	broadcastChan = make(chan Event)
	eventClients  = map[string]chan Event{}
)

func main() {
	go func() {
		for v := range broadcastChan {
			if v.Message == "" || v.ClientID == "" {
				continue
			}

			for id, c := range eventClients {
				if id == v.ClientID {
					continue
				}

				c <- v
			}
		}
	}()

	http.HandleFunc("/events/{id}", sseHandler)

	http.HandleFunc("/connect", func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("id")
		eventClients[id] = make(chan Event)
	})

	http.HandleFunc("/send", func(w http.ResponseWriter, r *http.Request) {
		msg := r.URL.Query().Get("msg")
		if msg == "" {
			http.Error(w, "Mensagem não enviada", http.StatusBadRequest)
			return
		}

		id := r.URL.Query().Get("id")
		if msg == "" {
			http.Error(w, "ID não enviado", http.StatusBadRequest)
			return
		}

		broadcastChan <- Event{
			ClientID: id,
			Message:  msg,
			From:     id,
		}
	})

	fmt.Println("Servidor rodando em http://localhost:8080")
	http.ListenAndServe(":8080", nil)
}

func sseHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Expose-Headers", "Content-Type")

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming não suportado", http.StatusInternalServerError)
		return
	}

	id := r.PathValue("id")
	client := eventClients[id]

	for {
		select {
		case event := <-client:
			j, _ := json.Marshal(event)
			fmt.Fprintf(w, "data: %s\n\n", string(j))
			flusher.Flush()

		case <-r.Context().Done():
			return
		}
	}
}
