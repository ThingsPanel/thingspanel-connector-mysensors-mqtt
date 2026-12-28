package main

import (
	"fmt"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	broker "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"log"
	"net/http"
	"sync"
	"time"
)

func main() {
	s := broker.New(nil)
	if e := s.AddHook(new(auth.Hook), &auth.Options{Ledger: &auth.Ledger{Users: auth.Users{
		"fixture-reader": {Password: "fixture-only-password", ACL: auth.Filters{"authorized/#": auth.ReadOnly}},
		"fixture-sender": {Password: "fixture-sender-only", ACL: auth.Filters{"authorized/#": auth.WriteOnly}},
	}}}); e != nil {
		log.Fatal(e)
	}
	if e := s.AddListener(listeners.NewTCP(listeners.Config{ID: "fixture", Address: ":1883"})); e != nil {
		log.Fatal(e)
	}
	if e := s.Serve(); e != nil {
		log.Fatal(e)
	}
	defer s.Close()
	p := mqtt.NewClient(mqtt.NewClientOptions().AddBroker("tcp://127.0.0.1:1883").SetClientID("fixture-sender").SetUsername("fixture-sender").SetPassword("fixture-sender-only"))
	t := p.Connect()
	if !t.WaitTimeout(4*time.Second) || t.Error() != nil {
		log.Fatal("fixture connect failed")
	}
	defer p.Disconnect(0)
	var mu sync.Mutex
	active := true
	temp := "24.5"
	publish := func() {
		mu.Lock()
		defer mu.Unlock()
		if !active {
			return
		}
		for topic, value := range map[string]string{"authorized/17/2/1/0/0": temp, "authorized/17/2/1/0/1": "52"} {
			t := p.Publish(topic, 1, false, value)
			if !t.WaitTimeout(time.Second) || t.Error() != nil {
				log.Fatal("fixture publish failed")
			}
		}
	}
	// No port exposed by Docker. This is fixture-only control, never production code.
	http.HandleFunc("POST /quiet", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		active = false
		mu.Unlock()
		fmt.Fprintln(w, "quiet")
	})
	http.HandleFunc("POST /resume", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		active = true
		mu.Unlock()
		fmt.Fprintln(w, "resume")
	})
	http.HandleFunc("POST /slow-new", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		temp = "25.5"
		active = true
		mu.Unlock()
		publish()
		mu.Lock()
		active = false
		mu.Unlock()
		fmt.Fprintln(w, "sent")
	})
	http.HandleFunc("POST /recover", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		temp = "26.5"
		active = true
		mu.Unlock()
		publish()
		fmt.Fprintln(w, "recover")
	})
	go func() { log.Fatal(http.ListenAndServe(":8080", nil)) }()
	for {
		publish()
		time.Sleep(500 * time.Millisecond)
	}
}
