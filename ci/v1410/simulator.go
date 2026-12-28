package main

import (
	mqtt "github.com/eclipse/paho.mqtt.golang"
	broker "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"log"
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
	for {
		for topic, value := range map[string]string{"authorized/17/2/1/0/0": "24.5", "authorized/17/2/1/0/1": "52"} {
			t := p.Publish(topic, 1, false, value)
			if !t.WaitTimeout(time.Second) || t.Error() != nil {
				log.Fatal("fixture publish failed")
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
}
