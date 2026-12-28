package main

import (
	"context"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	broker "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	sdk "github.com/thingspanel/device-connector-sdk-go"
	"net"
	"testing"
	"time"
)

func TestStreamingSlowThenStopped(t *testing.T) {
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	addr := l.Addr().String()
	l.Close()
	s := broker.New(nil)
	if e = s.AddHook(new(auth.AllowHook), nil); e != nil {
		t.Fatal(e)
	}
	if e = s.AddListener(listeners.NewTCP(listeners.Config{ID: "fixture", Address: addr})); e != nil {
		t.Fatal(e)
	}
	if e = s.Serve(); e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	u := "tcp://" + addr
	t.Setenv("MQTT_SOURCE_BROKER", u)
	t.Setenv("MQTT_SOURCE_ALLOWED_PREFIXES", "authorized")
	t.Setenv("MYSENSORS_ALLOWED_CHANNELS", "authorized/17-2")
	open := func(id string) mqtt.Client {
		c := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(u).SetClientID(id))
		tok := c.Connect()
		if !tok.WaitTimeout(time.Second) || tok.Error() != nil {
			t.Fatal("fixture connect")
		}
		return c
	}
	p := open("fixture-slow")
	defer p.Disconnect(0)
	monitor := open("fixture-monitor")
	defer monitor.Disconnect(0)
	status := make(chan string, 8)
	tok := monitor.Subscribe("devices/status/window-device", 1, func(_ mqtt.Client, m mqtt.Message) {
		select {
		case status <- string(m.Payload()):
		default:
		}
	})
	if !tok.WaitTimeout(time.Second) || tok.Error() != nil {
		t.Fatal("status subscribe")
	}
	data := make(chan map[string]any, 8)
	tok = monitor.Subscribe("devices/telemetry", 1, func(_ mqtt.Client, m mqtt.Message) {
		select {
		case data <- jsonMap(m.Payload()):
		default:
		}
	})
	if !tok.WaitTimeout(time.Second) || tok.Error() != nil {
		t.Fatal("telemetry subscribe")
	}
	// Retained traffic already present when the stream starts must not be replayed.
	tok = p.Publish("authorized/17/2/1/0/0", 1, true, "99")
	tok.Wait()
	h := newHandler(sdk.ConnectorInfo{MQTTBroker: u})
	cfg := map[string]any{"topic_prefix": "authorized", "sample_seconds": float64(4), "offline_after_seconds": float64(30), "temperature_unit": "C", "remote_id": "17-2"}
	if e = h.OnDeviceAdd(context.Background(), sdk.DeviceAddRequest{DeviceID: "window-device", DeviceConfig: cfg, AccessToken: "fixture-token"}); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); h.runTelemetry(ctx) }()
	defer func() { cancel(); <-done }()
	select {
	case d := <-data:
		t.Fatalf("retained data replayed: %v", d)
	case <-time.After(2 * time.Second):
	}
	send := func(v string) {
		tok := p.Publish("authorized/17/2/1/0/0", 1, false, v)
		if !tok.WaitTimeout(time.Second) || tok.Error() != nil {
			t.Fatal("publish fixture")
		}
	}
	expect := func(want float64) {
		select {
		case d := <-data:
			if d["temperature_c"] != want || d["observed_at"] == nil {
				t.Fatalf("unexpected data %v", d)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("telemetry missing")
		}
		select {
		case v := <-status:
			if v != "1" {
				t.Fatalf("unexpected status %q", v)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("online status missing")
		}
	}
	send("24.5")
	expect(24.5)
	// No message in an interval longer than former sample_seconds=4.
	select {
	case v := <-status:
		t.Fatalf("quiet but healthy source unexpectedly emitted %q", v)
	case <-time.After(7 * time.Second):
	}
	send("25.5")
	expect(25.5)
	at := time.Now()
	p.Disconnect(0)
	select {
	case v := <-status:
		if v != "0" || time.Since(at) < 28*time.Second {
			t.Fatalf("wrong timeout status %s at %v", v, time.Since(at))
		}
	case <-time.After(35 * time.Second):
		t.Fatal("stopped source never reported offline")
	}
	t.Log("PASS slow sender stays online, new report accepted, stopped sender expires")
	// Rebind same identity: no old generation is allowed to publish new status.
	_, _, gens := h.streamSnapshot()
	g := gens["window-device"]
	_ = h.OnDeviceDelete(ctx, sdk.DeviceDeleteRequest{DeviceID: "window-device"})
	if e = h.OnDeviceAdd(ctx, sdk.DeviceAddRequest{DeviceID: "window-device", DeviceConfig: cfg, AccessToken: "fixture-token"}); e != nil {
		t.Fatal(e)
	}
	if h.sendFresh("window-device", "fixture-token", cfg, map[string]any{"temperature_c": 77.0}, g, time.Now()) {
		t.Fatal("old binding generation accepted")
	}
}
