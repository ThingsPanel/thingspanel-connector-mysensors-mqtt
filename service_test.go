package main

import (
	"context"
	"encoding/json"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	broker "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	sdk "github.com/thingspanel/device-connector-sdk-go"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func sample(prefix string) []frame { return []frame{{prefix + "/17/2/1/0/0", []byte("24.5"), false}} }
func field() string                { return "temperature_c" }
func TestParse(t *testing.T) {
	t.Setenv("MYSENSORS_ALLOWED_CHANNELS", "authorized/17-2")
	cfg := map[string]any{"temperature_unit": "C"}
	d := parseFrames("authorized", sample("authorized"), cfg)
	if len(d) != 1 || d[0].Data[field()] != 24.5 {
		t.Fatalf("%+v", d)
	}
	for _, f := range []frame{{"nope/17/2/1/0/0", []byte("24"), false}, {"authorized/18/2/1/0/0", []byte("24"), false}, {"authorized/17/2/1/1/0", []byte("24"), false}, {"authorized/17/2/0/0/0", []byte("24"), false}, {"authorized/17/2/1/0/0", []byte("24"), true}, {"authorized/17/2/1/0/0", []byte("NaN"), false}, {"authorized/017/2/1/0/0", []byte("24"), false}, {"authorized/17/2/1/0/1", []byte("101"), false}} {
		if len(parseFrames("authorized", []frame{f}, cfg)) != 0 {
			t.Fatal("invalid frame accepted", f.topic)
		}
	}
	d = parseFrames("authorized", []frame{{"authorized/17/2/1/0/0", []byte("77"), false}, {"authorized/17/2/1/0/1", []byte("0"), false}, {"authorized/17/2/1/0/2", []byte("0"), false}}, map[string]any{"temperature_unit": "F"})
	if len(d) != 1 || d[0].Data[field()] != float64(25) || d[0].Data["humidity_pct"] != float64(0) || d[0].Data["status"] != false {
		t.Fatal(d)
	}
}
func TestLiveMQTT(t *testing.T) {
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
	p := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(u).SetClientID("fixture"))
	tok := p.Connect()
	if !tok.WaitTimeout(time.Second) || tok.Error() != nil {
		t.Fatal("connect fixture")
	}
	defer p.Disconnect(0)
	frames := sample("authorized")
	for _, f := range frames {
		if f.retained {
			p.Publish(f.topic, 1, true, f.payload).Wait()
		}
	}
	done := make(chan struct{})
	defer close(done)
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				for _, f := range frames {
					if !f.retained {
						p.Publish(f.topic, 1, false, f.payload)
					}
				}
			}
		}
	}()
	ctx := context.Background()
	h := newHandler(sdk.ConnectorInfo{MQTTBroker: u})
	cfg := map[string]any{"topic_prefix": "authorized", "sample_seconds": float64(4), "temperature_unit": "C"}
	r, e := h.ListDevices(ctx, sdk.DeviceListRequest{Voucher: marshal(cfg)})
	if e != nil || len(r.List) != 1 {
		t.Fatalf("discover %+v %v", r, e)
	}
	var pc map[string]any
	if e = json.Unmarshal([]byte(r.List[0].ProtocolConfig), &pc); e != nil {
		t.Fatal(e)
	}
	cfg["remote_id"] = pc["remote_id"]
	cfg["device_number"] = pc["device_number"]
	if e = h.OnDeviceAdd(ctx, sdk.DeviceAddRequest{DeviceID: "platform-id", DeviceConfig: cfg, AccessToken: "fixture-token"}); e != nil {
		t.Fatal(e)
	}
	got := make(chan map[string]any, 3)
	p.Subscribe("devices/telemetry", 1, func(_ mqtt.Client, m mqtt.Message) {
		x := jsonMap(m.Payload())
		select {
		case got <- x:
		default:
		}
	}).Wait()
	streamCtx, stopStreams := context.WithCancel(ctx)
	streamDone := make(chan struct{})
	defer func() { stopStreams(); <-streamDone }()
	go func() { defer close(streamDone); h.runTelemetry(streamCtx) }()
	select {
	case m := <-got:
		if m[field()] != 24.5 || m["observed_at"] == nil {
			t.Fatal(m)
		}
	case <-time.After(7 * time.Second):
		t.Fatal("no bound telemetry")
	}
	_ = h.OnDeviceDelete(ctx, sdk.DeviceDeleteRequest{DeviceID: "platform-id"})
	select {
	case <-got:
	default:
	}
	select {
	case <-got:
		t.Fatal("published after delete")
	case <-time.After(2 * time.Second):
	}
	if _, e = validScope(map[string]any{"topic_prefix": "unauthorized"}); e == nil {
		t.Fatal("unapproved topic")
	}
}

func TestSDKHealthAndForm(t *testing.T) {
	info := sdk.ConnectorInfo{ServiceIdentifier: sourceKind, InstanceID: "fixture"}
	s := sdk.NewServer(info, newHandler(info))
	for _, path := range []string{"/health", "/api/v1/form/config"} {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != 200 {
			t.Fatalf("%s %d %s", path, w.Code, w.Body.String())
		}
	}
}
