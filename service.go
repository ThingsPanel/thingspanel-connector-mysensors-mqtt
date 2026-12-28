package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	sdk "github.com/thingspanel/device-connector-sdk-go"
	"math"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const sourceKind = "mysensors-mqtt"

type frame struct {
	topic    string
	payload  []byte
	retained bool
}
type remoteDevice struct {
	ID, Name string
	Data     map[string]any
}

var measurement = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)
var topicRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}(/[A-Za-z0-9_-]{1,64}){0,5}$`)

func value(m map[string]any, k string) string { s, _ := m[k].(string); return strings.TrimSpace(s) }
func marshal(v any) string                    { b, _ := json.Marshal(v); return string(b) }
func clone(m map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range m {
		out[k] = v
	}
	return out
}
func deviceNumber(id string) string {
	s := sha256.Sum256([]byte(id))
	return sourceKind + "-" + hex.EncodeToString(s[:12])
}
func validScope(cfg map[string]any) (string, error) {
	prefix := value(cfg, "topic_prefix")
	if !topicRE.MatchString(prefix) {
		return "", fmt.Errorf("invalid topic prefix")
	}
	allowed := strings.Split(os.Getenv("MQTT_SOURCE_ALLOWED_PREFIXES"), ",")
	for _, p := range allowed {
		if prefix == strings.TrimSpace(p) {
			if value(cfg, "temperature_unit") != "C" && value(cfg, "temperature_unit") != "F" {
				return "", fmt.Errorf("temperature_unit C or F required")
			}
			return prefix, nil
		}
	}
	return "", fmt.Errorf("topic prefix not operator-authorized")
}
func jsonMap(b []byte) map[string]any {
	if len(b) > 65536 {
		return nil
	}
	var m map[string]any
	if json.Unmarshal(b, &m) != nil {
		return nil
	}
	return m
}

// MySensors 2.x gateway publishes prefix/node/child/command/ack/type.
// Only SET (1), non-ACK (0), fresh messages from explicitly approved node/child.
func parseFrames(prefix string, frames []frame, cfg map[string]any) []remoteDevice {
	allowed := map[string]bool{}
	for _, scope := range strings.Split(os.Getenv("MYSENSORS_ALLOWED_CHANNELS"), ",") {
		if strings.HasPrefix(strings.TrimSpace(scope), prefix+"/") {
			allowed[strings.TrimPrefix(strings.TrimSpace(scope), prefix+"/")] = true
		}
	}
	unit := value(cfg, "temperature_unit")
	devices := map[string]*remoteDevice{}
	for _, f := range frames {
		if f.retained || !strings.HasPrefix(f.topic, prefix+"/") || len(f.payload) > 32 {
			continue
		}
		p := strings.Split(strings.TrimPrefix(f.topic, prefix+"/"), "/")
		if len(p) != 5 || p[2] != "1" || p[3] != "0" {
			continue
		}
		valid := true
		for _, part := range p {
			n, err := strconv.Atoi(part)
			if err != nil || n < 0 || n > 254 || strconv.Itoa(n) != part {
				valid = false
				break
			}
		}
		if !valid {
			continue
		}
		id := p[0] + "-" + p[1]
		if !allowed[id] {
			continue
		}
		raw := string(f.payload)
		if !measurement.MatchString(raw) {
			continue
		}
		n, e := strconv.ParseFloat(raw, 64)
		if e != nil || math.IsNaN(n) || math.IsInf(n, 0) {
			continue
		}
		var key string
		switch p[4] {
		case "0":
			if unit == "F" {
				n = (n - 32) * 5 / 9
			} else if unit != "C" {
				continue
			}
			if n < -100 || n > 100 {
				continue
			}
			key = "temperature_c"
		case "1":
			if n < 0 || n > 100 {
				continue
			}
			key = "humidity_pct"
		case "2":
			if raw != "0" && raw != "1" {
				continue
			}
			key = "status"
		default:
			continue
		}
		d := devices[id]
		if d == nil {
			if len(devices) >= 256 {
				continue
			}
			d = &remoteDevice{ID: id, Name: "MySensors " + id, Data: map[string]any{}}
			devices[id] = d
		}
		if key == "status" {
			d.Data[key] = n == 1
		} else {
			d.Data[key] = n
		}
	}
	out := []remoteDevice{}
	for _, d := range devices {
		out = append(out, *d)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
func window(cfg map[string]any) time.Duration {
	n, ok := cfg["sample_seconds"].(float64)
	if !ok || n < 4 || n > 120 || n != math.Trunc(n) {
		return 15 * time.Second
	}
	return time.Duration(n) * time.Second
}
func collect(ctx context.Context, cfg map[string]any) ([]remoteDevice, error) {
	prefix, e := validScope(cfg)
	if e != nil {
		return nil, e
	}
	broker := os.Getenv("MQTT_SOURCE_BROKER")
	u, e := url.Parse(broker)
	if e != nil || u.Host == "" || (u.Scheme != "tcp" && u.Scheme != "ssl") || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("operator source broker invalid")
	}
	opts := mqtt.NewClientOptions().AddBroker(broker).SetClientID(fmt.Sprintf("tp-%s-%d", sourceKind, time.Now().UnixNano())).SetUsername(value(cfg, "mqtt_username")).SetPassword(value(cfg, "mqtt_password")).SetConnectTimeout(3 * time.Second).SetAutoReconnect(false).SetCleanSession(true)
	c := mqtt.NewClient(opts)
	tok := c.Connect()
	if !tok.WaitTimeout(4*time.Second) || tok.Error() != nil {
		return nil, fmt.Errorf("source MQTT connect failed")
	}
	defer c.Disconnect(0)
	var mu sync.Mutex
	frames := []frame{}
	topic := prefix + "/+/+/1/0/+"
	callback := func(_ mqtt.Client, m mqtt.Message) {
		mu.Lock()
		defer mu.Unlock()
		if len(frames) < 1024 && len(m.Payload()) <= 65536 {
			frames = append(frames, frame{m.Topic(), append([]byte(nil), m.Payload()...), m.Retained()})
		}
	}
	tok = c.Subscribe(topic, 1, callback)
	if !tok.WaitTimeout(3*time.Second) || tok.Error() != nil {
		return nil, fmt.Errorf("source MQTT subscribe failed")
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(window(cfg)):
	}
	mu.Lock()
	defer mu.Unlock()
	return parseFrames(prefix, frames, cfg), nil
}

type handler struct {
	info           sdk.ConnectorInfo
	mu             sync.RWMutex
	bound          map[string]map[string]any
	tokens         map[string]string
	clients        map[string]mqtt.Client
	reconcile      chan struct{}
	streamWake     chan struct{}
	generations    map[string]uint64
	nextGeneration uint64
}

func newHandler(info sdk.ConnectorInfo) *handler {
	return &handler{info: info, bound: map[string]map[string]any{}, tokens: map[string]string{}, clients: map[string]mqtt.Client{}, reconcile: make(chan struct{}, 1), streamWake: make(chan struct{}, 1), generations: map[string]uint64{}}
}
func (h *handler) FormConfig(context.Context) (sdk.FormConfig, error) {
	return sdk.FormConfig{Schema: map[string]any{"type": "object", "title": sourceKind + " MQTT 接入", "properties": map[string]any{"topic_prefix": map[string]any{"type": "string", "title": "已授权 MQTT 前缀"}, "mqtt_username": map[string]any{"type": "string", "title": "MQTT 用户名"}, "mqtt_password": map[string]any{"type": "string", "title": "MQTT 密码", "inputType": "password"}, "temperature_unit": map[string]any{"type": "string", "enum": []string{"C", "F"}, "title": "Configured gateway temperature scale"}, "sample_seconds": map[string]any{"type": "integer", "minimum": 4, "maximum": 120, "default": 15, "title": "发现采集窗口秒数"}, "offline_after_seconds": map[string]any{"type": "integer", "minimum": 30, "maximum": 86400, "default": 300, "title": "无新数据离线超时秒数"}}, "required": []string{"topic_prefix", "temperature_unit"}}}, nil
}
func (h *handler) FormConfigFor(ctx context.Context, req sdk.FormConfigRequest) (sdk.FormConfig, error) {
	if req.FormType == "CFG" {
		return sdk.FormConfig{Schema: map[string]any{"type": "object", "properties": map[string]any{}}}, nil
	}
	return h.FormConfig(ctx)
}
func (h *handler) RawFormDataFor(_ context.Context, req sdk.FormConfigRequest) (any, bool, error) {
	if req.FormType == "VCRT" {
		return map[string]any{}, true, nil
	}
	return nil, false, nil
}
func (h *handler) ListDevices(ctx context.Context, req sdk.DeviceListRequest) (sdk.DeviceListResponse, error) {
	cfg := jsonMap([]byte(req.Voucher))
	if cfg == nil {
		return sdk.DeviceListResponse{}, fmt.Errorf("invalid voucher")
	}
	items, e := collect(ctx, cfg)
	if e != nil {
		return sdk.DeviceListResponse{}, e
	}
	list := []sdk.DiscoveredDevice{}
	for _, d := range items {
		n := deviceNumber(value(cfg, "topic_prefix") + "/" + d.ID)
		list = append(list, sdk.DiscoveredDevice{DeviceName: d.Name, DeviceNumber: n, Description: sourceKind + " MQTT device", ProtocolConfig: marshal(map[string]any{"remote_id": d.ID, "device_number": n}), AdditionalInfo: marshal(d.Data)})
	}
	p, z := req.Page, req.PageSize
	if p < 1 {
		p = 1
	}
	if z < 1 || z > 100 {
		z = 10
	}
	start := len(list)
	if p <= len(list)/z+1 {
		start = (p - 1) * z
	}
	if start > len(list) {
		start = len(list)
	}
	end := start + z
	if end > len(list) {
		end = len(list)
	}
	return sdk.DeviceListResponse{Total: len(list), List: list[start:end]}, nil
}
func authorizedIdentity(cfg map[string]any) bool {
	target := value(cfg, "topic_prefix") + "/" + value(cfg, "remote_id")
	for _, s := range strings.Split(os.Getenv("MYSENSORS_ALLOWED_CHANNELS"), ",") {
		if target == strings.TrimSpace(s) && value(cfg, "remote_id") != "" {
			return true
		}
	}
	return false
}
func (h *handler) OnDeviceAdd(_ context.Context, r sdk.DeviceAddRequest) error {
	if _, e := validScope(r.DeviceConfig); e != nil {
		return e
	}
	if r.AccessToken == "" || !authorizedIdentity(r.DeviceConfig) {
		return fmt.Errorf("missing binding identity")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if c := h.clients[r.DeviceID]; c != nil {
		c.Disconnect(0)
		delete(h.clients, r.DeviceID)
	}
	h.bound[r.DeviceID] = clone(r.DeviceConfig)
	h.tokens[r.DeviceID] = r.AccessToken
	h.nextGeneration++
	h.generations[r.DeviceID] = h.nextGeneration
	h.wakeStreams()
	return nil
}
func (h *handler) OnConfigUpdate(_ context.Context, r sdk.ConfigUpdateRequest) error {
	if _, e := validScope(r.DeviceConfig); e != nil {
		return e
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.bound[r.DeviceID]; !ok || !authorizedIdentity(r.DeviceConfig) {
		return fmt.Errorf("unknown binding")
	}
	h.bound[r.DeviceID] = clone(r.DeviceConfig)
	h.nextGeneration++
	h.generations[r.DeviceID] = h.nextGeneration
	h.wakeStreams()
	return nil
}
func (h *handler) OnDeviceDelete(_ context.Context, r sdk.DeviceDeleteRequest) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.bound, r.DeviceID)
	delete(h.tokens, r.DeviceID)
	delete(h.generations, r.DeviceID)
	if c := h.clients[r.DeviceID]; c != nil {
		c.Disconnect(0)
		delete(h.clients, r.DeviceID)
	}
	h.wakeStreams()
	return nil
}
func (h *handler) OnEvent(context.Context, sdk.EventNotification) error {
	select {
	case h.reconcile <- struct{}{}:
	default:
	}
	return nil
}
func (h *handler) snapshot() (map[string]map[string]any, map[string]string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	a := map[string]map[string]any{}
	b := map[string]string{}
	for k, m := range h.bound {
		a[k] = clone(m)
		b[k] = h.tokens[k]
	}
	return a, b
}
func (h *handler) boundIDs() map[string]map[string]any { a, _ := h.snapshot(); return a }

func (h *handler) wakeStreams() {
	select {
	case h.streamWake <- struct{}{}:
	default:
	}
}
func (h *handler) runTelemetry(ctx context.Context) { h.runStreams(ctx) }
func (h *handler) platformClient(id, token string, cfg map[string]any, gen uint64) mqtt.Client {
	if h.info.MQTTBroker == "" || h.tokens[id] != token || h.generations[id] != gen || token == "" || !sameConfig(cfg, h.bound[id]) || !authorizedIdentity(cfg) {
		return nil
	}
	c := h.clients[id]
	if c == nil || !c.IsConnected() {
		if c != nil {
			c.Disconnect(0)
		}
		c = mqtt.NewClient(mqtt.NewClientOptions().AddBroker(h.info.MQTTBroker).SetClientID("svc-" + deviceNumber(id)).SetUsername(token).SetConnectTimeout(3 * time.Second).SetAutoReconnect(false))
		t := c.Connect()
		if !t.WaitTimeout(4*time.Second) || t.Error() != nil {
			c.Disconnect(0)
			return nil
		}
		h.clients[id] = c
	}
	return c
}
func (h *handler) sendFresh(id, token string, cfg, data map[string]any, gen uint64, at time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.platformClient(id, token, cfg, gen)
	if c == nil {
		return false
	}
	data = clone(data)
	data["observed_at"] = at.UTC().Format(time.RFC3339Nano)
	t := c.Publish("devices/telemetry", 1, false, marshal(data))
	if !t.WaitTimeout(3*time.Second) || t.Error() != nil {
		return false
	}
	t = c.Publish("devices/status/"+id, 1, false, "1")
	return t.WaitTimeout(3*time.Second) && t.Error() == nil
}
func (h *handler) sendState(id, token string, cfg map[string]any, status string, gen uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.platformClient(id, token, cfg, gen)
	if c == nil {
		return false
	}
	t := c.Publish("devices/status/"+id, 1, false, status)
	return t.WaitTimeout(3*time.Second) && t.Error() == nil
}

func (h *handler) streamSnapshot() (map[string]map[string]any, map[string]string, map[string]uint64) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	a := map[string]map[string]any{}
	b := map[string]string{}
	g := map[string]uint64{}
	for id, cfg := range h.bound {
		a[id] = clone(cfg)
		b[id] = h.tokens[id]
		g[id] = h.generations[id]
	}
	return a, b, g
}
