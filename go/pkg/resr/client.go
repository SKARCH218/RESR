// Package resr is the Go SDK for the RESR (Redis Event Send & Receive) Paper bridge.
//
// It implements Wire Protocol v1 (see PLAN.md, section 3):
//
//	resr:rules:<sid>       Set of subscription rules (plain UTF-8 strings)
//	resr:rules:sync:<sid>  Pub/Sub, "RELOAD" tells the plugin to re-read the Set
//	resr:events:<sid>      Pub/Sub, plugin -> SDK, MessagePack
//	resr:actions:<sid>     Pub/Sub, SDK -> plugin, MessagePack
package resr

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/vmihailenco/msgpack/v5"
)

// Handler processes one event. It runs in its own goroutine.
type Handler func(ctx context.Context, event *Event) error

// filterFields lists which data fields a rule's filter segments are compared against.
var filterFields = map[string][]string{
	"interact":    {"block", "action"},
	"block_break": {"block"},
}

// Player is the player an event is about; its methods publish actions back to the server.
type Player struct {
	UUID string `msgpack:"uuid"`
	Name string `msgpack:"name"`

	app *App
}

// SendMessage sends a chat message (MiniMessage format).
func (p *Player) SendMessage(ctx context.Context, message string) error {
	return p.app.SendAction(ctx, "SEND_MESSAGE", p.UUID, map[string]any{"message": message})
}

// SendActionbar shows an action bar message (MiniMessage format).
func (p *Player) SendActionbar(ctx context.Context, message string) error {
	return p.app.SendAction(ctx, "SEND_ACTIONBAR", p.UUID, map[string]any{"message": message})
}

// SendTitle shows a title; timings are in ticks.
func (p *Player) SendTitle(ctx context.Context, title, subtitle string, fadeIn, stay, fadeOut int) error {
	return p.app.SendAction(ctx, "SEND_TITLE", p.UUID, map[string]any{
		"title": title, "subtitle": subtitle, "fade_in": fadeIn, "stay": stay, "fade_out": fadeOut,
	})
}

// GiveItem gives amount of a Bukkit Material (e.g. "EMERALD").
func (p *Player) GiveItem(ctx context.Context, material string, amount int) error {
	return p.app.SendAction(ctx, "GIVE_ITEM", p.UUID, map[string]any{"material": material, "amount": amount})
}

// RunCommand runs a command as this player ("PLAYER") or as the console ("CONSOLE").
func (p *Player) RunCommand(ctx context.Context, command, executor string) error {
	return p.app.SendAction(ctx, "RUN_COMMAND", p.UUID, map[string]any{"command": command, "executor": executor})
}

// Event is a decoded event payload (Wire Protocol v1, section 3.2).
type Event struct {
	Event  string         `msgpack:"event"`
	Server string         `msgpack:"server"`
	TS     int64          `msgpack:"ts"`
	Player Player         `msgpack:"player"`
	Data   map[string]any `msgpack:"data"`
}

// LatencyMs is the time in milliseconds between the plugin stamping the event and now
// (clock-skew sensitive).
func (e *Event) LatencyMs() float64 {
	return float64(time.Now().UnixMicro())/1000.0 - float64(e.TS)
}

type registration struct {
	event   string
	filters []string
	handler Handler
}

func (r *registration) rule() string {
	return strings.Join(append([]string{r.event}, r.filters...), ":")
}

func (r *registration) matches(e *Event) bool {
	fields := filterFields[e.Event]
	for i, expected := range r.filters {
		if expected == "*" {
			continue
		}
		if i >= len(fields) || fmt.Sprint(e.Data[fields[i]]) != expected {
			return false
		}
	}
	return true
}

// Options configures an App. Zero values fall back to the defaults.
type Options struct {
	ServerID       string // default "lobby"
	RedisURI       string // default "redis://127.0.0.1:6379"
	MaxConcurrency int    // maximum handlers running at once, default 100
}

// App registers handlers and runs the receive loop.
type App struct {
	opts          Options
	registrations map[string][]*registration
	rdb           *redis.Client
}

// New creates an App. Register handlers before calling Run.
func New(opts Options) *App {
	if opts.ServerID == "" {
		opts.ServerID = "lobby"
	}
	if opts.RedisURI == "" {
		opts.RedisURI = "redis://127.0.0.1:6379"
	}
	if opts.MaxConcurrency <= 0 {
		opts.MaxConcurrency = 100
	}
	return &App{opts: opts, registrations: make(map[string][]*registration)}
}

func (a *App) key(kind string) string { return "resr:" + kind + ":" + a.opts.ServerID }

// On registers a handler for "<event>:<filter_1>:<filter_2>" ("*" is a wildcard).
func (a *App) On(event string, handler Handler, filters ...string) {
	a.registrations[event] = append(a.registrations[event], &registration{event, filters, handler})
}

// OnInteract handles PlayerInteractEvent; pass "*" (or "") to match any block or action.
func (a *App) OnInteract(block, action string, handler Handler) {
	a.On("interact", handler, orWildcard(block), orWildcard(action))
}

// OnBlockBreak handles BlockBreakEvent; pass "*" (or "") to match any block.
func (a *App) OnBlockBreak(block string, handler Handler) {
	a.On("block_break", handler, orWildcard(block))
}

// OnChat handles AsyncChatEvent.
func (a *App) OnChat(handler Handler) { a.On("chat", handler, "*") }

// OnJoin handles PlayerJoinEvent.
func (a *App) OnJoin(handler Handler) { a.On("join", handler, "*") }

// OnQuit handles PlayerQuitEvent.
func (a *App) OnQuit(handler Handler) { a.On("quit", handler, "*") }

func orWildcard(s string) string {
	if s == "" {
		return "*"
	}
	return s
}

// Rules returns the sorted, de-duplicated rule strings of all registered handlers.
func (a *App) Rules() []string {
	seen := make(map[string]struct{})
	for _, regs := range a.registrations {
		for _, r := range regs {
			seen[r.rule()] = struct{}{}
		}
	}
	rules := make([]string, 0, len(seen))
	for rule := range seen {
		rules = append(rules, rule)
	}
	sort.Strings(rules)
	return rules
}

// SendAction publishes a raw action payload (Wire Protocol v1, section 3.3).
// An empty uuid omits the field (console commands).
func (a *App) SendAction(ctx context.Context, action, uuid string, payload map[string]any) error {
	if a.rdb == nil {
		return errors.New("resr: app is not running; call Run first")
	}
	body := map[string]any{"action": action, "payload": payload}
	if uuid != "" {
		body["uuid"] = uuid
	}
	packed, err := msgpack.Marshal(body)
	if err != nil {
		return err
	}
	return a.rdb.Publish(ctx, a.key("actions"), packed).Err()
}

// Broadcast sends a chat message (MiniMessage format) to everyone on the server.
func (a *App) Broadcast(ctx context.Context, message string) error {
	return a.SendAction(ctx, "BROADCAST_MESSAGE", "*", map[string]any{"message": message})
}

// RunConsoleCommand runs a command as the server console.
func (a *App) RunConsoleCommand(ctx context.Context, command string) error {
	return a.SendAction(ctx, "RUN_COMMAND", "", map[string]any{"command": command, "executor": "CONSOLE"})
}

// Run registers the rules, then receives and dispatches events until ctx is cancelled.
// It returns nil on cancellation.
func (a *App) Run(ctx context.Context) error {
	opt, err := redis.ParseURL(a.opts.RedisURI)
	if err != nil {
		return fmt.Errorf("resr: invalid redis uri: %w", err)
	}
	a.rdb = redis.NewClient(opt)
	defer a.rdb.Close()

	// Subscribe (and wait for the confirmation) first so no event published right after
	// the RELOAD is missed. go-redis gives the subscription its own connection.
	pubsub := a.rdb.Subscribe(ctx, a.key("events"))
	defer pubsub.Close()
	if _, err := pubsub.Receive(ctx); err != nil {
		return fmt.Errorf("resr: subscribe failed: %w", err)
	}

	rules := a.Rules()
	if len(rules) > 0 {
		members := make([]any, len(rules))
		for i, rule := range rules {
			members[i] = rule
		}
		if err := a.rdb.SAdd(ctx, a.key("rules"), members...).Err(); err != nil {
			return fmt.Errorf("resr: registering rules failed: %w", err)
		}
	}
	if err := a.rdb.Publish(ctx, a.key("rules:sync"), "RELOAD").Err(); err != nil {
		return fmt.Errorf("resr: rule sync failed: %w", err)
	}
	log.Printf("[resr] registered %d rule(s) on %s: %v", len(rules), a.key("rules"), rules)

	var wg sync.WaitGroup
	defer wg.Wait()
	semaphore := make(chan struct{}, a.opts.MaxConcurrency)
	messages := pubsub.Channel(redis.WithChannelSize(1024))

	for {
		select {
		case <-ctx.Done():
			return nil
		case msg, ok := <-messages:
			if !ok {
				return errors.New("resr: subscription closed")
			}
			event := new(Event)
			if err := msgpack.Unmarshal([]byte(msg.Payload), event); err != nil {
				log.Printf("[resr] dropped malformed event payload (%d bytes): %v", len(msg.Payload), err)
				continue
			}
			event.Player.app = a
			for _, reg := range a.registrations[event.Event] {
				if !reg.matches(event) {
					continue
				}
				// One goroutine per event: a slow handler must not stall the receive loop.
				wg.Add(1)
				go func(reg *registration) {
					defer wg.Done()
					semaphore <- struct{}{}
					defer func() { <-semaphore }()
					defer func() {
						if r := recover(); r != nil {
							log.Printf("[resr] handler panicked for '%s' event: %v", event.Event, r)
						}
					}()
					if err := reg.handler(ctx, event); err != nil && ctx.Err() == nil {
						log.Printf("[resr] handler failed for '%s' event: %v", event.Event, err)
					}
				}(reg)
			}
		}
	}
}
