// RESR-Script-cpp: C++20 SDK for the RESR (Redis Event Send & Receive) Paper bridge.
//
// Implements Wire Protocol v1 (see PLAN.md, section 3):
//
//   resr:rules:<sid>       Set of subscription rules (plain UTF-8 strings)
//   resr:rules:sync:<sid>  Pub/Sub, "RELOAD" tells the plugin to re-read the Set
//   resr:events:<sid>      Pub/Sub, plugin -> SDK, MessagePack
//   resr:actions:<sid>     Pub/Sub, SDK -> plugin, MessagePack
//
// Header-only; link against redis-plus-plus (+ hiredis) and msgpack-cxx.
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

#include <msgpack.hpp>
#include <sw/redis++/redis++.h>

namespace resr {

/// A scalar from an event's `data` map.
using Value = std::variant<std::monostate, bool, std::int64_t, double, std::string>;

inline std::string to_string(const Value& value) {
    struct Visitor {
        std::string operator()(std::monostate) const { return "nil"; }
        std::string operator()(bool b) const { return b ? "true" : "false"; }
        std::string operator()(std::int64_t i) const { return std::to_string(i); }
        std::string operator()(double d) const { return std::to_string(d); }
        std::string operator()(const std::string& s) const { return s; }
    };
    return std::visit(Visitor{}, value);
}

namespace detail {

using Packer = msgpack::packer<msgpack::sbuffer>;

inline void pack_str(Packer& pk, std::string_view s) {
    pk.pack_str(static_cast<std::uint32_t>(s.size()));
    pk.pack_str_body(s.data(), static_cast<std::uint32_t>(s.size()));
}

/// Publishes actions (Wire Protocol v1, section 3.3). Thread-safe.
class ActionSender {
public:
    ActionSender(std::shared_ptr<sw::redis::Redis> redis, std::string channel)
        : redis_(std::move(redis)), channel_(std::move(channel)) {}

    /// `write_payload` must pack exactly one msgpack value (normally a map).
    template <typename WritePayload>
    void send(std::string_view action, std::string_view uuid, WritePayload&& write_payload) const {
        msgpack::sbuffer buffer;
        Packer pk(buffer);
        pk.pack_map(uuid.empty() ? 2 : 3);
        pack_str(pk, "action");
        pack_str(pk, action);
        if (!uuid.empty()) {
            pack_str(pk, "uuid");
            pack_str(pk, uuid);
        }
        pack_str(pk, "payload");
        write_payload(pk);
        redis_->publish(channel_, std::string_view(buffer.data(), buffer.size()));
    }

private:
    std::shared_ptr<sw::redis::Redis> redis_;
    std::string channel_;
};

inline std::string str_of(const msgpack::object& o) {
    if (o.type != msgpack::type::STR) throw msgpack::type_error();
    return std::string(o.via.str.ptr, o.via.str.size);
}

inline Value value_of(const msgpack::object& o) {
    switch (o.type) {
        case msgpack::type::BOOLEAN: return o.via.boolean;
        case msgpack::type::POSITIVE_INTEGER: return static_cast<std::int64_t>(o.via.u64);
        case msgpack::type::NEGATIVE_INTEGER: return o.via.i64;
        case msgpack::type::FLOAT32:
        case msgpack::type::FLOAT64: return o.via.f64;
        case msgpack::type::STR: return str_of(o);
        default: return std::monostate{};
    }
}

/// Fixed-size worker pool so handlers never run on (or block) the receive loop.
class WorkerPool {
public:
    explicit WorkerPool(std::size_t size) {
        for (std::size_t i = 0; i < size; ++i) {
            workers_.emplace_back([this] { work(); });
        }
    }

    ~WorkerPool() {
        {
            std::lock_guard lock(mutex_);
            stopping_ = true;
        }
        ready_.notify_all();
        for (auto& worker : workers_) worker.join();
    }

    void submit(std::function<void()> job) {
        {
            std::lock_guard lock(mutex_);
            jobs_.push_back(std::move(job));
        }
        ready_.notify_one();
    }

private:
    void work() {
        for (;;) {
            std::function<void()> job;
            {
                std::unique_lock lock(mutex_);
                ready_.wait(lock, [this] { return stopping_ || !jobs_.empty(); });
                if (jobs_.empty()) return; // stopping and drained
                job = std::move(jobs_.front());
                jobs_.pop_front();
            }
            job();
        }
    }

    std::mutex mutex_;
    std::condition_variable ready_;
    std::deque<std::function<void()>> jobs_;
    std::vector<std::thread> workers_;
    bool stopping_ = false;
};

} // namespace detail

/// The player an event is about; its methods publish actions back to the server.
class Player {
public:
    std::string uuid;
    std::string name;

    /// Sends a chat message (MiniMessage format).
    void send_message(std::string_view message) const { send_text("SEND_MESSAGE", message); }

    /// Shows an action bar message (MiniMessage format).
    void send_actionbar(std::string_view message) const { send_text("SEND_ACTIONBAR", message); }

    /// Shows a title; timings are in ticks.
    void send_title(std::string_view title, std::string_view subtitle = "", int fade_in = 10, int stay = 70,
                    int fade_out = 20) const {
        actions_->send("SEND_TITLE", uuid, [&](detail::Packer& pk) {
            pk.pack_map(5);
            detail::pack_str(pk, "title");
            detail::pack_str(pk, title);
            detail::pack_str(pk, "subtitle");
            detail::pack_str(pk, subtitle);
            detail::pack_str(pk, "fade_in");
            pk.pack(fade_in);
            detail::pack_str(pk, "stay");
            pk.pack(stay);
            detail::pack_str(pk, "fade_out");
            pk.pack(fade_out);
        });
    }

    /// Gives `amount` of a Bukkit Material (e.g. "EMERALD").
    void give_item(std::string_view material, int amount = 1) const {
        actions_->send("GIVE_ITEM", uuid, [&](detail::Packer& pk) {
            pk.pack_map(2);
            detail::pack_str(pk, "material");
            detail::pack_str(pk, material);
            detail::pack_str(pk, "amount");
            pk.pack(amount);
        });
    }

    /// Runs a command as this player ("PLAYER") or as the console ("CONSOLE").
    void run_command(std::string_view command, std::string_view executor = "PLAYER") const {
        actions_->send("RUN_COMMAND", uuid, [&](detail::Packer& pk) {
            pk.pack_map(2);
            detail::pack_str(pk, "command");
            detail::pack_str(pk, command);
            detail::pack_str(pk, "executor");
            detail::pack_str(pk, executor);
        });
    }

private:
    friend class App;

    void send_text(std::string_view action, std::string_view message) const {
        actions_->send(action, uuid, [&](detail::Packer& pk) {
            pk.pack_map(1);
            detail::pack_str(pk, "message");
            detail::pack_str(pk, message);
        });
    }

    std::shared_ptr<const detail::ActionSender> actions_;
};

/// A decoded event payload (Wire Protocol v1, section 3.2).
struct Event {
    std::string event;
    std::string server;
    std::int64_t ts = 0;
    Player player;
    std::map<std::string, Value> data;

    /// Milliseconds between the plugin stamping the event and now (clock-skew sensitive).
    double latency_ms() const {
        using namespace std::chrono;
        const auto now = duration_cast<microseconds>(system_clock::now().time_since_epoch()).count();
        return static_cast<double>(now) / 1000.0 - static_cast<double>(ts);
    }
};

using Handler = std::function<void(const Event&)>;

struct Options {
    std::string server_id = "lobby";
    std::string redis_uri = "redis://127.0.0.1:6379";
    /// Worker threads running handlers; 0 picks max(4, hardware threads).
    std::size_t workers = 0;
};

/// Registers handlers and runs the (blocking) receive loop.
class App {
public:
    explicit App(Options options = {}) : options_(std::move(options)) {
        if (options_.workers == 0) {
            options_.workers = std::max<std::size_t>(4, std::thread::hardware_concurrency());
        }
    }

    /// Registers a handler for "<event>:<filter_1>:<filter_2>" ("*" is a wildcard).
    App& on(std::string event, std::vector<std::string> filters, Handler handler) {
        registrations_[std::move(event)].push_back({std::move(filters), std::move(handler)});
        return *this;
    }

    App& on_interact(std::string block, std::string action, Handler handler) {
        return on("interact", {std::move(block), std::move(action)}, std::move(handler));
    }
    App& on_block_break(std::string block, Handler handler) {
        return on("block_break", {std::move(block)}, std::move(handler));
    }
    App& on_chat(Handler handler) { return on("chat", {"*"}, std::move(handler)); }
    App& on_join(Handler handler) { return on("join", {"*"}, std::move(handler)); }
    App& on_quit(Handler handler) { return on("quit", {"*"}, std::move(handler)); }

    /// Sorted, de-duplicated rule strings of all registered handlers.
    std::vector<std::string> rules() const {
        std::set<std::string> rules;
        for (const auto& [event, regs] : registrations_) {
            for (const auto& reg : regs) {
                std::string rule = event;
                for (const auto& filter : reg.filters) rule += ":" + filter;
                rules.insert(std::move(rule));
            }
        }
        return {rules.begin(), rules.end()};
    }

    /// Sends a chat message (MiniMessage format) to everyone. Only valid while `run()` is active.
    void broadcast(std::string_view message) const {
        if (!actions_) throw std::logic_error("resr: app is not running; call run() first");
        actions_->send("BROADCAST_MESSAGE", "*", [&](detail::Packer& pk) {
            pk.pack_map(1);
            detail::pack_str(pk, "message");
            detail::pack_str(pk, message);
        });
    }

    /// Runs a command as the server console. Only valid while `run()` is active.
    void run_console_command(std::string_view command) const {
        if (!actions_) throw std::logic_error("resr: app is not running; call run() first");
        actions_->send("RUN_COMMAND", "", [&](detail::Packer& pk) {
            pk.pack_map(2);
            detail::pack_str(pk, "command");
            detail::pack_str(pk, command);
            detail::pack_str(pk, "executor");
            detail::pack_str(pk, "CONSOLE");
        });
    }

    /// Registers the rules, then receives and dispatches events until `stop()` is called.
    void run() {
        stop_ = false;
        const std::string uri = normalize_uri(options_.redis_uri);
        auto redis = std::make_shared<sw::redis::Redis>(uri);
        actions_ = std::make_shared<const detail::ActionSender>(redis, key("actions"));

        // The subscriber gets its own connection with a short read timeout so the loop
        // can notice stop() between messages.
        sw::redis::Redis sub_redis(uri + (uri.find('?') == std::string::npos ? "?" : "&") + "socket_timeout=200ms");
        auto subscriber = sub_redis.subscriber();
        detail::WorkerPool pool(options_.workers);

        subscriber.on_message([&](std::string /*channel*/, std::string message) { dispatch(pool, message); });
        // Subscribe first so no event published right after the RELOAD is missed.
        subscriber.subscribe(key("events"));

        const auto registered = rules();
        if (!registered.empty()) redis->sadd(key("rules"), registered.begin(), registered.end());
        redis->publish(key("rules:sync"), "RELOAD");
        std::cerr << "[resr] registered " << registered.size() << " rule(s) on " << key("rules") << '\n';

        while (!stop_) {
            try {
                subscriber.consume();
            } catch (const sw::redis::TimeoutError&) {
                // no message within the read timeout; re-check the stop flag
            }
        }
        actions_.reset();
    }

    /// Makes `run()` return. Safe to call from another thread or a signal handler.
    void stop() noexcept { stop_ = true; }

private:
    struct Registration {
        std::vector<std::string> filters;
        Handler handler;

        bool matches(const Event& event) const {
            static const std::map<std::string, std::vector<std::string>, std::less<>> filter_fields = {
                {"interact", {"block", "action"}},
                {"block_break", {"block"}},
            };
            const auto fields = filter_fields.find(event.event);
            for (std::size_t i = 0; i < filters.size(); ++i) {
                if (filters[i] == "*") continue;
                if (fields == filter_fields.end() || i >= fields->second.size()) return false;
                const auto value = event.data.find(fields->second[i]);
                if (value == event.data.end() || to_string(value->second) != filters[i]) return false;
            }
            return true;
        }
    };

    std::string key(std::string_view kind) const {
        return "resr:" + std::string(kind) + ":" + options_.server_id;
    }

    /// redis-plus-plus spells the plain TCP scheme "tcp://"; accept "redis://" too.
    static std::string normalize_uri(std::string uri) {
        constexpr std::string_view scheme = "redis://";
        if (uri.compare(0, scheme.size(), scheme) == 0) uri.replace(0, scheme.size(), "tcp://");
        return uri;
    }

    void dispatch(detail::WorkerPool& pool, const std::string& raw) {
        auto event = std::make_shared<Event>();
        try {
            const msgpack::object_handle handle = msgpack::unpack(raw.data(), raw.size());
            const msgpack::object& root = handle.get();
            if (root.type != msgpack::type::MAP) throw msgpack::type_error();
            for (const auto& entry : root.via.map) {
                const std::string field = detail::str_of(entry.key);
                if (field == "event") {
                    event->event = detail::str_of(entry.val);
                } else if (field == "server") {
                    event->server = detail::str_of(entry.val);
                } else if (field == "ts") {
                    event->ts = entry.val.as<std::int64_t>();
                } else if (field == "player" && entry.val.type == msgpack::type::MAP) {
                    for (const auto& p : entry.val.via.map) {
                        const std::string name = detail::str_of(p.key);
                        if (name == "uuid") event->player.uuid = detail::str_of(p.val);
                        if (name == "name") event->player.name = detail::str_of(p.val);
                    }
                } else if (field == "data" && entry.val.type == msgpack::type::MAP) {
                    for (const auto& d : entry.val.via.map) {
                        event->data.emplace(detail::str_of(d.key), detail::value_of(d.val));
                    }
                }
            }
            if (event->event.empty() || event->player.uuid.empty()) throw msgpack::type_error();
        } catch (const std::exception& e) {
            std::cerr << "[resr] dropped malformed event payload (" << raw.size() << " bytes): " << e.what() << '\n';
            return;
        }
        event->player.actions_ = actions_;

        const auto regs = registrations_.find(event->event);
        if (regs == registrations_.end()) return;
        for (const auto& reg : regs->second) {
            if (!reg.matches(*event)) continue;
            // Handlers run on the pool: a slow one must not stall the receive loop.
            pool.submit([event, handler = reg.handler] {
                try {
                    handler(*event);
                } catch (const std::exception& e) {
                    std::cerr << "[resr] handler failed for '" << event->event << "' event: " << e.what() << '\n';
                }
            });
        }
    }

    Options options_;
    std::map<std::string, std::vector<Registration>> registrations_;
    std::shared_ptr<const detail::ActionSender> actions_;
    std::atomic<bool> stop_{false};
};

} // namespace resr
