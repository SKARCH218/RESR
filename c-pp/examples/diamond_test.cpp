// Standard RESR test scenario: right-click a diamond block -> latency message + 1 emerald.
//
//   cmake -S . -B build && cmake --build build -j && ./build/diamond_test
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <string>

#include <resr/client.hpp>

namespace {
resr::App* g_app = nullptr;

std::string env_or(const char* name, const char* fallback) {
    const char* value = std::getenv(name);
    return value && *value ? value : fallback;
}
} // namespace

int main() {
    resr::App app({
        .server_id = env_or("RESR_SERVER_ID", "lobby"),
        .redis_uri = env_or("RESR_REDIS_URI", "redis://127.0.0.1:6379"),
    });

    app.on_interact("DIAMOND_BLOCK", "RIGHT_CLICK_BLOCK", [](const resr::Event& event) {
        const double latency_ms = event.latency_ms(); // now (epoch ms) - event.ts
        char latency[32];
        std::snprintf(latency, sizeof latency, "%.2f", latency_ms);
        event.player.send_message(
            std::string("<aqua>[C++]</aqua> 클릭 감지! 왕복 전 지연: <yellow>") + latency + "ms");
        event.player.give_item("EMERALD", 1);
    });

    g_app = &app;
    std::signal(SIGINT, [](int) { g_app->stop(); });
    std::signal(SIGTERM, [](int) { g_app->stop(); });

    try {
        app.run();
    } catch (const std::exception& e) {
        std::fprintf(stderr, "resr: %s\n", e.what());
        return 1;
    }
    return 0;
}
