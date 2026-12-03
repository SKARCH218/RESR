> **현재 범위: SDK는 `py/`, `js/`만 유지합니다.** 아래 `kt/`, `go/`, `rs/`, `c-pp/` 내용은 설계 당시 기록이며 해당 디렉토리는 삭제되었습니다(git 기록에서 복원 가능).

# RESR (Redis Event Send & Receive) 프로젝트 개발 계획서

## 1. 프로젝트 개요 및 목표
* **목적:** Paper(Minecraft 1.21.4+) 서버의 게임 이벤트를 Redis(Pub/Sub + MessagePack)를 통해 외부 네이티브 런타임으로 초저지연 전송하고, 외부 런타임에서 처리한 결과를 다시 인게임 액션으로 실행하는 다국어 스크립팅 엔진 프로토타입 구축.
* **핵심 설계 원칙:**
  1. **Zero-Waste Filtering (Push-down):** 스크립트 런타임이 등록한 구독 규칙(`resr:rules:<server_id>`)을 Paper 플러그인 메모리에 동기화하여, 조건에 부합하는 이벤트만 직렬화 및 발행한다.
  2. **Non-blocking Execution:** Paper 플러그인의 Redis 수신부는 Netty/비동기 스레드에서 동작하며, 실제 Bukkit API 호출만 `Bukkit.getScheduler().runTask()`로 메인 스레드에 위임한다.
  3. **Pure Synchronous Python & Multi-Process Isolation (`RESR-Script-py`):**
     * 스크립트 작성자에게 복잡한 `async/await`나 이벤트 루프 관리를 노출하지 않는다.
     * `Server("lobby")` 내부 백그라운드 데몬 스레드가 Redis I/O를 전담하고, `ThreadPoolExecutor(max_workers=100)`으로 이벤트를 병렬 디스패치한다.
     * 복잡한 동시성 제어 대신 **역할/기능별로 `.py` 파일을 분리하여 독립 프로세스로 실행**하는 것을 표준 아키텍처로 채택한다. (GIL 우회, 장애 격리, 무중단 부분 재시작 달성)
  4. **Language-Agnostic Protocol:** 모든 언어별 SDK(`py`, `js`, `kt`, `go`, `rs`, `c-pp`)는 완전히 동일한 Redis 채널 및 MessagePack 스키마를 구현하여 `RESR-Plugin.jar` 수정 없이 호환된다.

---

## 2. 디렉토리 구조 (`RESR-Plugin/`)

```text
RESR-Plugin/
├── PLAN.md                        # 본 개발 명세서
├── settings.gradle.kts            # 루트 프로젝트명: RESR-Plugin
├── build.gradle.kts               # Kotlin + Paper API 1.21.4 + Lettuce + Jackson-MessagePack + ShadowJar
├── src/main/
│   ├── kotlin/kr/zepick/resr/
│   │   ├── ResrPlugin.kt          # 플러그인 엔트리포인트 (Lifecycle 관리)
│   │   ├── config/ResrConfig.kt   # config.yml 로더 (server-id, redis-uri)
│   │   ├── redis/RedisBridge.kt   # Lettuce Pub/Sub, 규칙 캐싱 및 동기화, msgpack 직렬화
│   │   ├── listener/
│   │   │   └── FilteredEventListener.kt # 메모리 캐시 기반 1차 필터링 후 이벤트 발행
│   │   └── action/
│   │       └── ActionExecutor.kt  # 수신된 액션 페이로드를 메인 스레드에서 실행
│   └── resources/
│       ├── plugin.yml             # name: RESR-Plugin, api-version: '1.21'
│       └── config.yml             # server-id: "lobby", redis-uri: "redis://127.0.0.1:6379"
├── py/                            # [Python 3.11+] RESR-Script-py (Daemon Thread + ThreadPool + redis + msgpack)
│   ├── pyproject.toml
│   ├── resr/
│   │   └── __init__.py            # Server, Player, Event (순정 동기 API 제공)
│   └── examples/
│       ├── hello_loop.py          # 독립 프로세스 1: 1초 주기 helloworld 방송
│       └── diamond_test.py        # 독립 프로세스 2: 다이아몬드 블록 클릭 이벤트 처리
├── js/                            # [Node.js 20+ / Bun] RESR-Script-js (ioredis + @msgpack/msgpack)
│   ├── package.json
│   ├── src/index.ts
│   └── examples/diamond_test.ts
├── kt/                            # [Kotlin JVM 21] RESR-Script-kt (Coroutines + Lettuce + jackson-msgpack)
│   ├── build.gradle.kts
│   └── src/main/kotlin/...
├── go/                            # [Go 1.23+] RESR-Script-go (go-redis/v9 + vmihailenco/msgpack/v5)
│   ├── go.mod
│   ├── pkg/resr/client.go
│   └── cmd/diamond_test/main.go
├── rs/                            # [Rust 2021] RESR-Script-rs (tokio + redis + rmp-serde)
│   ├── Cargo.toml
│   ├── src/lib.rs
│   └── examples/diamond_test.rs
└── c-pp/                          # [C++20] RESR-Script-cpp (redis-plus-plus + msgpack-cxx)
    ├── CMakeLists.txt
    ├── include/resr/client.hpp
    └── examples/diamond_test.cpp
```

---

## 3. 공통 통신 규약 (Wire Protocol v1)

모든 페이로드는 **MessagePack(바이너리)** 형식으로 인코딩하여 전송한다. (단, `rules` Set 멤버 및 알림은 UTF-8 평문 문자열 사용)

### 3.1 Redis 키 및 Pub/Sub 채널 명세
* **구독 규칙 저장소 (Redis Set):** `resr:rules:<server_id>`
  * 여러 개의 스크립트 프로세스가 동시에 같은 `<server_id>`에 접속하더라도 `SADD`를 통해 규칙이 합집합(Union)으로 자동 병합된다.
  * 규칙 포맷: `<event_type>:<filter_1>:<filter_2>` (와일드카드 `*` 허용)
  * 예시:
    * `interact:DIAMOND_BLOCK:RIGHT_CLICK_BLOCK`
    * `block_break:DIAMOND_ORE`
    * `chat:*`
* **규칙 변경 알림 채널 (Pub/Sub):** `resr:rules:sync:<server_id>`
  * 스크립트가 `SADD`로 규칙을 추가한 직후 `"RELOAD"` 메시지를 `PUBLISH`하면, `RESR-Plugin`이 즉시 Set을 다시 읽어 메모리 캐시를 갱신한다.
* **이벤트 발행 채널 (Pub/Sub):** `resr:events:<server_id>` (`RESR-Plugin` → `SDK`)
* **액션 명령 채널 (Pub/Sub):** `resr:actions:<server_id>` (`SDK` → `RESR-Plugin`)

### 3.2 이벤트 페이로드 스키마 (`resr:events:<server_id>`)
```json
{
  "event": "interact",
  "server": "lobby",
  "ts": 1733126400123,
  "player": {
    "uuid": "550e8400-e29b-41d4-a716-446655440000",
    "name": "PlayerName"
  },
  "data": {
    "block": "DIAMOND_BLOCK",
    "action": "RIGHT_CLICK_BLOCK",
    "world": "world",
    "x": 100,
    "y": 64,
    "z": -200
  }
}
```
* **지원 대상 초기 이벤트 (MVP 4종):**
  1. `interact` (`PlayerInteractEvent`): `data` = `{block, action, world, x, y, z}` / 규칙 = `interact:<BLOCK>:<ACTION>`
  2. `block_break` (`BlockBreakEvent`): `data` = `{block, world, x, y, z}` / 규칙 = `block_break:<BLOCK>`
  3. `chat` (`AsyncChatEvent`): `data` = `{message}` / 규칙 = `chat:*`
  4. `join` / `quit` (`PlayerJoinEvent`, `PlayerQuitEvent`): `data` = `{}` / 규칙 = `join:*`, `quit:*`

### 3.3 액션 페이로드 스키마 (`resr:actions:<server_id>`)
```json
{
  "action": "SEND_MESSAGE",
  "uuid": "550e8400-e29b-41d4-a716-446655440000",
  "payload": {
    "message": "<green><bold>[RESR]</bold> <white>다이아몬드 블록을 클릭했습니다! (지연: 1.2ms)"
  }
}
```
* **지원 대상 초기 액션 (MVP 6종):**
  1. `BROADCAST_MESSAGE`: `uuid` = `"*"`, `payload.message` (MiniMessage 파싱 후 `Bukkit.broadcast()`로 전체 채팅 출력)
  2. `SEND_MESSAGE`: `payload.message` (MiniMessage 포맷 파싱 후 `player.sendMessage()`)
  3. `SEND_ACTIONBAR`: `payload.message` (`player.sendActionBar()`)
  4. `SEND_TITLE`: `payload.{title, subtitle, fade_in, stay, fade_out}`
  5. `GIVE_ITEM`: `payload.{material, amount}`
  6. `RUN_COMMAND`: `payload.{command, executor}` (`"CONSOLE"` 또는 `"PLAYER"`)

---

## 4. 컴포넌트별 상세 구현 지침

### Phase 1: `RESR-Plugin` (Kotlin / Paper 1.21.4)
* **의존성 (`build.gradle.kts`):**
  * `io.papermc.paper:paper-api:1.21.4-R0.1-SNAPSHOT`
  * `io.lettuce:lettuce-core:6.5.1.RELEASE` (비동기 Pub/Sub 및 커맨드용 커넥션 2개 분리 필수)
  * `org.msgpack:jackson-dataformat-msgpack:0.9.8` + `com.fasterxml.jackson.module:jackson-module-kotlin:2.18.2`
  * `com.gradleup.shadow` (의존성 패키징 및 `io.lettuce`, `org.msgpack` relocate 처리)
* **핵심 동작 요구사항:**
  * 플러그인 활성화 시 `resr:rules:<server_id>`를 조회해 `ConcurrentHashMap.newKeySet<String>()`에 적재하고, `resr:rules:sync:<server_id>` 및 `resr:actions:<server_id>`를 구독한다.
  * 리스너(`FilteredEventListener`)는 `EventPriority.MONITOR`, `ignoreCancelled = true`로 동작하며, 메모리 Set에 일치하는 규칙(정확 일치 또는 와일드카드 `*`)이 없으면 즉시 `return`한다.
  * `ActionExecutor`는 수신된 MessagePack을 역직렬화한 뒤 `Bukkit.getScheduler().runTask(plugin, Runnable { ... })` 내부에서 대상 플레이어(`Bukkit.getPlayer(UUID)`) 또는 전체 브로드캐스트(`BROADCAST_MESSAGE`) 액션을 실행한다.

### Phase 2: `py/` (`RESR-Script-py`) — 순정 동기 파이썬 & 멀티 프로세스 표준 SDK
* **기술 스택:** Python 3.11+, `redis>=5.2.0` (`redis.asyncio`), `msgpack>=1.1.0`
* **핵심 아키텍처:**
  * `Server("lobby")` 생성 시 백그라운드 **데몬 스레드**에서 내부 `asyncio` 이벤트 루프와 Redis 연결을 시작한다.
  * 수신된 이벤트는 `ThreadPoolExecutor(max_workers=100)`을 통해 일반 `def` 핸들러로 디스패치한다. 따라서 핸들러 내부에서 `time.sleep()`, `requests.post()`, `input()` 등 블로킹 I/O를 사용해도 수신 루프가 멈추지 않는다.
  * `lobby.broadcast()`, `e.player.msg()`, `e.player.give()` 등 모든 액션 메서드는 내부적으로 `asyncio.run_coroutine_threadsafe()`를 통해 즉시 발행 큐에 전달되므로 일반 동기 코드에서 한 줄로 호출한다.
  * `lobby.join()` (또는 `lobby.wait()`) 헬퍼를 제공하여, `while True` 루프가 없는 이벤트 전용 스크립트도 메인 스레드가 종료되지 않고 Ctrl+C(`KeyboardInterrupt`)로 깔끔하게 종료될 수 있게 한다.
* **권장 운영 패턴 (기능별 `.py` 프로세스 분리):**
  * **프로세스 1 (`examples/hello_loop.py`):** 주기적 루프 전담
    ```python
    import time
    from resr import Server

    lobby = Server("lobby")

    while True:
        lobby.broadcast("<green>helloworld</green>")
        print("Sent: helloworld")
        time.sleep(1)
    ```
  * **프로세스 2 (`examples/diamond_test.py`):** 인게임 이벤트 전담
    ```python
    from resr import Server

    lobby = Server("lobby")

    @lobby.on_interact(block="DIAMOND_BLOCK", action="RIGHT_CLICK_BLOCK")
    def handle_diamond(e):
        e.player.msg(f"<aqua>[Python]</aqua> 클릭 감지! 지연: <yellow>{e.latency}ms")
        e.player.give("EMERALD", 1)

    lobby.join()
    ```

### Phase 3: 다국어 SDK (`js/`, `kt/`, `go/`, `rs/`, `c-pp/`)
* 각 폴더에 독립 실행 가능한 패키지와 동일한 **"다이아몬드 블록 우클릭 → 지연시간 계산 메시지 출력 + 에메랄드 1개 지급"** 테스트 예제를 작성한다.
* **언어별 라이브러리 규격:**
  * **`js/`:** TypeScript + `ioredis` (구독용/발행용 클라이언트 2개 분리) + `@msgpack/msgpack`
  * **`kt/`:** Kotlin Coroutines (`kotlinx-coroutines-core`) + `lettuce-core` + `jackson-dataformat-msgpack`
  * **`go/`:** `github.com/redis/go-redis/v9` + `github.com/vmihailenco/msgpack/v5` (고루틴 per 이벤트)
  * **`rs/`:** `tokio` (full) + `redis` (`tokio-comp` feature) + `rmp-serde` + `serde` (`tokio::spawn` per 이벤트)
  * **`c-pp/`:** CMake + `sewenew/redis-plus-plus` + `msgpack-c` (`msgpack-cxx`, header-only)

---

## 5. 단계별 실행 및 검증 체크리스트 (Claude 작업 순서)

1. **[Step 1] 루트 `RESR-Plugin` 구현 및 빌드 검증**
   * `settings.gradle.kts`, `build.gradle.kts`, Kotlin 소스 작성 후 `./gradlew shadowJar` 실행하여 `build/libs/RESR-Plugin.jar` 정상 생성 확인.
2. **[Step 2] `py/` (`RESR-Script-py`) 구현 및 기준 동작 검증**
   * `resr/__init__.py` 및 `examples/hello_loop.py`, `examples/diamond_test.py` 작성.
   * 로컬 Redis 및 Paper 서버에서 `hello_loop.py`와 `diamond_test.py`를 **두 개의 별도 터미널 프로세스**로 동시 실행하여 정상 공존 및 동작 확인.
3. **[Step 3] `js/` 및 `go/` SDK 구현**
   * `RESR-Script-js`와 `RESR-Script-go` 구현 및 컴파일(`tsc` / `go build`) 검증.
4. **[Step 4] `kt/`, `rs/`, `c-pp/` SDK 구현**
   * `RESR-Script-kt`, `RESR-Script-rs`, `RESR-Script-cpp` 구현 및 각 빌드 시스템(`gradle`, `cargo check/build`, `cmake`) 검증.
5. **[Step 5] 통합 실행 및 벤치마크 문서 작성**
   * 루트에 각 언어별 SDK를 실행하고 `event.ts` 기준 메시지 전달 지연 시간(Latency)을 비교할 수 있는 `README.md` 작성.

---

### Claude에게 전달할 첫 프롬프트 예시
> `PLAN.md`를 읽고 먼저 **Step 1 (`RESR-Plugin.jar` Kotlin/Gradle 프로젝트)**과 **Step 2 (`py/` `RESR-Script-py` 패키지 및 `hello_loop.py`, `diamond_test.py`)**부터 파일 생성 및 빌드 검증까지 진행해 줘.