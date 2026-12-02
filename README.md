# RESR — Redis Event Send & Receive

Paper(Minecraft 1.21.4+) 서버의 게임 이벤트를 **Redis Pub/Sub + MessagePack**으로 외부 런타임에 전달하고,
외부 스크립트가 보낸 액션을 다시 인게임에서 실행하는 다국어 스크립팅 엔진 프로토타입입니다.
설계 명세는 [PLAN.md](PLAN.md)를 참고하세요.

```
Paper 서버 (RESR-Plugin.jar)                         스크립트 런타임 (py / js / kt / go / rs / c-pp)
  이벤트 ── 규칙 필터 ── PUBLISH resr:events:<id>  ──►  핸들러 실행
  메인 스레드에서 액션 실행 ◄── resr:actions:<id>  ◄──  player.send_message(), give_item() ...
  규칙 캐시 ◄── SMEMBERS resr:rules:<id> ◄── "RELOAD" on resr:rules:sync:<id> ◄── SADD (스크립트 시작 시)
```

| 디렉토리 | 구성 요소 | 스택 |
|---|---|---|
| `/` (`src/main`) | **RESR-Plugin** | Kotlin, Paper API 1.21.4, Lettuce, jackson-dataformat-msgpack, ShadowJar |
| `py/` | RESR-Script-py (기준 레퍼런스) | Python 3.11+, 데몬 스레드 + `redis.asyncio`, `msgpack` |
| `js/` | RESR-Script-js | TypeScript, Node.js 20+ / Bun, `ioredis`, `@msgpack/msgpack` |
| `kt/` | RESR-Script-kt | Kotlin JVM 21, Coroutines, Lettuce, jackson-msgpack |
| `go/` | RESR-Script-go | Go 1.23+, `go-redis/v9`, `vmihailenco/msgpack/v5` |
| `rs/` | RESR-Script-rs | Rust 2021, `tokio`, `redis`, `rmp-serde` |
| `c-pp/` | RESR-Script-cpp | C++20, CMake, redis-plus-plus, msgpack-cxx |
| `tools/` | 모의 플러그인 / 벤치마크 | Python |

## 1. 플러그인 빌드 및 설치

```bash
./gradlew shadowJar            # -> build/libs/RESR-Plugin.jar  (JDK 21 필요)
```

jar를 Paper 서버의 `plugins/`에 넣고 실행하면 `plugins/RESR-Plugin/config.yml`이 생성됩니다.

```yaml
server-id: "lobby"                      # 모든 키/채널에 붙는 서버 식별자
redis-uri: "redis://127.0.0.1:6379"
```

## 2. 표준 테스트 시나리오 실행

모든 SDK에 동일한 예제가 들어 있습니다: **다이아몬드 블록 우클릭 → 지연시간 메시지 + 에메랄드 1개 지급**.
Redis와 Paper 서버를 띄운 뒤 아래 중 하나를 실행하고 인게임에서 다이아몬드 블록을 우클릭하세요.
공통 환경 변수: `RESR_SERVER_ID`(기본 `lobby`), `RESR_REDIS_URI`(기본 `redis://127.0.0.1:6379`).

| SDK | 실행 명령 |
|---|---|
| Python | `cd py && pip install -e . && python examples/diamond_test.py` |
| Node.js | `cd js && npm install && npm run example` |
| Bun | `cd js && bun install && bun run example:bun` |
| Kotlin | `cd kt && ./gradlew run` |
| Go | `cd go && go run ./cmd/diamond_test` |
| Rust | `cd rs && cargo run --release --example diamond_test` |
| C++ | `cd c-pp && cmake -S . -B build && cmake --build build -j && ./build/diamond_test` |

C++ 빌드는 `libhiredis-dev`가 필요하며, redis-plus-plus / msgpack-cxx가 시스템에 없으면 CMake가
GitHub에서 내려받습니다(`-DRESR_FETCH_DEPS=OFF`로 끌 수 있음).

### Python: `async` 없이 쓰는 API

`Server("lobby")`를 만들면 백그라운드 데몬 스레드가 Redis 연결과 수신 루프를 맡습니다. 메인 스레드는
`while True`, `time.sleep()`, `input()`, Flask 등 평소 방식 그대로 쓰면 되고, 핸들러는 일반 `def`로
작성합니다(스레드 풀에서 실행되므로 핸들러 안에서 블로킹해도 수신이 멈추지 않습니다).

```python
from resr import Server

lobby = Server("lobby")                       # redis_uri 기본값: redis://127.0.0.1:6379

@lobby.on_interact(block="DIAMOND_BLOCK", action="RIGHT_CLICK_BLOCK")
def handle_diamond(e):
    e.player.msg(f"<aqua>[Python]</aqua> 클릭 감지! 지연: <yellow>{e.latency}ms")
    e.player.give("EMERALD", 1)

lobby.join()                                  # 메인 스레드 유지
```

```python
import time
from resr import Server

lobby = Server("lobby")
while True:                                   # examples/hello_loop.py
    lobby.broadcast("<green>helloworld</green>")
    time.sleep(1)
```

| 대상 | 메서드 |
|---|---|
| `Server` | `on_interact`, `on_block_break`, `on_chat`, `on_join`, `on_quit`, `on(event, *filters)`, `broadcast(msg)`, `command(cmd)`, `join()` / `wait()`, `flush()`, `close()` |
| `e.player` | `msg`, `actionbar`, `title`, `give`, `run(cmd, executor="PLAYER")`, `uuid`, `name` |
| `e` | `event`, `ts`, `latency`(ms), `data` (`e.block`처럼 속성으로도 접근) |

- **액션은 즉시 반환**: `broadcast`, `msg`, `give` 등은 백그라운드 스레드의 발행 큐에 넣고 바로 돌아오며,
  호출 순서대로 발행됩니다. 발행 실패는 예외가 아니라 `resr` 로거의 경고로 남습니다. 스크립트 종료 시
  남은 큐는 최대 2초간 비워지고, 직접 기다리려면 `lobby.flush()`를 쓰면 됩니다.
- **핸들러 풀**: `ThreadPoolExecutor(max_workers=100)` (`Server(..., max_workers=N)`으로 조정).
- **재연결**: Redis 연결이 끊기면 1초 간격으로 재연결하며 규칙을 다시 등록합니다.
- `lobby.join()`(별칭 `lobby.wait()`)은 Ctrl+C로 조용히 종료됩니다.

### 권장 운영 패턴: 기능별 `.py` 프로세스 분리

기능마다 `.py` 파일을 나눠 **각각 독립 프로세스로** 같은 `server_id`에 붙이는 것을 표준으로 합니다.
규칙은 Redis Set에 `SADD`되므로 프로세스들의 규칙이 합집합으로 합쳐지고, 한 프로세스가 죽거나
재시작해도 나머지는 영향을 받지 않습니다.

```bash
python examples/hello_loop.py      # 터미널 1: 1초마다 helloworld 방송
python examples/diamond_test.py    # 터미널 2: 다이아몬드 블록 클릭 처리
```

같은 규칙을 등록한 프로세스가 여럿이면 이벤트가 각 프로세스에 모두 전달되어 핸들러가 프로세스 수만큼
실행된다는 점에 유의하세요(Pub/Sub은 분배가 아니라 방송입니다).

## 3. 지연 시간(Latency) 비교

**인게임 측정** — 각 예제가 채팅으로 출력하는 값은 `SDK 수신 시각 − event.ts`(플러그인이 이벤트를 찍은
epoch ms)입니다. `ts`가 정수 ms이므로 해상도는 1ms이고, 서버와 스크립트가 다른 머신이면 시계 오차가 그대로
포함됩니다. 여러 SDK를 동시에 띄우면 한 번의 클릭에 대해 언어별 메시지가 나란히 출력되어 바로 비교할 수 있습니다
(이 경우 에메랄드도 SDK 수만큼 지급됩니다).

**Minecraft 없이 측정** — `tools/mock_plugin.py`가 플러그인 역할을 대신해 이벤트를 발행하고, 돌아오는
액션의 스키마를 검증하면서 발행→액션 수신 왕복 시간을 잽니다.

```bash
pip install redis msgpack
tools/bench.sh                # 전체 SDK 빌드 + 실행 + 측정
tools/bench.sh py go rs       # 일부만
COUNT=1000 tools/bench.sh
```

출력 예 (로컬 Redis, 이벤트 200건, 참고용 — 환경에 따라 달라집니다):

```
[py]  OK  n=200  round-trip ms: min=0.465 p50=0.809 p95=1.442 p99=3.500
[js]  OK  n=200  round-trip ms: min=0.455 p50=0.802 p95=2.659 p99=5.842
[bun] OK  n=200  round-trip ms: min=0.432 p50=0.760 p95=1.653 p99=2.857
[go]  OK  n=200  round-trip ms: min=0.467 p50=0.707 p95=0.960 p99=1.631
[rs]  OK  n=200  round-trip ms: min=0.395 p50=0.708 p95=0.945 p99=3.091
[kt]  OK  n=200  round-trip ms: min=1.240 p50=1.912 p95=62.87 p99=82.94   # JIT 워밍업 포함
```

이 수치에는 측정기(Python) 자체의 오버헤드가 포함되므로 절대값보다 언어 간 상대 비교용으로 보세요.

## 4. Wire Protocol v1 요약

| 키 / 채널 | 종류 | 방향 | 내용 |
|---|---|---|---|
| `resr:rules:<id>` | Set | SDK → Plugin | 규칙 문자열 `<event>:<filter_1>:<filter_2>` |
| `resr:rules:sync:<id>` | Pub/Sub | SDK → Plugin | `"RELOAD"` (평문) |
| `resr:events:<id>` | Pub/Sub | Plugin → SDK | MessagePack `{event, server, ts, player{uuid,name}, data}` |
| `resr:actions:<id>` | Pub/Sub | SDK → Plugin | MessagePack `{action, uuid, payload}` |

| 이벤트 | `data` | 규칙 |
|---|---|---|
| `interact` | `block, action, world, x, y, z` | `interact:<BLOCK>:<ACTION>` |
| `block_break` | `block, world, x, y, z` | `block_break:<BLOCK>` |
| `chat` | `message` | `chat:*` |
| `join` / `quit` | — | `join:*` / `quit:*` |

| 액션 | `payload` |
|---|---|
| `BROADCAST_MESSAGE` | `message` (MiniMessage), `uuid` = `"*"` — 서버 전체 채팅 |
| `SEND_MESSAGE`, `SEND_ACTIONBAR` | `message` (MiniMessage) |
| `SEND_TITLE` | `title, subtitle, fade_in, stay, fade_out` (틱 단위, 기본 10/70/20) |
| `GIVE_ITEM` | `material, amount` |
| `RUN_COMMAND` | `command, executor` (`"CONSOLE"` \| `"PLAYER"`) |

### 구현상 알아둘 점

- **규칙 매칭**: 세그먼트 단위로 정확 일치 또는 `*`. 규칙에서 생략된 뒤쪽 필터는 `*`로 취급합니다
  (`interact:DIAMOND_BLOCK`은 모든 클릭 액션에 일치).
- **이중 필터링**: 플러그인은 "어떤 스크립트든 등록한 규칙"에 맞으면 발행하므로, 각 SDK는 수신한 이벤트를
  자신의 핸들러 필터로 한 번 더 걸러냅니다.
- `interact`는 주 손(main hand) 이벤트만 발행합니다(Bukkit이 손마다 한 번씩 발생시키는 중복 방지).
  클릭한 블록이 없으면 `block`은 `"AIR"`, 좌표는 플레이어 위치입니다.
- `RUN_COMMAND`의 `executor`가 `"PLAYER"`가 아니면 콘솔로 실행하며, 이때 `uuid`는 생략할 수 있습니다.
  `BROADCAST_MESSAGE`도 대상 플레이어가 필요 없습니다. 그 외 액션은 대상 플레이어가 오프라인이면 조용히 무시됩니다.
- 규칙은 스크립트가 종료되어도 Redis Set에 남습니다(다른 스크립트와 규칙을 공유할 수 있기 때문).
  정리하려면 `SREM resr:rules:<id> <rule>` 후 `PUBLISH resr:rules:sync:<id> RELOAD`.
  플러그인은 놓친 알림에 대비해 60초마다 규칙을 다시 읽습니다.
- **보안**: Redis에 쓸 수 있는 누구나 콘솔 명령을 실행할 수 있습니다. Redis를 외부에 노출하지 말고
  인증(ACL/비밀번호)을 사용하세요.
