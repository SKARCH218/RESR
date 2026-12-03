# HANDOFF — RESR 작업 인계

이 문서는 클라우드 세션에서 진행한 작업을 로컬 머신에서 이어받는 에이전트를 위한 것입니다.
명세는 [PLAN.md](PLAN.md)(v3, 최신), 사용법과 프로토콜 요약은 [README.md](README.md)에 있으니 먼저 읽으세요.
여기에는 **그 두 문서에 없는 것**만 적습니다: 무엇이 검증됐고 무엇이 안 됐는지, 명세 밖에서 내린 결정,
다음에 할 일.

- 저장소: `skarch218/resr`, 브랜치 `ccr-ab414c4c-iheshb` (원격에 푸시 완료, PR 없음, `main`에는 커밋 없음)
- 마지막 커밋: `18f5b5a` "Adopt plan v3: ..."

## 1. 현재 상태

PLAN.md Step 1~5의 코드는 전부 작성돼 있습니다. **남은 것은 실제 환경 검증**입니다.

| 구성 요소 | 빌드 | 모의 플러그인 검증 | 실제 Paper 서버 |
|---|---|---|---|
| RESR-Plugin (`src/main`) | ✅ `./gradlew shadowJar` | ✅ Redis 브리지만 (아래 참고) | ❌ 한 번도 안 돌려봄 |
| `py/` | ✅ | ✅ | ❌ |
| `js/` (Node, Bun) | ✅ `tsc` | ✅ | ❌ |
| `go/` | ✅ `go vet`, `go build` | ✅ | ❌ |
| `kt/` | ✅ `./gradlew installDist` | ✅ | ❌ |
| `rs/` | ✅ `cargo build --release` | ✅ | ❌ |
| `c-pp/` | ❌ **CMake 빌드 미검증** | ⚠️ 대역 라이브러리로만 | ❌ |

"모의 플러그인 검증"은 `tools/mock_plugin.py`가 플러그인 역할로 `interact` 이벤트를 발행하고, 각 SDK의
`diamond_test` 예제가 클릭마다 `SEND_MESSAGE` 1건 + `GIVE_ITEM EMERALD x1` 1건을 돌려주는지, 비대상
블록(GOLD_BLOCK)을 무시하는지 확인한 것입니다. 즉 **`interact` → 두 액션 경로만** 자동 검증됐습니다.

### 플러그인: 검증된 부분과 안 된 부분

- 검증됨: 셰이딩/리로케이션된 jar의 `RedisBridge`를 일반 JVM에서 직접 띄워 Python SDK와 연결 →
  규칙 초기 로드, `RELOAD` 동기화, 규칙 매칭, 이벤트 발행, 액션 MessagePack 디코딩까지 동작.
- **미검증 (컴파일만 됨)**: Bukkit API를 만지는 전부.
  - `FilteredEventListener`: 5개 이벤트 핸들러 (실제 이벤트에서 `data` 값이 기대대로 나오는지)
  - `ActionExecutor`: MiniMessage 파싱, `BROADCAST_MESSAGE`, 액션바, 타이틀, 아이템 지급, 명령 실행
  - `plugin.yml` 로딩, `onEnable`/`onDisable`, Redis 불가 시 비활성화 경로
  - Paper의 플러그인 클래스로더 안에서 리로케이션된 netty/reactor/jackson이 정상 동작하는지

### C++: 왜 미검증인가

redis-plus-plus는 Ubuntu 24.04 패키지에 없고, 클라우드 세션에서는 GitHub의 해당 저장소 접근이 막혀
`FetchContent`가 실패했습니다. 대신 hiredis 위에 같은 API 표면(`Redis`, `Subscriber`, `publish`,
`sadd`, `subscribe`, `consume`, `TimeoutError`)만 흉내 낸 임시 헤더로 컴파일해 모의 검증을 통과시켰습니다
(그 대역 헤더는 저장소에 없습니다). 따라서 **확인이 필요한 것**:

- `c-pp/CMakeLists.txt`: `find_package(redis++)` 실패 시 `FetchContent` 경로, 타깃 이름
  (`redis++::redis++` / `redis++_static`), `msgpack-cxx` 타깃
- `c-pp/include/resr/client.hpp`의 실제 redis-plus-plus 호출: URI에 `?socket_timeout=200ms`를 붙이는
  방식, `redis://` → `tcp://` 치환, `publish(string, string_view)` 오버로드, `sadd(key, first, last)`

## 2. 다음에 할 일 (우선순위 순)

1. **인게임 스모크 테스트** — 문제가 나올 가능성이 가장 높은 곳.
   ```bash
   ./gradlew shadowJar                      # JDK 21
   # build/libs/RESR-Plugin.jar -> Paper 1.21.4 서버의 plugins/
   # Redis 실행, 서버 기동 후 로그에 "RESR bridge ready (server-id=lobby, rules=N)" 확인
   cd py && pip install -e .
   python examples/hello_loop.py            # 터미널 1: 채팅에 초록색 helloworld가 1초마다
   python examples/diamond_test.py          # 터미널 2: 다이아몬드 블록 우클릭 -> 메시지 + 에메랄드 1개
   ```
   PLAN.md Step 2의 합격 기준이 바로 이 "두 프로세스 동시 실행"입니다.
2. **나머지 이벤트/액션 인게임 확인**: `block_break`, `chat`, `join`, `quit` 이벤트와 `SEND_ACTIONBAR`,
   `SEND_TITLE`, `RUN_COMMAND`(CONSOLE/PLAYER 둘 다). 예제가 없으니 `py/`로 짧은 스크립트를 만들어 확인.
3. **C++ 실제 빌드**: `sudo apt install libhiredis-dev` 후
   `cmake -S c-pp -B c-pp/build && cmake --build c-pp/build -j && ./c-pp/build/diamond_test`.
   통과하면 `tools/bench.sh cpp`로 모의 검증.
4. **전체 회귀**: `pip install redis msgpack && tools/bench.sh` (전체 SDK 빌드 + 모의 검증 + 지연 측정).

## 3. 명세에 없지만 내린 결정 (바꾸려면 여기부터)

프로토콜/플러그인:
- **생략된 필터 = `*`**: `interact:DIAMOND_BLOCK`은 모든 클릭 액션에 일치 (`RuleIndex.kt`).
- **`interact`는 주 손만 발행**: Bukkit이 손마다 한 번씩 발생시켜 중복 지급되는 것을 막음.
  클릭 블록이 없으면 `block="AIR"`, 좌표는 플레이어 위치. 단, `ignoreCancelled = true` 때문에
  허공 클릭(`*_CLICK_AIR`)은 Bukkit이 기본 취소 상태로 발생시켜 **발행되지 않습니다**.
- **SDK 측 재필터링**: 플러그인은 누구의 규칙이든 맞으면 발행하므로 각 SDK가 자기 필터로 다시 거름.
- **60초 주기 규칙 재동기화**: 놓친 `RELOAD` 대비 (`ResrPlugin.kt`). 변경이 없으면 로그를 남기지 않음.
- **규칙은 스크립트 종료 후에도 Redis Set에 남음**: 여러 프로세스가 같은 규칙을 공유할 수 있어서
  `SREM`하지 않습니다. 구독자가 없어도 플러그인이 계속 발행한다는 뜻입니다.
- **콘솔 `RUN_COMMAND`와 `BROADCAST_MESSAGE`는 `uuid` 불필요**. 그 외 액션은 대상이 오프라인이면 조용히 무시.
- **리로케이션 범위 확대**: 명세는 `io.lettuce`, `org.msgpack`만 요구하지만 `com.fasterxml.jackson`,
  `io.netty`, `reactor`, `org.reactivestreams`도 `kr.zepick.resr.libs.*`로 옮겼습니다 (Paper 클래스로더가
  parent-first라 서버 내장 netty와 섞이는 것을 피하려고). Kotlin stdlib/reflect는 리로케이션하지 않았습니다.
  인게임에서 클래스 로딩 오류가 나면 `build.gradle.kts`의 `shadowJar` 블록을 먼저 보세요.
- `GIVE_ITEM`은 인벤토리에 안 들어가는 분량을 발밑에 드롭, `amount`는 1~2304로 제한.

Python SDK (`py/resr/__init__.py`):
- **액션은 fire-and-forget**: 발행 큐에 넣고 즉시 반환, 단일 소비자가 호출 순서대로 발행.
  발행 실패는 재시도 없이 버리고 `resr` 로거에 경고. 종료 시(`close()`, `atexit`) 최대 2초간 큐를 비움.
  `lobby.flush()`로 직접 대기 가능.
- **규칙 등록(`@lobby.on_*`)만은 동기 대기**: 데코레이터가 반환되면 `SADD` + `RELOAD`가 끝난 상태.
- Redis 끊김 시 1초 간격 재연결 + 규칙 재등록. `Server(...)` 생성 시 연결 불가면 `ConnectionError`.
- `async def` 핸들러도 허용 (백그라운드 루프에서 실행).
- `e.block`처럼 `data` 필드를 속성으로 접근 가능. `e.latency`는 **SDK 수신 시각 − `ts`**(ms, 소수 2자리).

다른 SDK:
- `go-redis`는 **v9.7.3으로 고정** — 최신 버전이 Go 1.26을 요구해서 명세의 Go 1.23+ 조건에 맞춘 것.
- Rust는 `StreamExt` 때문에 명세에 없는 `futures-util`을 추가.
- JS/Kotlin/Go/Rust/C++에 `broadcast` 헬퍼 추가 (명세 요구는 아니고 프로토콜 대칭용).
- C++은 코루틴 대신 고정 크기 워커 풀(기본 `max(4, 하드웨어 스레드)`)로 핸들러 실행.
- **다른 SDK에는 재연결 처리가 없습니다** (라이브러리 기본 동작에 의존). 재연결을 넣은 건 Python뿐.

## 4. 알려진 한계 / 함정

- **여러 프로세스가 같은 규칙을 등록하면 핸들러가 프로세스 수만큼 실행**됩니다 (Pub/Sub은 방송).
  `diamond_test`를 언어별로 동시에 띄우면 에메랄드가 그만큼 지급됩니다.
- **보안**: Redis에 쓸 수 있으면 누구나 콘솔 명령 실행 가능. 인증 없는 Redis를 외부에 노출하지 말 것.
- 단위 테스트와 CI가 없습니다. 회귀 확인 수단은 `tools/bench.sh`뿐입니다.
- `tools/mock_plugin.py`의 왕복 시간에는 측정기(Python) 오버헤드가 포함됩니다. 언어 간 상대 비교용.
  Kotlin의 p95가 큰 것은 JIT 워밍업입니다.
- 인게임 지연값은 서버와 스크립트가 다른 머신이면 시계 오차가 그대로 들어갑니다 (`ts`는 정수 ms).
- 벤치/테스트 후 `resr:rules:<id>`에 규칙이 남습니다. 깨끗이 하려면 `redis-cli del resr:rules:lobby`.

## 5. 로컬 환경 준비물

| 대상 | 필요 |
|---|---|
| 플러그인, `kt/` | JDK 21 (Gradle wrapper 8.14.3 포함, 루트와 `kt/`에 각각) |
| `py/`, `tools/` | Python 3.11+, `redis>=5.2`, `msgpack>=1.1` |
| `js/` | Node.js 20+ 또는 Bun |
| `go/` | Go 1.23+ |
| `rs/` | Rust (2021 edition) |
| `c-pp/` | CMake 3.20+, C++20 컴파일러, `libhiredis-dev`, GitHub 접근(의존성 자동 다운로드) |
| 공통 | Redis 서버, Paper 1.21.4 서버 |

클라우드 세션에서 Maven Central이 간헐적으로 429를 반환했습니다. Gradle 의존성 해석이 실패하면 재시도하면 됩니다.
