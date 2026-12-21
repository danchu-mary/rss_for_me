# FeedHub — Antigravity 구현 지시서 (Core & GitHub-to-Wispbyte Pipeline)

## 1. 목표 및 작업 범위
RSS, YouTube, Reddit, X(커스텀 브리지)를 수집·정규화·동기화하고, 로컬에서 필터링·보관하는 개인 피드 허브(FeedHub)의 **코어 백엔드와 클라이언트 코어**를 구현한다.

- **이번 범위 포함:**
  - Part A: `collector-worker` (Wispbyte 배포용 Python 수집·정규화·동기화 API 서버)
  - Part B: `feedhub-desktop` (리눅스 네이티브 앱용 Rust 코어: 로컬 SQLite, 증분 Sync, Filter Engine, 검증용 CLI)
  - GitHub 레포 경유 및 Wispbyte "시작 시 자동 업데이트" 환경 대응
- **이번 범위 제외:**
  - GUI/UI 구현 코드(GTK4/libadwaita 화면, 테마, 위젯 배치 등)는 작성하지 않는다.
  - 단, 추후 UI 레이어가 바로 붙을 수 있도록 `feedhub-desktop`의 모듈/함수 공개 인터페이스(API)를 깔끔하게 분리한다.

---

## 2. 인프라 제약 및 배포 원칙 (Wispbyte Free + GitHub)
- **하드웨어 제약:** RAM 512MB, 디스크 1GB, 14일 주기 패널 접속 유지, **SFTP 미지원**.
- **배포 방식:** Antigravity에서 GitHub로 `push` → Wispbyte GitHub Integration 연결 및 **시작 시 자동 업데이트(Auto-update on start)** 사용(비공개 레포는 PAT/토큰 사용).
- **디스크/메모리 보호:**
  - 이미지·영상·오디오 파일은 절대 서버 디스크에 저장하지 않고 `media_url`만 기록한다.
  - 오래된 아이템(기본 `RETENTION_DAYS=60`)은 자동 삭제 후 주기적으로 `VACUUM`을 수행한다.
  - 서버 내부에 RSSHub/헤드리스 브라우저/로컬 LLM 추론을 함께 띄우지 않는다.
- **재시작 안전성:**
  - DB 경로(`DB_PATH`), 데이터 디렉터리(`DATA_DIR`), 호스트(`HOST`), 포트(`PORT`), 인증 토큰(`API_TOKEN`)을 모두 환경변수로 제어한다.
  - 서버 시작 시 테이블 생성 및 마이그레이션이 **멱등(idempotent)** 하게 동작해야 한다.

---

## 3. 레포지토리 디렉터리 구조
```text
feedhub/
├── .gitignore
├── collector-worker/
│   ├── .gitignore
│   ├── .env.example
│   ├── requirements.txt
│   ├── start.sh
│   └── src/
│       ├── config.py
│       ├── db.py
│       ├── normalizer.py
│       ├── main.py
│       └── adapters/
│           ├── __init__.py
│           ├── base.py
│           ├── rss.py
│           ├── youtube.py
│           ├── reddit.py
│           └── x_bridge.py
└── feedhub-desktop/
    ├── Cargo.toml
    └── src/
        ├── main.rs
        ├── models.rs
        ├── db.rs
        ├── sync.rs
        └── filter_engine.rs
```

### 필수 `.gitignore` 규칙
- `.env`, `*.db`, `*.db-wal`, `*.db-shm`, `__pycache__/`, `*.pyc`, `target/`, `data/`는 커밋하지 않는다.

---

## 4. Part A — `collector-worker` 상세 명세 (Python 3.11+)

### 의존성 (`requirements.txt`)
- `fastapi`, `uvicorn[standard]`, `httpx`, `feedparser`, `python-dotenv` (필요 시 최소한의 HTML 정제 라이브러리만 추가)

### 환경변수 (`.env.example`)
```env
API_TOKEN=change-me
DATA_DIR=/home/container/data
DB_PATH=/home/container/data/server.db
HOST=0.0.0.0
PORT=8080
RETENTION_DAYS=60
DEFAULT_POLL_INTERVAL_SEC=900
REDDIT_USER_AGENT=linux:feedhub-collector:0.1 (by /u/your_handle)
X_BRIDGE_URL=
```

### SQLite 스키마 (`server.db`)
- `sources`:
  - `id INTEGER PRIMARY KEY AUTOINCREMENT`
  - `type TEXT NOT NULL` (`'rss' | 'youtube' | 'reddit' | 'x_bridge'`)
  - `name TEXT NOT NULL`
  - `url TEXT NOT NULL UNIQUE`
  - `etag TEXT`, `last_modified TEXT`
  - `poll_interval_sec INTEGER DEFAULT 900`
  - `last_polled_at INTEGER`, `error_count INTEGER DEFAULT 0`, `last_error TEXT`
  - `enabled INTEGER DEFAULT 1`
- `items`:
  - `id INTEGER PRIMARY KEY AUTOINCREMENT`
  - `source_id INTEGER NOT NULL REFERENCES sources(id)`
  - `guid_hash TEXT NOT NULL UNIQUE` (`SHA256(platform + ":" + canonical_url)`)
  - `canonical_url TEXT NOT NULL`
  - `title TEXT NOT NULL`, `author TEXT`, `summary TEXT`, `media_url TEXT`
  - `published_at INTEGER NOT NULL`, `fetched_at INTEGER NOT NULL`
  - `meta_json TEXT`
- 인덱스: `CREATE INDEX IF NOT EXISTS idx_items_fetched ON items(fetched_at);`

### REST API 명세 (전 엔드포인트 `Authorization: Bearer <API_TOKEN>` 필수)
- `GET /health` → `status`, `db_size_mb`, `last_polled_at`, `source_error_count`, `total_items`, `retention_days`
- `GET /sync/items?since=<fetched_at>&limit=200` → `items`, `next_cursor`, `has_more`
- `GET /sources` → 소스 목록 및 에러/폴링 상태
- `POST /sources` → `type`, `name`, `url`, `poll_interval_sec` 등록
- `PATCH /sources/{id}` → `enabled`, `poll_interval_sec` 수정

### 어댑터 요구사항
- `base.py`: 비동기 수집 인터페이스 및 공통 정규화 반환 모델 정의.
- `rss.py`: RSS / Atom / JSON Feed 파싱, `ETag` / `If-Modified-Since` 조건부 요청 지원.
- `youtube.py`: 채널/재생목록 Atom 피드(`feeds/videos.xml`) 파싱, `meta_json`에 `video_id` 및 썸네일 URL 기록.
- `reddit.py`: `.rss` 기반 수집, `REDDIT_USER_AGENT` 필수 전송, 429/5xx 시 지수 백오프 및 `error_count` 갱신.
- `x_bridge.py`: `X_BRIDGE_URL`이 비어 있으면 즉시 스킵; 설정 시 브리지 피드 수집.
- **장애 격리:** 한 소스의 예외/타임아웃/차단이 전체 스케줄러 루프나 다른 소스 수집을 중단시키지 않도록 한다.

### 시작 스크립트 (`start.sh`)
- `DATA_DIR` 디렉터리 생성 보장 후 `uvicorn` 실행(`--host "$HOST" --port "$PORT"`).
- 재시작 시 `pip install` 실패로 부팅이 꼬이지 않도록 처리하거나 주석으로 분리 안내를 남긴다.

---

## 5. Part B — `feedhub-desktop` 상세 명세 (Rust Core, UI 제외)

### 로컬 SQLite 스키마 (`local.db`)
- `items`: 서버 `items`와 동일한 필드 미러링 (`guid_hash` 기준 upsert).
- `item_states`: `guid_hash TEXT PRIMARY KEY`, `is_read INTEGER DEFAULT 0`, `is_starred INTEGER DEFAULT 0`, `read_later INTEGER DEFAULT 0`, `note TEXT`, `updated_at INTEGER`.
- `filter_rules`: `id INTEGER PRIMARY KEY AUTOINCREMENT`, `name TEXT NOT NULL`, `action TEXT NOT NULL` (`'include' | 'exclude' | 'tag' | 'boost'`), `pattern TEXT NOT NULL`, `target_scope TEXT DEFAULT 'all'` (`'all' | 'title' | 'author' | 'source'`), `tag_name TEXT`, `enabled INTEGER DEFAULT 1`.
- `sync_state`: `key TEXT PRIMARY KEY`, `value TEXT NOT NULL` (예: `last_since_cursor`).

### 모듈 책임
- `models.rs`: `Source`, `FeedItem`, `ItemState`, `FilterRule`, `HealthResponse`, `SyncResponse` 구조체 및 직렬화.
- `db.rs`: SQLite 초기화/마이그레이션, `items` upsert, 상태 토글(`read`, `star`, `later`), 규칙 CRUD, 쿼리 헬퍼.
- `sync.rs`: `Bearer` 토큰으로 `/health`, `/sources`, `/sync/items?since=...&limit=...` 호출 및 페이지네이션 루프 처리.
- `filter_engine.rs`: 키워드/정규식 매칭, `exclude`(숨김/뮤트), `include`, `tag`, `boost`(점수 계산) 평가 및 결과 반환.
- `main.rs`: UI 없이 동작 검증을 위한 CLI 서브커맨드 제공:
  - `health`
  - `sources`
  - `sync`
  - `list [--unread] [--platform <type>] [--limit <n>]`
  - `stats`
  - `rule add|list|toggle`

---

## 6. 구현 및 검증 순서 (Antigravity 실행 지시)
1. 루트/하위 `.gitignore`, `collector-worker/.env.example`, `requirements.txt`, `start.sh` 생성.
2. `collector-worker/src/` 구현 (`config.py`, `db.py`, `normalizer.py`, `adapters/*`, `main.py`).
3. 로컬에서 FastAPI 기동 후 `/health`, `POST /sources`, `GET /sync/items` 동작 및 중복 `guid_hash` 방지 확인.
4. `feedhub-desktop/` Rust 코어 구현 및 `cargo check` / `cargo test` 통과 확인.
5. 마지막에 GitHub 푸시 전 점검 체크리스트(시크릿/DB 미포함 여부, `X_BRIDGE_URL` 빈 값 안전 동작, Wispbyte 환경변수 매핑)를 출력한다.
