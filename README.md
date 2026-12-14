# WarehousePG / Greenplum Exporter

WarehousePG(WHPG) 7.x와 Greenplum 6.x를 위한 Prometheus exporter입니다.

> **원본 소스**
> 이 저장소는 [tangyibo/greenplum_exporter](https://github.com/tangyibo/greenplum_exporter)
> (commit [`5eb2898`](https://github.com/tangyibo/greenplum_exporter/commit/5eb2898), Gitee 미러: https://gitee.com/inrgihc/greenplum_exporter)를
> 기반으로 수정했습니다. 원본의 커밋 이력은 그대로 남아 있으며, 원작자 tangyibo 님께 감사드립니다.
> 원본 저장소의 `LICENSE` 파일에는 별도의 라이선스가 명시되어 있지 않아(`NOTHING!`) 그대로 두었습니다.
> 재배포 / 상용 사용 전에는 원작자의 라이선스 정책을 확인하세요.

원본 메트릭을 WHPG 7 에서 동작하도록 고치고, 운영에 필요한 메트릭(segment / coordinator 상태 집계, 세션·쿼리, 리소스 그룹 / 큐,
spill, 복제 지연, DB 별 통계, 테이블 상태 등)을 시스템 카탈로그와 `gp_toolkit` 뷰에서 **SQL 로 얻을 수 있는 것만** 추가했습니다.

## 1. 원본 대비 변경 사항

### WHPG 7 (PostgreSQL 12 기반) 지원

| 항목 | 원본 | 변경 |
|---|---|---|
| 버전 감지 | `Greenplum Database x.y.z` 문자열만 인식 | `Greenplum Database` / `WarehousePG` / `Cloudberry` 를 인식하고, 실패하면 `server_version_num` 으로 판단 (PG12 → 7, PG9.4 → 6, PG8.3 → 5). `-WHPG` 빌드는 edition 을 `WarehousePG` 로 표시 |
| 연결 수 (`connections`) | `pg_stat_activity.waiting` 사용 → **7.x 에서 오류** | 7.x 는 `wait_event_type` 으로 대기 판단 (`Lock`, `LWLock`, `BufferPin`, `ResourceGroup`, `ResourceQueue`), `backend_type = 'client backend'` 만 집계 |
| 테이블 skew | `pg_class.relstorage` 사용 → **7.x 에서 오류** (컬럼 삭제됨) | 7.x 전용 쿼리 분리 |
| 테이블 bloat | `gp_bloat_diag` (heap 만) | 7.x 는 `pg_stat_all_tables` 의 dead tuple 비율 (heap / AO / AOCO) |
| gpperfmon 기반 scraper (`system`, `queries`, `dynamic_memory`, `diskspace`) | `system_now` 등 조회 | gpperfmon 은 7.x 에서 제거되었으므로 7.x 에서는 건너뜀 (GP5/6 전용, 기본 비활성) |
| 버전 조회 SQL | 7.x 에서 `regexp_matches` 를 `COALESCE` 안에서 호출하면 오류 | 스칼라 서브쿼리로 변경 |

### 버그 수정

- 매 scrape 마다 DB 연결을 닫고 다시 만들던 문제 → 연결 풀을 유지하고, 끊어지면(coordinator failover 등) 다시 연결
- `bgwriter` 오류 시 label 개수가 맞지 않아 **panic** 나던 문제
- `users_total_count` 가 1 크게 나오던 문제 (count 시작값 1)
- 클라이언트별 연결 수에서 scan 오류가 나도 metric 을 보내던 문제
- cache hit / commit rate 에서 0 으로 나누기, NULL scan 오류
- `gp_disk_free` 의 hostname 앞뒤 공백 제거, 정수 나눗셈으로 소수점이 버려지던 문제
- standby 가 없을 때 오류로 처리되던 문제
- 다른 DB 접속 시 DSN 에서 `/postgres` 문자열을 단순 치환하던 문제 → URL / key=value 형식 모두 올바르게 처리
- lock 상세 metric 의 `query` label 길이 제한 (기본 512자, cardinality / 크기 보호)

### 그 외

- Go 1.22, `client_golang` 1.20, `kingpin/v2`, 표준 `log/slog` 로 의존성 갱신 (deprecated `prometheus/common/log` 제거)
- scraper 별 on/off 플래그 (`--[no-]collector.<name>`) 와 timeout (`--scrape.timeout`)
- scraper 별 성공 여부 / 소요 시간 metric, 클러스터 버전 정보 metric
- `/` 랜딩 페이지, `/healthz`
- systemd unit, 환경 파일, Prometheus scrape / alert rule 예시

## 2. 테스트 환경

| 항목 | 값 |
|---|---|
| DB | WarehousePG 7.6.2 (`PostgreSQL 12.12 (Greenplum Database 7.6.2-WHPG ...)`) |
| 구성 | coordinator + standby coordinator, segment host 2대 (primary 8 / mirror 8) |
| 리소스 관리 | `gp_resource_manager = group-v2` |

위 클러스터에서 모든 scraper(기본 비활성 포함 22개)가 오류 없이 동작하는 것을 확인했습니다.
GP6 / GP5 경로는 원본 쿼리와 GP6 시스템 뷰를 기준으로 작성했으며 실제 GP6 클러스터에서는 테스트하지 않았습니다.

## 3. 빌드

```bash
git clone https://github.com/edb-korea/whpg-exporter.git
cd whpg-exporter
make build          # bin/greenplum_exporter (정적 바이너리, CGO_ENABLED=0)
make test           # go vet + 단위 테스트
make package        # bin/dist/greenplum_exporter-<버전>.linux-amd64.tar.gz
```

Go 가 없으면 `sh docker-build.sh` 또는 `docker build -t whpg-exporter .` 를 사용합니다.

## 4. 실행

접속 정보는 환경 변수 `GPDB_DATA_SOURCE_URL` (또는 `WHPG_DATA_SOURCE_URL`) 로 지정합니다.
URL 형식과 key=value 형식을 모두 지원합니다.

```bash
# URL 형식
export GPDB_DATA_SOURCE_URL='postgres://gpadmin:<password>@<coordinator-host>:5432/postgres?sslmode=disable'
# coordinator 호스트에서 unix socket 사용
export GPDB_DATA_SOURCE_URL='host=/tmp port=5432 user=gpadmin dbname=postgres sslmode=disable'

./greenplum_exporter --web.listen-address=0.0.0.0:9297 --log.level=warn
curl http://127.0.0.1:9297/metrics
```

- 접속 계정은 **superuser (gpadmin 등)** 를 권장합니다. 일반 계정은 다른 세션의 쿼리 / `gp_toolkit` 일부 뷰 / `gp_dist_random` 조회가 제한되어
  일부 scraper 가 실패할 수 있으며, 이때 `greenplum_exporter_scraper_success{scraper="..."} 0` 으로 확인할 수 있습니다.
- coordinator HA(VIP) 구성이면 VIP 로 접속합니다. 연결이 끊어지면 다음 scrape 에서 다시 연결합니다.
- `database_size`, `table_health`, `table_skew` 는 **각 DB 에 짧게 접속**하므로 DSN 의 계정이 모든 DB 에 접속할 수 있어야 합니다(`pg_hba.conf`).
  제외할 DB 는 `--exclude-databases=db1,db2` 로 지정합니다.

### systemd

```bash
sudo install -m 755 bin/greenplum_exporter /usr/local/bin/
sudo install -d -m 750 -o gpadmin /etc/greenplum_exporter
sudo install -m 600 -o gpadmin deploy/greenplum_exporter.env /etc/greenplum_exporter/   # 접속 정보 수정
sudo install -m 644 deploy/greenplum_exporter.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now greenplum_exporter
```

Prometheus 설정과 alert rule 예시는 [`examples/`](examples/) 에 있습니다.

### 주요 옵션

| 옵션 | 기본값 | 설명 |
|---|---|---|
| `--web.listen-address` | `0.0.0.0:9297` | listen 주소 |
| `--web.telemetry-path` | `/metrics` | metric 경로 |
| `--scrape.timeout` | `30s` | scraper 하나의 timeout |
| `--[no-]collector.<name>` | 아래 표 | scraper on/off |
| `--collector.query_activity.long-running-seconds` | `120` | long running query 기준 |
| `--collector.table_health.limit` | `20` | DB 별로 보고할 최대 테이블 수 (`table_health`, `table_skew`) |
| `--collector.table_health.min-dead-ratio` | `10` | 보고할 dead tuple 비율 (%) 하한 |
| `--collector.table_skew.min-size-mb` | `1024` | `table_skew` 가 검사할 최소 테이블 크기 |
| `--collector.locks.query-length` | `512` | lock 상세 metric 의 query label 길이 제한 (0 = 제한 없음) |
| `--exclude-databases` | | DB 별 scraper 에서 제외할 DB (쉼표 구분) |
| `--disableDefaultMetrics` | `true` | Go / process metric 비활성 (`--no-disableDefaultMetrics` 로 활성) |
| `--log.level` / `--log.format` | `info` / `logfmt` | 로그 레벨 (`debug`,`info`,`warn`,`error`) / 형식 (`logfmt`,`json`) |

## 5. Scraper 목록

| Scraper | 기본 | 내용 | 출처 |
|---|:---:|---|---|
| `cluster_state` | on | 접속 가능 여부, 버전, coordinator / standby, uptime, standby 동기화 | 원본 |
| `segment` | on | segment 상태 / 역할 / 모드, segment·coordinator 개수 집계, segment host 여유 디스크 | 원본 + 추가 |
| `database_size` | on | DB 크기, DB 별 테이블 수, cache hit / commit 비율 | 원본 + 추가 |
| `locks` | on | 세션별 lock 상세, mode 별 lock 수 | 원본 + 추가 |
| `connections` | on | 전체 / idle / active / running / waiting 연결 수 | 원본 |
| `max_connections` | on | 최대 연결 수 | 원본 |
| `connections_detail` | on | 사용자별 / 클라이언트 주소별 연결 수 | 원본 |
| `query_activity` | on | 상태별 세션 수, blocked / wait / long running 쿼리, DB·사용자별 최장 쿼리 | 추가 |
| `resource_group` | on | 리소스 그룹 설정, 실행 / 대기 쿼리, 호스트별 CPU / 메모리 사용량 (`gp_resource_manager` 가 group 일 때) | 추가 |
| `resource_queue` | on | 리소스 큐 한도 / 사용량 / 대기 (`gp_resource_manager=queue` 일 때) | 추가 |
| `spill` | on | DB 별 / segment 별 spill(workfile) 파일 수 / 크기 | 추가 |
| `replication` | on | primary→mirror, coordinator→standby WAL 복제 상태와 지연 | 추가 |
| `database_stats` | on | DB 별 `pg_stat_database` 카운터, 전체 트랜잭션 수, XID age | 추가 |
| `data_skew` | on | segment 간 카탈로그(`pg_class`) 객체 수 변동계수 | 추가 |
| `users` | off | DB 사용자 목록 / 수 | 원본 |
| `bgwriter` | off | `pg_stat_bgwriter` (coordinator) | 원본 |
| `table_health` | off | DB 별 dead tuple 상위 테이블, 통계 없는 테이블 수 (각 DB 접속) | 추가 |
| `table_skew` | off | segment 별 크기 기준 skew 테이블 (각 DB 접속, 무거움) | 원본 (7.x 수정) |
| `system`, `gpperfmon_queries`, `dynamic_memory`, `diskspace` | off | gpperfmon 기반 (GP5/6 전용, gpperfmon DB 에 접속해야 함) | 원본 |

## 6. 메트릭

메트릭 이름은 원본 Grafana 대시보드와의 호환을 위해 `greenplum_` prefix 를 그대로 사용합니다.

### 6-1. 원본 메트릭 (WHPG 7 대응 / 버그 수정)

| 메트릭 | 타입 | 레이블 | 설명 |
|---|---|---|---|
| `greenplum_up` | gauge | | coordinator 접속 가능(1) / 불가(0) |
| `greenplum_cluster_state` | gauge | version, master, standby | 모든 segment 응답(1) |
| `greenplum_cluster_uptime` | gauge | | coordinator 기동 후 경과 시간(초) |
| `greenplum_cluster_sync` | gauge | | coordinator 의 streaming 복제 연결 수 (1 = standby 동기화 중) |
| `greenplum_cluster_config_last_load_time_seconds` | gauge | | 마지막 설정 reload 시각 |
| `greenplum_cluster_max_connections` | gauge | | `max_connections - superuser_reserved_connections` |
| `greenplum_cluster_total_connections` / `idle_` / `active_` / `running_` / `waiting_connections` | gauge | | 연결 수 |
| `greenplum_cluster_{total,idle,active}_connections_per_user` | gauge | usename | 사용자별 연결 수 |
| `greenplum_cluster_{total,idle,active}_connections_per_client` | gauge | client | 클라이언트 주소별 연결 수 (unix socket = `local`) |
| `greenplum_cluster_total_online_user_count` / `total_client_count` | gauge | | 접속 중인 사용자 / 클라이언트 주소 수 |
| `greenplum_node_segment_status` | gauge | hostname, address, dbid, content, preferred_role, port, data_dir | 1 = up, 0 = down |
| `greenplum_node_segment_role` | gauge | (위와 같음) | 1 = primary, 2 = mirror |
| `greenplum_node_segment_mode` | gauge | (위와 같음) | 1 = synced, 2 = resyncing, 3 = change tracking, 4 = not synced |
| `greenplum_node_segment_disk_free_gb_size` | gauge | hostname | segment host 의 여유 디스크(GB, `gp_toolkit.gp_disk_free`) |
| `greenplum_node_database_name_mb_size` | gauge | dbname | DB 크기(MB) |
| `greenplum_node_database_table_total_count` | gauge | dbname | DB 의 테이블 / 뷰 수 |
| `greenplum_server_database_hit_cache_percent_rate` | gauge | | buffer cache hit 비율(%) |
| `greenplum_server_database_transition_commit_percent_rate` | gauge | | commit 비율(%) |
| `greenplum_server_locks_table_detail` | gauge | pid, datname, usename, locktype, mode, application_name, state, lock_satus, query | 세션별 lock (값 = 트랜잭션 / 쿼리 시작 시각) |
| `greenplum_server_users_name_list` / `users_total_count` | gauge | username | DB 사용자 |
| `greenplum_server_bgwriter_*` | counter | | `pg_stat_bgwriter` |
| `greenplum_server_database_table_bloat_list` | gauge | dbname, schema, table, relpages, exppages | (GP6) `gp_bloat_diag` 1 = moderate, 2 = significant |
| `greenplum_server_database_table_skew_list` | gauge | dbname, schema, table, size | max / avg segment 크기 비율 (1.5 초과) |
| `greenplum_exporter_total_scraped` / `total_error` / `scrape_duration_second` | | | exporter 자체 |

### 6-2. 추가 메트릭

| 메트릭 | 타입 | 레이블 | 설명 |
|---|---|---|---|
| `greenplum_cluster_version_info` | gauge | edition, version, major, server_version | 클러스터 버전 정보 (항상 1) |
| `greenplum_cluster_segment_count` | gauge | role(primary/mirror), status(up/down) | segment 수 |
| `greenplum_cluster_segment_not_in_sync_count` | gauge | role | 동기화되지 않은 segment 수 |
| `greenplum_cluster_segment_promoted_mirror_count` | gauge | | primary 로 승격된 mirror 수 (preferred role 아님) |
| `greenplum_cluster_coordinator_count` | gauge | role(primary/standby), status | coordinator / standby 수 |
| `greenplum_cluster_standby_not_in_sync_count` | gauge | | 동기화되지 않은 standby 수 |
| `greenplum_cluster_coordinator_failed_over` | gauge | | standby 호스트에서 coordinator 가 실행 중이면 1 |
| `greenplum_node_database_size_bytes` | gauge | dbname | DB 크기(byte) |
| `greenplum_cluster_sessions` | gauge | state(active, idle, idle_in_transaction, idle_in_transaction_aborted, fastpath_function_call, disabled) | 상태별 세션 수 |
| `greenplum_cluster_queries_blocked` | gauge | | lock 대기 중인 active 쿼리 수 |
| `greenplum_cluster_queries_in_wait` | gauge | | wait event 가 있는 active 쿼리 수 |
| `greenplum_cluster_queries_long_running` | gauge | threshold_seconds | 기준 시간(기본 120초) 이상 실행 중인 쿼리 수 |
| `greenplum_cluster_queries_waiting` | gauge | wait_event_type | wait_event_type 별 대기 쿼리 수 (GP6 는 waiting_reason) |
| `greenplum_cluster_idle_in_transaction_max_seconds` | gauge | | 가장 오래된 idle in transaction 의 트랜잭션 경과 시간 |
| `greenplum_query_max_duration_seconds` | gauge | datname, usename | DB·사용자별 최장 실행 쿼리 시간 |
| `greenplum_resgroup_concurrency` | gauge | groupname | 설정 동시성 |
| `greenplum_resgroup_cpu_max_percent` | gauge | groupname | CPU 한도 (GP6 `cpu_rate_limit`) |
| `greenplum_resgroup_memory_quota_mb` | gauge | groupname | 메모리 quota (7.x, -1 = 미설정) |
| `greenplum_resgroup_running_queries` / `queued_queries` | gauge | groupname | 실행 / 대기 중 쿼리 수 |
| `greenplum_resgroup_queued_total` / `executed_total` | counter | groupname | 누적 대기 / 실행 쿼리 수 |
| `greenplum_resgroup_queue_seconds_total` | counter | groupname | 누적 대기 시간 |
| `greenplum_resgroup_host_cpu_usage_percent` | gauge | hostname, groupname | 호스트별 CPU 사용률 |
| `greenplum_resgroup_host_memory_usage_mb` | gauge | hostname, groupname | 호스트별 메모리 사용량(MB) |
| `greenplum_resqueue_{active_statements_limit, active_statements, cost_limit, cost_value, memory_limit_bytes, memory_used_bytes, waiters, holders}` | gauge | queue | 리소스 큐 (`gp_toolkit.gp_resqueue_status`) |
| `greenplum_spill_files` / `greenplum_spill_bytes` | gauge | dbname | DB 별 사용 중인 spill 파일 수 / 크기 |
| `greenplum_spill_segment_files` / `greenplum_spill_segment_bytes` | gauge | content, hostname | primary segment 별 spill 파일 수 / 크기 |
| `greenplum_replication_state` | gauge | content, primary_host, mirror_host, state, sync_state, sync_error | WAL sender 상태 (content -1 = coordinator→standby, 항상 1) |
| `greenplum_replication_streaming` | gauge | content, primary_host, mirror_host | streaming + sync + 오류 없음이면 1 |
| `greenplum_replication_replay_lag_bytes` / `flush_lag_bytes` | gauge | content, primary_host, mirror_host | 전송했으나 replay / flush 되지 않은 WAL 크기 |
| `greenplum_replication_{write,flush,replay}_lag_seconds` | gauge | content, primary_host, mirror_host | 복제 지연 시간 (7.x) |
| `greenplum_cluster_transactions_total` | counter | | 모든 DB 의 commit + rollback 수 |
| `greenplum_database_numbackends` | gauge | dbname | DB 별 접속 수 |
| `greenplum_database_{xact_commit, xact_rollback, blks_read, blks_hit, tup_returned, tup_fetched, tup_inserted, tup_updated, tup_deleted, conflicts, temp_files, temp_bytes, deadlocks}_total` | counter | dbname | `pg_stat_database` (coordinator) |
| `greenplum_database_xid_age` | gauge | dbname | `age(datfrozenxid)` (coordinator 와 모든 segment 중 최대) — wraparound 감시 |
| `greenplum_cluster_data_skew_cv` | gauge | | segment 별 `pg_class` 행 수의 변동계수 (접속한 DB 기준) |
| `greenplum_table_dead_tuple_ratio_percent` / `dead_tuples` / `live_tuples` | gauge | dbname, schema, table | dead tuple 비율 상위 테이블 (7.x, `table_health`) |
| `greenplum_database_user_tables` / `tables_without_statistics` / `dead_tuples` | gauge | dbname | 사용자 테이블 수 / ANALYZE 된 적 없는 테이블 수 / dead tuple 합계 (7.x, `table_health`) |
| `greenplum_table_skewed_table_size_bytes` | gauge | dbname, schema, table | skew 테이블의 전체 크기 (`table_skew`) |
| `greenplum_server_locks_count` | gauge | mode, granted | mode 별 lock 수 |
| `greenplum_exporter_scraper_success` / `scraper_duration_seconds` | gauge | scraper | scraper 별 성공 여부 / 소요 시간 |

### 6-3. 포함하지 않은 항목

| 항목 | 이유 / 대안 |
|---|---|
| 호스트 CPU / 메모리 / 디스크 / 네트워크 / 프로세스 | SQL 로 얻을 수 없는 OS 메트릭입니다. 각 호스트에 [node_exporter](https://github.com/prometheus/node_exporter) 를 함께 사용하세요. 리소스 그룹 단위 CPU / 메모리는 `greenplum_resgroup_host_*` 로 제공합니다. |
| DB 로그 (`gpdb-*.csv`) | 메트릭이 아니라 로그입니다 (Loki / OpenTelemetry 등 사용). |

## 7. Grafana

[`grafana/greenplum_dashboard.json`](grafana/greenplum_dashboard.json) 은 이 exporter 의 메트릭 기준으로 새로 만든 대시보드입니다
(Grafana 10 이상, `timeseries` / `stat` / `table` / `bargauge` 패널).
원본 대시보드(Grafana 7 형식, [ID 13822](https://grafana.com/grafana/dashboards/13822))를 대체하며, 원본 패널의 내용도 모두 포함합니다.

**가져오기:** Grafana → Dashboards → New → Import 에서 JSON 파일을 올립니다. 데이터 소스는 대시보드 상단의 `Data source` 변수에서 고릅니다.

| 변수 | 내용 |
|---|---|
| `datasource` | Prometheus 데이터 소스 |
| `instance` | exporter 인스턴스 (= 클러스터). 하나만 선택 |
| `dbname` | DB 별 패널의 대상 DB (여러 개 / All) |

| Row | 패널 | 필요한 scraper |
|---|---|---|
| 클러스터 개요 | 접속 상태, 버전, uptime, segment down / 동기화 안 됨 / 승격된 mirror, standby 복제, coordinator failover, 연결 사용률, active 세션, lock 대기 / 장시간 쿼리, DB 전체 크기, 최대 XID age | 기본 |
| Segment · 복제 | segment 상태 표, segment host 여유 디스크, 복제 지연(bytes / 초), 복제 상태 표, segment 수 추이 | 기본 |
| 세션 · 쿼리 | 상태별 세션, 연결 수 vs 최대, 대기 · 장시간 쿼리, wait_event_type 별 대기, 최장 실행 쿼리, idle in transaction, 사용자 · 클라이언트별 연결 | 기본 |
| 리소스 그룹 | 그룹별 실행 / 대기 / 초당 실행 쿼리, CPU, 메모리, 평균 큐 대기 시간, 호스트별 CPU, 설정 표 | 기본 (`gp_resource_manager=group`) |
| 리소스 큐 *(접힘)* | 큐별 active statement / 대기 / 메모리 | 기본 (`gp_resource_manager=queue`) |
| 데이터베이스 | DB 크기 / 추이, TPS, rollback · cache hit 비율, 행 변경, temp 쓰기, deadlock, XID age, 테이블 수, spill | 기본 |
| 테이블 상태 *(접힘)* | dead tuple 상위 테이블, ANALYZE 안 된 테이블 수, skew 테이블, GP6 bloat | `table_health`, `table_skew` |
| Lock *(접힘)* | mode 별 lock 수, 세션별 lock 상세 | 기본 |
| Coordinator · bgwriter *(접힘)* | checkpoint, buffer 쓰기, cache hit / commit 비율 | `bgwriter` |
| Exporter *(접힘)* | scraper 별 성공 / 소요 시간, scrape 소요 시간 / 오류 | 기본 |

- 상태 색은 정상(초록) / 주의(주황) / 이상(빨강) 으로만 쓰고, 항상 `UP`, `Synced` 같은 글자와 함께 표시합니다.
- 기본 비활성 scraper 의 패널은 해당 scraper 를 켜야 값이 나옵니다. 대기 쿼리, spill, lock 처럼 해당 상황이 없을 때는 "No data" 가 정상입니다.
- 여유 디스크(50 / 100GB), XID age(5억 / 15억) 기준선은 환경에 맞게 패널에서 수정하세요.

예시 PromQL:

```promql
# segment down 수
sum(greenplum_cluster_segment_count{status="down"})
# 복제 지연이 가장 큰 segment
topk(5, greenplum_replication_replay_lag_bytes)
# 리소스 그룹별 초당 실행 쿼리 수
rate(greenplum_resgroup_executed_total[5m])
# DB 별 초당 트랜잭션
sum by (dbname) (rate(greenplum_database_xact_commit_total[5m]) + rate(greenplum_database_xact_rollback_total[5m]))
```

## 8. 주의 사항

- `greenplum_server_locks_table_detail` 와 `*_per_client` 는 세션 / 클라이언트마다 series 가 생겨 cardinality 가 커질 수 있습니다.
  필요 없으면 `--no-collector.locks`, `--no-collector.connections_detail` 로 끕니다.
- `table_health`, `table_skew` 는 모든 DB 에 접속하고 카탈로그를 스캔합니다. DB / 테이블이 많으면 scrape interval 을 늘리거나
  별도 job (예: 5분 간격) 으로 분리하세요.
- `pg_stat_database`, `pg_stat_bgwriter`, lock 관련 메트릭은 coordinator 기준 값입니다.
- `greenplum_cluster_data_skew_cv` 는 segment 별 `pg_class` 수의 변동계수로, 테이블 데이터 skew 가 아니라 segment 간 객체 수 불일치를 나타냅니다.
  테이블 데이터 skew 는 `table_skew` scraper 를 사용하세요.
