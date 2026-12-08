# FireWatch (Lab 9, Subject 3)

## Prerequisites
- Docker Engine or Docker Desktop with Compose v2 (`docker compose version`)
- 12 GB free RAM for the full stack (8 GB: see "Small machine"), 25 GB free disk, x86-64
- bash (Linux, macOS, WSL or Git Bash)
- Internet for the first image pull and dashboard build only
- Free ports on 127.0.0.1: 9870, 8088, 8080, 8501

## Run
```bash
bash scripts/init_env.sh      # once: random passwords into .env (never committed)
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml up -d --build --wait
bash scripts/run_pipeline.sh  # generate, load HDFS, Spark ELT, gold, MapReduce check
```
Q9, Q10 and Q19 outputs:
```bash
source scripts/env.sh
submit 04_kpis_q9.py; submit 05_plan_perf_q10.py; submit q19.py
```

## URLs
| Service | URL |
|---|---|
| Dashboard | http://localhost:8501 |
| NameNode | http://localhost:9870 |
| YARN | http://localhost:8088 |
| Spark master | http://localhost:8080 |

## Test logins (passwords are in `.env`)
| User | Role | Rows |
|---|---|---|
| governance | governance + analytics pages | all districts |
| analyst_jen | analytics | JEN-D1 |
| analyst_sil | analytics | SIL-D3 |

## Expected counts (seed 3, 1,000,000 clean rows)
- staged 1,005,000 = loaded 1,000,000 + rejected 5,000
- gold: kpi_cube 131,164; delay_hist 23,808; hour_month 57,918; parcel_year 9,600; map_grid 4,833; q19 24
- MapReduce: 24 of 24 districts equal; 102,133,564 centi-hectares in total
- raw file 120,366,935 bytes, sha256 `decf6760de5b80db112b1c5865094db5a46257cd9688d519e69457da58f548ea`
  (measured with numpy 1.26.4 and pandas 2.2.3; another version in the Spark image may change the bytes.
  If so, record your own values here. The reconciliation counts do not change.)

## Tests
```bash
set -a; source .env; set +a
python3 tests/test_rls.py http://localhost:8501   # needs: pip install requests
bash scripts/resilience_test.sh                    # Q7
```

## Small machine (8 GB free)
Stop what a step does not need, and say so in the report:
```bash
source scripts/env.sh
$DC stop spark-worker-2                     # one worker: use --total-executor-cores 2 in scripts/env.sh
$DC stop resourcemanager nodemanager        # during Spark jobs
$DC start resourcemanager nodemanager       # before the MapReduce step
```

## Stop
```bash
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml down      # keeps HDFS data
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml down -v   # deletes HDFS data and access log
```

## Layout
data/ (generator)  jobs/ (Spark)  mapreduce/  dashboard/  scripts/  tests/  docs/
