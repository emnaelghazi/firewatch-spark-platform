---
title: "FireWatch: Forest Fire Detections and Burned Areas"
subtitle: "Manouba School of Engineering, Big Data and Cloud Computing, Lab 9, Subject 3"
---
# 1. Cover block

| Item               | To fill in                                                                            |
| ------------------ | ------------------------------------------------------------------------------------- |
| Team members       | Emna Saada , Emna El Ghazi                                                            |
| Subject            | #3, FireWatch: Forest Fire Detections and Burned Areas (ecology, geomatics)           |
| Group / date       | Geomatics, 05/12/2026                                                                 |
| Dashboard tool     | Custom web application: FastAPI + Apache ECharts, container based on python:3.11-slim |
| Computer (OS, RAM) | [x86-64 laptops, 16 GB RAM, Windows with WSL2.                                        |

# 2. Part A: Platform design

## 2.1 Problem statement

A forest service receives fire detections from satellites, watch towers and citizens, and completes each one with a field report. Before summer it must decide where prevention and response effort go. The platform answers: how many events and how many hectares, where and when; how long intervention takes; how much detection relies on satellites; whether the data can be trusted. A forest district may only see its own parcels, and exact ignition coordinates are restricted.

## 2.2 Q1: the 5 Vs

| V        | FireWatch                                                                                                                                                                            |
| -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Volume   | 100,000 events per year on average (10 years, 2016 to 2025) x 119.8 B per CSV line = about 0.012 GB per year; 0.120 GB for 1,005,000 lines                                           |
| Velocity | In operation: detections arrive during the day with a summer peak, field reports hours later. In this lab: one batch load                                                            |
| Variety  | Event file (CSV, structured); dimension files (CSV, structured); generation manifest (JSON, semi-structured); optional NASA FIRMS hotspots (CSV, structured). No unstructured source |
| Veracity | Real-world risks: duplicate reports, missing fields, wrong coordinates, clock errors. Injected: 5,000 dirty lines in 10 rules (section 5.3)                                          |
| Value    | Three decisions below                                                                                                                                                                |

Decisions supported: (1) which districts get an extra tower or a pre-positioned team before June; (2) which governorates and vegetation types get fuel-break and clearing budget; (3) which weeks and hours need reinforced watch.

The volume is small for HDFS and Spark. The lab demonstrates the method; a single machine with a columnar database could process this size. One million fire events is also far above real fire counts for these areas: the data is a synthetic load and supports no conclusion about real forests.

## 2.3 Data source statement

| Item                        | Value                                                                                                                                                                                                                                            |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Real rows in the fact table | 0                                                                                                                                                                                                                                                |
| Generated rows              | 1,000,000 valid + 5,000 dirty                                                                                                                                                                                                                    |
| Personal data               | None. No names, phone numbers or reporter identity. "citizen" is a category only                                                                                                                                                                 |
| Optional calibration source | NASA FIRMS active fire data, [https://firms.modaps.eosdis.nasa.gov/download/](https://firms.modaps.eosdis.nasa.gov/download/) and country summaries [https://firms.modaps.eosdis.nasa.gov/country/](https://firms.modaps.eosdis.nasa.gov/country/) |
| Terms                       | NASA open data policy; FIRMS asks users to acknowledge it: [https://www.earthdata.nasa.gov/data/tools/firms](https://www.earthdata.nasa.gov/data/tools/firms)                                                                                     |
| Access date                 | Pages consulted 2026-12-05.                                                                                                                                                                                                                      |
| Use                         | Optional. Calibrates the June to September month shares and the fire radiative power (FRP) values. Rows are not copied into the fact table                                                                                                       |
|                             |                                                                                                                                                                                                                                                  |

A FIRMS hotspot is a thermal anomaly seen at a satellite overpass, not a confirmed fire, so it cannot be used as a fire event, and its hours reflect overpass times rather than ignition times.

## 2.4 Q2: five-stage pipeline

```mermaid
flowchart LR
  subgraph net["Docker network: hadoop-net"]
    G["Ingest<br/>generate.py in spark-driver<br/>hdfs dfs -put"] --> R[("Store: HDFS raw<br/>namenode, datanode1, datanode2")]
    R --> S["Process: Spark<br/>master + 2 workers<br/>01 ELT, 02 curated, 03 gold"]
    S --> C[("clean, curated,<br/>restricted, rejects")]
    S --> A[("gold, quality")]
    C --> M["Cross-check: MapReduce on YARN<br/>resourcemanager, nodemanager"]
    M --> A
    A --> API["Serve: FastAPI<br/>login, roles, row filter"]
  end
  API --> U1["Visualise: analytics role<br/>district scope"]
  API --> U2["Visualise: governance role<br/>quality, resources, cost, access"]
```

| Stage     | Open source here                         | AWS                                                   | Azure                                  |
| --------- | ---------------------------------------- | ----------------------------------------------------- | -------------------------------------- |
| Ingest    | Python generator, `hdfs dfs -put`      | AWS DataSync / Lambda to S3                           | Azure Data Factory                     |
| Store     | HDFS 3.2.1                               | Amazon S3                                             | ADLS Gen2                              |
| Process   | Spark 3.5.3 standalone; Hadoop MapReduce | EMR Serverless                                        | Azure Databricks jobs                  |
| Serve     | FastAPI reading gold over WebHDFS        | App on ECS Fargate behind a load balancer, reading S3 | Azure Container Apps reading ADLS Gen2 |
| Visualise | ECharts in the browser                   | Same app, or AWS Quick Sight                          | Same app, or Power BI                  |

**Service and deployment model for a real forest service.** PaaS with serverless batch jobs, in a hybrid deployment: exact ignition points stay on the service's own premises, protected-grid data and aggregates go to a public cloud. Reason: the load is seasonal and the team is small, while the restricted column is easier to control if it never leaves. Elasticity helps in the nightly Spark job from June to September.

## 2.5 Data life cycle

| Stage           | Input             | Output                                                  | Tool             | Format          | Consumer                   |
| --------------- | ----------------- | ------------------------------------------------------- | ---------------- | --------------- | -------------------------- |
| Generate        | seed, parameters  | events, dimensions, manifest                            | Python, NumPy    | CSV, JSON       | loader                     |
| Load            | local files       | `/firewatch/raw`                                      | HDFS shell       | CSV as received | ELT job                    |
| Clean           | raw               | `clean/`, `restricted/`, `rejects/`, `quality/` | Spark            | Parquet         | curated job, data engineer |
| Conform         | clean, dimensions | `curated/` star schema                                | Spark            | Parquet         | gold job, Q9, Q19          |
| Aggregate       | curated           | `gold/`                                               | Spark            | Parquet         | dashboard                  |
| Cross-check     | curated keys      | `mr/`, `quality/mr_check`                           | MapReduce, Spark | text, Parquet   | governance page            |
| Serve           | gold, quality     | JSON aggregates                                         | FastAPI          | JSON over HTTP  | two roles                  |
| Retain / delete | all zones         | backup of raw and access log                            | scripts          | files           | data engineer              |

## 2.6 Design choices and alternatives

| Choice                      | Alternative rejected                           | Justification a grader can challenge                                                                                                                                                                                                                             |
| --------------------------- | ---------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| HDFS                        | local volume, object store                     | Required by the sheet; gives block replication that Q7 can demonstrate                                                                                                                                                                                           |
| Spark batch ELT             | pandas on one machine                          | Same code scales out; pandas would in fact handle today's 120 MB                                                                                                                                                                                                 |
| Parquet for clean and later | CSV                                            | Typed and columnar: 120.4 MB CSV became 32.2 MB clean (reference run)                                                                                                                                                                                            |
| ELT, raw kept               | transform before load                          | A changed cleaning rule can be replayed on the original lines                                                                                                                                                                                                    |
| Curated star schema + gold  | dashboard queries the fact                     | Gold is 1.6 MB, holds only sums and counts, and has no exact coordinate to leak                                                                                                                                                                                  |
| FastAPI + ECharts           | Streamlit (course default), Superset, Metabase | Full control of layout and drill-down; the row filter is a server function we can test; one small container. Cost: more code to defend, and no built-in user management. [FILL: teacher agreement date, the sheet requires it for a tool other than the default] |

## 2.7 What is specific to our build

1. **Vertical split of the location.** Exact points are written only to `restricted/ignition_points`. Curated and gold carry integer indexes of a 0.05 degree cell. A quality check fails the pipeline if a coordinate column appears in the curated fact.
2. **Minimum count on the map.** A cell with fewer than 5 events in a year is not published (999,160 of 1,000,000 events remain on the map, reference run).
3. **Delay gap decomposition.** Each district's gap to the national mean delay is split into a part explained by its detection-source mix and a part observed within the same sources (section 9).
4. **Exact reconciliation.** Burned area is summed as integer centi-hectares, so Spark and MapReduce must be equal with tolerance zero.
5. **Quality gate and delay service levels.** Gold is rebuilt only if all curated checks pass; the share of interventions over 60 minutes is an additive companion to the mean delay.

# 3. Part B: Cluster and containers

## 3.1 Q3: repository and image

```
firewatch/
  docker-compose.yml            Lab 4 cluster (5 containers)
  docker-compose.dashboard.yml  Spark, driver, dashboard
  hadoop.env
  data/generate.py   jobs/   mapreduce/   dashboard/   scripts/   tests/   docs/
```

```dockerfile
FROM python:3.11-slim
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ app/
# vendored at build time so the running dashboard needs no internet
ADD https://cdn.jsdelivr.net/npm/echarts@5.5.1/dist/echarts.min.js app/static/echarts.min.js
RUN useradd -u 10001 -m fw && mkdir -p /audit && chown fw /audit && chmod 644 app/static/echarts.min.js
USER fw
EXPOSE 8501
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8501"]
```

```bash
bash scripts/init_env.sh
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml build dashboard
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml up -d --wait
curl -s http://localhost:8501/health        # expected: {"status":"ok"}
```

![1796754246388](image/FireWatch_Report/1796754246388.png)

## 3.2 Q4: compose

Second file, complete:

```yaml
# FireWatch additions on top of the Lab 4 file.
x-spark: &spark
  image: quay.io/jupyter/pyspark-notebook:spark-3.5.3
  networks: [hadoop-net]
  environment: &sparkenv
    HADOOP_USER_NAME: root
    SPARK_DAEMON_MEMORY: 256m
    TZ: UTC
  volumes: ["./data:/data", "./jobs:/jobs:ro"]

x-worker: &worker
  <<: *spark
  command: ["/usr/local/spark/bin/spark-class", "org.apache.spark.deploy.worker.Worker",
            "--cores", "2", "--memory", "1g", "spark://spark-master:7077"]
  depends_on:
    spark-master: {condition: service_healthy}
  mem_limit: 1792m
  cpus: 2
  healthcheck:
    test: ["CMD", "python", "-c", "import urllib.request as u; u.urlopen('http://localhost:8081')"]
    interval: 15s
    timeout: 10s
    retries: 10

services:
  namenode:
    environment:
      # a stopped DataNode is declared dead after about 60 s (default: 10.5 min), for the resilience demo
      - HDFS_CONF_dfs_namenode_heartbeat_recheck___interval=15000
    volumes: ["./data:/data:ro", "./mapreduce:/mapreduce:ro"]

  spark-master:
    <<: *spark
    hostname: spark-master
    command: ["/usr/local/spark/bin/spark-class", "org.apache.spark.deploy.master.Master", "--host", "spark-master"]
    ports: ["127.0.0.1:8080:8080"]
    mem_limit: 512m
    healthcheck:
      test: ["CMD", "python", "-c", "import urllib.request as u; u.urlopen('http://localhost:8080')"]
      interval: 15s
      timeout: 10s
      retries: 10

  spark-worker-1: *worker
  spark-worker-2: *worker

  spark-driver:
    <<: *spark
    hostname: spark-driver
    user: root
    command: ["sleep", "infinity"]
    working_dir: /jobs
    mem_limit: 2g
    healthcheck: {disable: true}

  dashboard:
    build: ./dashboard
    image: firewatch-dashboard:1.0
    networks: [hadoop-net]
    ports: ["127.0.0.1:8501:8501"]
    environment:
      FW_NAMENODE: http://namenode:9870
      FW_HDFS_USER: fwdash
      FW_SESSION_SECRET: ${FW_SESSION_SECRET:?run scripts/init_env.sh first}
      FW_PWD_GOVERNANCE: ${FW_PWD_GOVERNANCE:?run scripts/init_env.sh first}
      FW_PWD_ANALYST_JEN: ${FW_PWD_ANALYST_JEN:?run scripts/init_env.sh first}
      FW_PWD_ANALYST_SIL: ${FW_PWD_ANALYST_SIL:?run scripts/init_env.sh first}
    volumes: ["dashboard-audit:/audit", "./data/ops:/ops:ro"]
    depends_on:
      namenode: {condition: service_healthy}
    mem_limit: 512m
    healthcheck:
      test: ["CMD", "python", "-c", "import urllib.request as u; u.urlopen('http://localhost:8501/health')"]
      interval: 15s
      timeout: 5s
      retries: 5

volumes:
  dashboard-audit:
```

| Service              | Image                          | Published (127.0.0.1) | Volumes                            | Healthcheck           |
| -------------------- | ------------------------------ | --------------------- | ---------------------------------- | --------------------- |
| namenode             | bde2020/hadoop-namenode        | 9870                  | namenode-data, ./data, ./mapreduce | HTTP 9870             |
| datanode1, datanode2 | bde2020/hadoop-datanode        | none                  | one data volume each               | HTTP 9864             |
| resourcemanager      | bde2020/hadoop-resourcemanager | 8088                  | none                               | REST cluster info     |
| nodemanager          | bde2020/hadoop-nodemanager     | none                  | none                               | HTTP 8042             |
| spark-master         | pyspark-notebook:spark-3.5.3   | 8080                  | ./data, ./jobs                     | HTTP 8080             |
| spark-worker-1, -2   | same                           | none                  | ./data, ./jobs                     | HTTP 8081             |
| spark-driver         | same                           | none                  | ./data, ./jobs                     | disabled (idle shell) |
| dashboard            | built from python:3.11-slim    | 8501                  | dashboard-audit, ./data/ops        | `/health`           |

Network and name resolution test:

```bash
source scripts/env.sh
for h in namenode datanode1 datanode2 resourcemanager spark-master dashboard; do
  $DC exec -T spark-driver getent hosts $h
done
$DC exec -T dashboard python -c "import urllib.request as u; print(u.urlopen('http://namenode:9870').status)"
$DC ps --format '{{.Service}} {{.Ports}}'
```

![1796754942633](image/FireWatch_Report/1796754942633.png)

Explanation: containers reach each other by service name on `hadoop-net`. Only the four web interfaces are published, bound to 127.0.0.1, so that other machines on the network cannot reach them. RPC ports (9000, 7077) and DataNodes have no reason to be reachable from the laptop.

## 3.3 Resource plan

| Container        | Memory limit                         | CPU    | Note                                                             |
| ---------------- | ------------------------------------ | ------ | ---------------------------------------------------------------- |
| namenode         | about 1 GB (unlimited in Lab 4 file) | shared | measure with `docker stats`                                    |
| datanode x 2     | about 0.75 GB each                   | shared |                                                                  |
| resourcemanager  | about 0.75 GB                        | shared |                                                                  |
| nodemanager      | about 2 GB                           | shared | YARN may allocate 1536 MB: application master 512 + tasks of 512 |
| spark-master     | 512 MB (limit)                       | shared |                                                                  |
| spark-worker x 2 | 1792 MB (limit) each                 | 2 each | 1 GB executor + overhead and daemon                              |
| spark-driver     | 2 GB (limit)                         | shared | generator peak about 1.5 GB (reference run)                      |
| dashboard        | 512 MB (limit)                       | shared | loads gold tables only                                           |
| Total planned    | about 11 GB                          |        | fits 16 GB; on 8 GB stop one worker and run YARN only for Q11    |

Only Spark and dashboard values are enforced limits; the Hadoop rows are planning estimates.

## 3.4 Start, verify, stop

```bash
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml up -d --build --wait
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml ps
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml exec namenode hdfs dfsadmin -report
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml exec resourcemanager yarn node -list
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml down
```

"The cluster is up" means all of the following:

1. `ps` shows 10 services running; healthchecked ones are healthy.
2. `dfsadmin -report`: `Live datanodes (2)`.
3. `hdfs dfsadmin -safemode get`: safe mode is OFF.
4. `yarn node -list`: 1 node RUNNING.
5. http://localhost:8080 shows 2 ALIVE workers.
6. http://localhost:8501/health returns ok.
7. A write test succeeds: `hdfs dfs -touchz /tmp/ok`.

![1796754917479](image/FireWatch_Report/1796754917479.png)

# 4. Part C: Storage and resilience

## 4.1 Q6: lake layout

```
/firewatch
  raw/events/fire_events.csv    raw/dims/*.csv    raw/generation_manifest.json     700
  clean/events/event_year=2016..2025                                               700
  restricted/ignition_points/event_year=...                                        700
  rejects/events                                                                   700
  curated/fact_fire_event/event_year=...  dim_district  dim_parcel  dim_date       700
  gold/<table>                                                                     755
  quality/{dq_summary,dq_rules,dq_checks,job_runs,mr_check,zone_sizes}             755
  mr/{keys,area,out_wordcount,out_stats}                                           700
  audit/                                                                           700
```

In course terms raw is bronze, clean plus rejects is silver, and curated is the conformed layer that feeds gold. We keep the zone names of the question sheet.

| Layer      | Format     | Partitioning      | Retention (proposed)             | Owner                            |
| ---------- | ---------- | ----------------- | -------------------------------- | -------------------------------- |
| raw        | CSV, JSON  | none (one batch)  | 10 years, never edited           | data engineer                    |
| clean      | Parquet    | event_year        | rebuildable                      | data engineer                    |
| restricted | Parquet    | event_year        | as long as raw                   | data engineer, named GIS officer |
| rejects    | Parquet    | none              | 1 year                           | data steward                     |
| curated    | Parquet    | event_year (fact) | rebuildable                      | data engineer                    |
| gold       | Parquet    | none (small)      | latest run                       | analytics owner                  |
| quality    | Parquet    | none              | job_runs appended, others latest | governance                       |
| audit      | JSON lines | none              | 1 year                           | security officer                 |

**Partition column.** `event_year` gives 10 directories of about 3 MB in clean, and year is the most common time filter. Year and month would give 120 directories of about 270 KB, which adds small files for the NameNode and gains nothing at this size. Even yearly files are far below the 128 MB block size.

**Block calculation (reference file size).**

- Blocks = ceil(120,366,935 / 134,217,728) = ceil(0.897) = 1 block.
- Stored bytes with replication 2 = 2 x 120,366,935 = 240,733,870 B (229.6 MiB), plus small checksum files.

```bash
hdfs dfs -du -h /firewatch
hdfs fsck /firewatch/raw/events -files -blocks -locations
```

**Replication factor 2.** There are two DataNodes, so 3 can never be satisfied and would report every block as under-replicated; 1 would lose data with one node.

**On the cloud.** HDFS becomes S3 (`s3://bucket/firewatch/...`, `s3a://` outside EMR) or ADLS Gen2 (`abfss://container@account.dfs.core.windows.net/firewatch/...`). The job code changes only `FW_BASE` and credentials, except `publish()`: a directory rename is not atomic on S3, so a table format (Apache Iceberg or Delta Lake) or a version pointer would replace it. Replication is handled by the storage service.

## 4.2 Resilience mechanisms

| Risk                         | Mechanism                                                                                                                                       |
| ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| DataNode lost                | replication 2; the dashboard asks the NameNode for another replica                                                                              |
| ETL fails midway             | events, points, fact and gold are written to `_tmp/<run_id>` and renamed into place only when complete; the previous version stays on failure |
| Job run twice                | every data table is overwritten from its input, so the result is the same (`job_runs` is a history and grows)                                 |
| Bad data                     | reconciliation assert in job 01, quality gate in job 02, total assert in job 03                                                                 |
| NameNode container recreated | metadata is on a named volume                                                                                                                   |

Limits, stated plainly: there is one NameNode (no high availability); the swap in `publish()` is two renames, so a reader can fail during that instant; rejects, dimensions and quality tables are plain overwrites. We do not use Spark checkpointing: the lineage is short, the job is batch, and a rerun takes minutes.

**Recovery from a failed ETL:** read the log, fix the cause, run `bash scripts/run_pipeline.sh` again (or only the failed job and those after it), then check `dq_summary` and `mr_check`.

**Backup and restore:** `bash scripts/backup.sh` copies raw and the access log to the laptop with SHA-256 sums; `bash scripts/backup.sh restore backup/<timestamp>` puts raw back, after which jobs 01 to 03 rebuild the rest. A copy on the same laptop protects against `down -v`, not against disk loss.

## 4.3 Q7: failure test

`bash scripts/resilience_test.sh`. We shorten dead-node detection to about 60 s (`dfs.namenode.heartbeat.recheck-interval=15000`; default about 10.5 min). Wait more than 30 s before reloading the dashboard, because it caches gold tables for 30 s.

| Test                    | Live DataNodes | Under-replicated blocks | Curated rows |
| ----------------------- | -------------- | ----------------------- | ------------ |
| Before                  | 2              | 0                       | 1,000,000    |
| datanode2 stopped       | (1)            | (greater than 0)        | (1,000,000)  |
| datanode2 restarted     | (2)            | (0)                     | (1,000,000)  |
| `down` then `up`    | (2)            | (0)                     | (1,000,000)  |
| `down -v` then `up` | (2)            | (0)                     | -            |

Explanation: with one node stopped, each block still has one replica, and there is no third node to re-copy it to, so blocks stay under-replicated until the node returns. `down` removes containers but keeps named volumes. `down -v` removes the volumes, therefore NameNode metadata and blocks.

# 5. Part D: Processing

## 5.1 Schema

**Raw event file** (read as 13 strings with an explicit schema, then cast, so that a missing value and a wrong type are different reject reasons):

| Column                   | Type after cast       | Meaning                          |
| ------------------------ | --------------------- | -------------------------------- |
| event_id                 | string                | `FW-000000001`                 |
| detected_at, reported_at | timestamp (UTC)       | detection; field report received |
| parcel_id                | string                | `JEN-D1-P001`                  |
| vegetation_type          | string                | 8 values                         |
| cause                    | string                | human, lightning, unknown        |
| detection_source         | string                | satellite, tower, citizen        |
| latitude, longitude      | double                | ignition point, restricted       |
| frp_mw, confidence_pct   | double, int, nullable | satellite events only            |
| intervention_delay_min   | int                   | detection to first team on site  |
| burned_area_ha           | decimal(10,2)         | from field report                |

**Star schema (curated).** Grain: one fire event.

| Table             | Columns                                                                                                                                                                                                                       |
| ----------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| fact_fire_event   | event_id, date_key int, event_year, event_month, event_hour, parcel_id, district_id, vegetation_type, cause, detection_source, event_count, intervention_delay_min, burned_centiha bigint, delay_band, cell_y int, cell_x int |
| dim_date          | date_key, date, month, year, is_fire_season                                                                                                                                                                                   |
| dim_parcel (960)  | parcel_id, district_id, parcel_area_ha, dominant_vegetation                                                                                                                                                                   |
| dim_district (24) | district_id, district_name, governorate_id, governorate_name                                                                                                                                                                  |

Hierarchies: hour, date, month, year; parcel, district, governorate (8). Vegetation, cause and source are degenerate dimensions kept in the fact. District codes are invented.

## 5.2 Generation formulas (seed 3)

| Quantity                   | Rule                                                                                                                                                          |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Year weight 2016..2025     | 0.80, 1.15, 0.90, 0.85, 1.00, 1.15, 1.05, 1.20, 0.95, 0.95 (normalised)                                                                                       |
| Month probability Jan..Dec | .01 .01 .02 .04 .07 .14 .25 .27 .12 .04 .02 .01                                                                                                               |
| Hour                       | 80 %: round(Normal(14, 3)) mod 24; 20 %: uniform 0..23                                                                                                        |
| District                   | probability = governorate forest weight x (0.45, 0.33, 0.22)                                                                                                  |
| Remoteness r               | one Uniform(0.05, 0.95) draw per district                                                                                                                     |
| Source                     | P(satellite) = 0.20 + 0.35 r; P(tower) = 0.45 - 0.30 r; citizen = rest                                                                                        |
| Cause                      | June to September: human .68, lightning .12, unknown .20; else .80, .04, .16                                                                                  |
| Vegetation                 | parcel's dominant type with probability 0.75, else uniform                                                                                                    |
| Delay (min)                | ln D = ln 18 + 0.9 r + b_source + 0.20 night + Normal(0, 0.45); b = +0.45 satellite, -0.15 tower, 0 citizen; night = 20:00 to 05:59; rounded, clipped 1..1440 |
| Burned area (ha)           | ln A = ln 0.25 + b_veg + 0.55 ln(D/30) + 0.40 (July or August) + Normal(0, 1.3); clipped 0.01..4999. The district effect enters through D                     |
| b_veg                      | aleppo .45, cork .20, zeen -.10, maquis .35, garrigue .10, esparto .55, eucalyptus .15, mixed 0                                                               |
| Point                      | parcel centre + Normal(0, 0.004 degree)                                                                                                                       |
| FRP (MW)                   | lognormal(ln 12, 0.8) x (1 + 0.1 ln(1 + A))                                                                                                                   |

These relations are assumptions we chose. Any relation later seen in the charts was put there by the generator.

## 5.3 Dirty lines: 5,000 per 1,000,000 clean rows (0.5 %)

Dirty lines are appended copies, each breaking one rule, so exactly 1,000,000 rows are loaded. Rules apply in this order and the first match wins.

| Order | Reason             | Rule                                                          | Injected |
| ----- | ------------------ | ------------------------------------------------------------- | -------- |
| 1     | missing_value      | a required field is empty                                     | 900      |
| 2     | bad_type           | cast fails (`n/a` as area)                                  | 400      |
| 3     | out_of_period      | detected before 2016 or from 2026-01-01 (injected: year 2031) | 400      |
| 4     | bad_coordinates    | outside latitude 30.2..37.6, longitude 7.5..11.7              | 600      |
| 5     | negative_area      | area < 0                                                      | 600      |
| 6     | area_too_large     | area > 5,000 ha                                               | 200      |
| 7     | delay_out_of_range | delay outside 0..1440 min                                     | 600      |
| 8     | unknown_category   | value not in a dimension                                      | 300      |
| 9     | unknown_parcel     | parcel not in dim_parcel                                      | 400      |
| 10    | duplicate_event_id | same id sent again; the earliest report is kept               | 600      |

The upper date is a fixed constant and not "today", so a rerun next year classifies the same lines the same way. The coordinate test is a bounding box, not a border polygon.

**Q5 results (reference run).** 1,005,000 lines, 120,366,935 bytes, real rows 0. Command: `docker compose ... exec spark-driver python /data/generate.py --out /data --rows 1000000 --seed 3`. [TO CAPTURE: manifest from the container]

## 5.4 Q8: ELT

Core of `jobs/01_elt_clean.py` (full listing in appendix A):

```python
# first matching rule wins
reason = (F.when(missing, "missing_value")
          .when(bad_type, "bad_type")
          .when((F.col("detected_ts") < F.lit("2016-01-01").cast("timestamp"))
                | (F.col("detected_ts") >= F.lit("2026-01-01").cast("timestamp")), "out_of_period")
          .when(~F.col("lat").between(30.2, 37.6) | ~F.col("lon").between(7.5, 11.7), "bad_coordinates")
          .when(F.col("area_ha") < 0, "negative_area")
          .when(F.col("area_ha") > 5000, "area_too_large")
          .when(~F.col("delay_min").between(0, 1440), "delay_out_of_range")
          .when(~F.col("vegetation_type").isin(veg) | ~F.col("cause").isin(causes)
                | ~F.col("detection_source").isin(sources), "unknown_category")
          .when(F.col("p_id").isNull(), "unknown_parcel"))
flagged = typed.withColumn("reject_reason", reason)

# duplicates are judged only among otherwise valid lines: keep the earliest field report
w = Window.partitionBy("event_id").orderBy(F.col("reported_ts"), F.col("detected_ts"), F.col("parcel_id"))
ranked = (flagged.filter(F.col("reject_reason").isNull())
          .withColumn("rn", F.row_number().over(w)))
valid = ranked.filter("rn = 1").drop("rn", "p_id", "reject_reason")
dups = ranked.filter("rn > 1").drop("rn").withColumn("reject_reason", F.lit("duplicate_event_id"))
rejects = (flagged.filter(F.col("reject_reason").isNotNull()).select(*RAW_COLS, "reject_reason")
           .unionByName(dups.select(*RAW_COLS, "reject_reason"))
           .withColumn("run_id", F.lit(RUN_ID)))
```

| Count (reference run)      | Value     |
| -------------------------- | --------- |
| Lines staged               | 1,005,000 |
| Lines loaded               | 1,000,000 |
| Lines rejected             | 5,000     |
| staged = loaded + rejected | true      |

**Post-load checks (`02_curated.py`).** Nulls in keys and measures, duplicate ids, orphan parcel, district and date, parcel-district mismatch, area and delay ranges, presence of a coordinate column: 9 checks, 0 violations each (reference run). Results go to `quality/dq_checks`; any violation stops the job before gold.

## 5.5 Gold tables

| Table              | Grain                                            | Measures                                                             | Rows (reference) |
| ------------------ | ------------------------------------------------ | -------------------------------------------------------------------- | ---------------- |
| kpi_cube           | district, year, month, vegetation, cause, source | events, burned_centiha, delay_sum_min, satellite_events, late_events | 131,164          |
| delay_hist         | district, year, cause, source, 10-min bin        | events                                                               | 23,808           |
| hour_month         | district, year, month, hour                      | events                                                               | 57,918           |
| parcel_year        | parcel, year                                     | same 5 as cube                                                       | 9,600            |
| map_grid           | district, year, cell (at least 5 events)         | events, area, delay sum                                              | 4,833            |
| q19_district_delay | district                                         | mean delay, satellite share, decomposition                           | 24               |

Gold tables for charts store only additive measures; ratios are computed after filtering. The Q19 table also stores ratios at its own grain and keeps the sums beside them.

## 5.6 Q9: KPIs

| KPI                           | Formula                       | Additivity                              |
| ----------------------------- | ----------------------------- | --------------------------------------- |
| Events                        | SUM(event_count)              | additive                                |
| Burned area (ha)              | SUM(burned_centiha) / 100     | additive                                |
| Mean intervention delay (min) | SUM(delay) / SUM(event_count) | non-additive                            |
| Share detected by satellite   | satellite events / events     | non-additive (ratio)                    |
| Share over 60 min             | late events / events          | non-additive (ratio of additive counts) |

None of these is semi-additive: they are flows, not stock levels.

```python
kpis = f.agg(F.count("*").alias("events"),
             (F.sum("burned_centiha") / 100).alias("burned_area_ha"),
             F.sum("intervention_delay_min").alias("delay_sum_min"),
             (F.sum("intervention_delay_min") / F.count("*")).alias("mean_delay_min"),
             (F.sum(F.when(F.col("detection_source") == "satellite", 1).otherwise(0)) / F.count("*")).alias("satellite_share"))
print("== DataFrame API: national KPIs"); kpis.show(truncate=False)

by_year = f.groupBy("event_year").agg(F.count("*").alias("events"),
    F.round(F.sum("burned_centiha") / 100, 2).alias("burned_area_ha"),
    F.round(F.sum("intervention_delay_min") / F.count("*"), 3).alias("mean_delay_min"),
    F.round(F.avg((F.col("detection_source") == "satellite").cast("int")), 4).alias("satellite_share")).orderBy("event_year")
print("== DataFrame API: by year"); by_year.show()

print("== Spark SQL: main KPI")
spark.sql("""
  SELECT COUNT(*) AS events, SUM(intervention_delay_min) AS delay_sum_min,
         SUM(intervention_delay_min) / COUNT(*) AS mean_delay_min
  FROM fact""").show(truncate=False)
```

Reference result: events 1,000,000; burned area 1,021,335.64 ha; delay sum 39,042,651 min; mean delay 39.042651 min (DataFrame and SQL agree); satellite share 37.2847 %.

| Year | Events  | Burned ha  | Mean delay | Satellite share |
| ---- | ------- | ---------- | ---------- | --------------- |
| 2016 | 79,656  | 80,080.53  | 39.034     | 0.3736          |
| 2017 | 115,062 | 118,188.25 | 39.171     | 0.3737          |
| 2018 | 89,939  | 91,633.75  | 38.997     | 0.3709          |
| 2019 | 85,050  | 86,125.68  | 38.954     | 0.3740          |
| 2020 | 100,006 | 101,810.17 | 38.964     | 0.3719          |
| 2021 | 115,070 | 117,782.61 | 39.184     | 0.3735          |
| 2022 | 104,518 | 107,379.99 | 39.045     | 0.3737          |
| 2023 | 120,385 | 123,521.41 | 39.007     | 0.3721          |
| 2024 | 95,157  | 97,862.74  | 39.025     | 0.3710          |
| 2025 | 95,157  | 96,950.51  | 38.989     | 0.3741          |

**Hand check, first 10 events of JEN-D1 by event_id:** delays 44, 13, 19, 24, 17, 44, 33, 25, 16, 36. Sum = 271, n = 10, mean = 27.1 min. Spark returns 27.1. Satellite events: 2 of 10.

## 5.7 Q10: plan and timings

In `jobs/05_plan_perf_q10.py`: `filter`, `groupBy`, `agg`, `withColumn` are transformations; `collect()` is the action.

```
Project [district_id, s, n, s / n AS mean_delay]                       stage 2
+- HashAggregate(keys=[district_id], sum, count)                       stage 2
   +- Exchange hashpartitioning(district_id, 8)                        shuffle
      +- HashAggregate(keys=[district_id], partial_sum, partial_count) stage 1
         +- Project, Filter (event_month between 6 and 9)              stage 1
            +- FileScan parquet, PushedFilters on event_month          stage 1
```

One Exchange, two stages. Shuffle partitions: 8. Adaptive execution is switched off in this job only, to keep the plan readable.

| Measure                                     | Reference run, local[2] | Cluster      |
| ------------------------------------------- | ----------------------- | ------------ |
| Input partitions                            | 2                       | [TO CAPTURE] |
| Query without cache, run 1 / 2              | 1.39 s / 0.75 s         | [TO CAPTURE] |
| With cache, run 1 / 2                       | 4.54 s / 0.35 s         | [TO CAPTURE] |
| Full read and sum, CSV / Parquet            | 1.18 s / 0.31 s         | [TO CAPTURE] |
| Size raw CSV / clean Parquet / curated fact | 120.4 / 32.2 / 12.8 MB  | [TO CAPTURE] |

Interpretation: the partial aggregation before the Exchange means only small per-district subtotals are shuffled. The first cached run is slower because it materialises all columns; caching pays off only if the data is reused. Parquet is smaller and faster because it is typed, compressed and read by column. At 120 MB the absolute gains are seconds and timings vary between runs. The curated fact is not comparable column for column with the CSV because it has fewer and narrower columns.

## 5.8 Q11: MapReduce cross-check

Spark writes `mr/keys` (one `district_id` per line) and `mr/area` (`district_id,centi-hectares`). On YARN we run (a) the Hadoop wordcount example on the keys and (b) our own job for events and area.

```bash
source scripts/env.sh
submit 06_mr_export.py
$DC exec -T namenode bash /mapreduce/run_mr.sh
submit 07_mr_compare.py
```

[ASSUMPTION: the NameNode image has `javac` and the examples jar. Verify: `$DC exec namenode bash -c 'which javac; ls $HADOOP_HOME/share/hadoop/mapreduce/*examples*'`.] The sheet refers to "the Lab 6 wordcount job"; if that is your own script rather than the Hadoop example, run it on `mr/keys` instead and keep the output in `mr/out_wordcount` as `key<TAB>count`.

```java
import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/** Input line: district_id,burned_centiha   Output: district_id <tab> events <tab> centiha */
public class DistrictFireStats {

    public static class M extends Mapper<LongWritable, Text, Text, Text> {
        private final Text key = new Text();
        private final Text val = new Text();

        @Override
        protected void map(LongWritable off, Text line, Context ctx) throws IOException, InterruptedException {
            String[] p = line.toString().split(",");
            if (p.length != 2) {
                ctx.getCounter("firewatch", "malformed").increment(1);
                return;
            }
            key.set(p[0]);
            val.set("1," + p[1]);
            ctx.write(key, val);
        }
    }

    /** Sums "count,area" pairs. Addition is associative, so the same logic is safe as a combiner. */
    public static class Combine extends Reducer<Text, Text, Text, Text> {
        protected String separator = ",";

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context ctx)
                throws IOException, InterruptedException {
            long n = 0, area = 0;
            for (Text v : values) {
                String[] p = v.toString().split(",");
                n += Long.parseLong(p[0]);
                area += Long.parseLong(p[1]);
            }
            ctx.write(key, new Text(n + separator + area));
        }
    }

    /** Same sum; only the final output is tab separated. */
    public static class Reduce extends Combine {
        @Override
        protected void setup(Context ctx) {
            separator = "\t";
        }
    }

    public static void main(String[] args) throws Exception {
        Job job = Job.getInstance(new Configuration(), "firewatch-district-stats");
        job.setJarByClass(DistrictFireStats.class);
        job.setMapperClass(M.class);
        job.setCombinerClass(Combine.class);
        job.setReducerClass(Reduce.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
```

Comparison rule: full outer join on district; `spark_events = wordcount = mr_events` and `spark_centiha = mr_centiha`; a missing district counts as a mismatch; tolerance 0.

Reference run: the custom job ran in Hadoop local mode (not YARN), and the Python fallback pipeline gave identical output. The wordcount step was emulated with `sort | uniq -c`; the Hadoop example itself has not been run. Result: 24 of 24 districts equal, 1,000,000 events, 102,133,564 centi-hectares.

| District | Events (Spark = MR) | Centi-ha (Spark = MR) |
| -------- | ------------------- | --------------------- |
| BEJ-D1   | 62,969              | 7,733,282             |
| JEN-D1   | 98,331              | 9,203,197             |
| SIL-D3   | 26,440              | 3,510,729             |

[TO CAPTURE: YARN application page and the full comparison output]

Lines of code: custom Java job 70 lines (mapper, combiner, reducer, driver); the Spark aggregation is one `groupBy("district_id").agg(count, sum)`, with a 13-line export job around the inputs. MapReduce remains reasonable for a very large, single-pass batch job on an existing YARN cluster with little memory, where run time is not critical, since it spills to disk by design.

If YARN fails: `hdfs dfs -cat /firewatch/mr/area/part* | python3 mapper.py | sort | python3 reducer.py`, and say so in the report.

# 6. Part E: Dashboard

## 6.1 Q12: users, questions, KPIs, sketch

| User               | Questions                                                                                                                                                                                                                                                                                                      |
| ------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| District analyst   | 1. How many fires and hectares in my district this season? 2. Which parcels burn most? 3. At which month and hour should watch be reinforced? 4. How long do we take, and how often more than 60 min? 5. How much do we depend on satellite detection? 6. Which causes and vegetation types drive burned area? |
| Governance officer | 1. Did every line arrive or get a reason? 2. Which rules reject most? 3. Is HDFS healthy? 4. Do Spark and MapReduce agree? 5. What would the cloud cost? 6. Who accessed what?                                                                                                                                 |

KPI formulas and additivity are in section 5.6.

```
ANALYTICS
[Year][Month][Cause][Source][Vegetation]  location breadcrumb
[Events][Burned ha][Mean delay][Satellite %][Over 60 min %]
[ events per month (line) ................ ][ source (donut)   ]
[ burned ha per month (line) ............. ][ delay histogram  ]
[ protected grid map ............. ][ governorate > district > parcel bars ]
[ month x hour heat map .......... ][ vegetation x cause stacked bars      ]
[ Q19 top 5 table ][ lineage: table, job, run ]

GOVERNANCE
[Staged][Loaded][Rejected][Live DataNodes][HDFS used][MapReduce check]
[ rejects by rule ][ quality checks ]  [ zone sizes ][ Spark job runs ]
[ docker stats ][ cost at 10x ]        [ Spark vs MR ][ cost by district ]
[ access log ][ accounts and scope ]
```

![1796758022118](image/FireWatch_Report/1796758022118.jpg)

## 6.2 Q13: analytics page

Visual types: KPI cards, time series, histogram, donut, hierarchical bar with drill-down, stacked bar, heat map, grid map. Five filters plus location drill-down. Each chart title carries its unit; charts that ignore some filters say which filters apply. The lineage table shows the Spark job, run id and time of every gold table. The job that writes gold is `jobs/03_gold.py` (appendix A).

![1796758061944](image/FireWatch_Report/1796758061944.png)

![1796758081358](image/FireWatch_Report/1796758081358.png)

![1796758089047](image/FireWatch_Report/1796758089047.png)

## 6.3 Q14: governance page

| Requirement                                    | Where it comes from                                                                      |
| ---------------------------------------------- | ---------------------------------------------------------------------------------------- |
| Staged, loaded, rejected, reasons, last run    | `quality/dq_summary`, `dq_rules`                                                     |
| Live DataNodes, space, under-replicated blocks | NameNode JMX `FSNamesystemState`, live                                                 |
| Zone sizes                                     | `quality/zone_sizes`, written by job 07                                                |
| CPU and memory                                 | `scripts/stats_snapshot.sh` (host `docker stats`), no Docker socket in the container |
| Job durations                                  | `quality/job_runs`                                                                     |
| MapReduce equality                             | `quality/mr_check`                                                                     |
| Who logged in, role, time                      | access log on the `dashboard-audit` volume                                             |

**Cost at 10 times the data** (Chapter 10 illustrative prices: 20 EUR per TB-month, 5 EUR per TB scanned, 0.25 EUR per node-hour; 1 TB = 10^12 B; reference sizes):

| Item                      | Calculation                                                     | EUR per month  |
| ------------------------- | --------------------------------------------------------------- | -------------- |
| Storage                   | all zones 206 MB x 10 = 0.00206 TB x 20                         | 0.04           |
| Scan                      | (raw + clean + curated) 165.4 MB x 10 x 30 runs = 0.0496 TB x 5 | 0.25           |
| Nodes always on           | 3 x 730 h x 0.25                                                | 547.50         |
| Nodes 1 h per day         | 3 x 30 h x 0.25                                                 | 22.50          |
| Total always on / per job |                                                                 | 547.79 / 22.79 |

Compute dominates; storage and scan are negligible at this size. The page also allocates the always-on total to districts by share of events, which is a chargeback convention and not a measured cost per district. The dashboard host, network traffic, backups and staff time are not included.

![1796758173369](image/FireWatch_Report/1796758173369.png)

![1796758181595](image/FireWatch_Report/1796758181595.png)![1796758187901](image/FireWatch_Report/1796758187901.png)

![1796758200281](image/FireWatch_Report/1796758200281.png)

## 6.4 Q15: roles and security rule

Two roles, three test accounts: `governance` (all districts, both pages), `analyst_jen` (analytics, JEN-D1), `analyst_sil` (analytics, SIL-D3). Passwords and the session secret come from environment variables written to `.env`, which is not committed.

**Where the rule is enforced, in three places:**

1. **Data.** Gold contains no exact coordinate. The protected location is `cell_y = floor(latitude / 0.05)`, `cell_x = floor(longitude / 0.05)`: a cell of about 5.6 km by 4.5 km at 36 degrees north, published as its south-west corner and only with at least 5 events in the year.
2. **Storage.** HDFS mode 700 on raw, restricted, clean, curated; the dashboard connects as user `fwdash`, and its code opens only `gold/` and `quality/`.
3. **Server.** The district scope is bound to the account, not to a request parameter. Every district table passes through `apply_scope` before aggregation; asking for another district returns 403 and is logged.

Hiding a chart is not enough: the data would still reach the browser or answer a direct request to the API.

```python
def check_password(username, password):
    acc = ACCOUNTS.get(username)
    expected = os.environ.get(acc[2]) if acc else None
    return bool(expected) and hmac.compare_digest(password.encode(), expected.encode())


def make_cookie(username):
    return signer.sign(username.encode()).decode()


def current_user(request: Request):
    try:
        name = signer.unsign(request.cookies.get("fw_session", ""), max_age=SESSION_SECONDS).decode()
        role, scope, _ = ACCOUNTS[name]
    except (BadSignature, SignatureExpired, KeyError):
        raise HTTPException(401, "not signed in")
    return {"name": name, "role": role, "scope": scope}


def apply_scope(df, user):
    """Row-level security. Every table that has district_id passes here before any aggregation."""
    if user["scope"] is None:
        return df
    return df[df["district_id"].isin(user["scope"])]
```

Protected view schema (`gold/map_grid`): `district_id, event_year, cell_y, cell_x, events, burned_centiha, delay_sum_min`. No latitude, no longitude, no event_id.

**Role and permission matrix**

| Dataset                           | Columns                            | District analyst  | Governance | Data engineer (HDFS owner) |
| --------------------------------- | ---------------------------------- | ----------------- | ---------- | -------------------------- |
| gold KPI, histogram, heat, parcel | aggregates                         | own district rows | all rows   | all                        |
| gold map_grid                     | cell indexes, counts               | own district rows | all rows   | all                        |
| gold q19                          | district KPIs                      | own row           | all rows   | all                        |
| quality                           | counts, runs                       | lineage only      | all        | all                        |
| access log                        | user, role, time                   | none              | read       | all                        |
| curated, clean                    | event level, no points / with cell | none              | none       | all                        |
| restricted                        | exact latitude, longitude          | none              | none       | all                        |
| raw, rejects                      | as received, includes points       | none              | none       | all                        |

**Limits of this implementation.** HDFS uses simple authentication: the user name is declared by the client, so anyone able to reach port 9870 can claim to be `root`. The permissions therefore protect against an application mistake, not against an attacker; we bind the port to 127.0.0.1, and production would need Kerberos with Apache Ranger. The dashboard has no TLS, no login rate limit and no server-side session revocation.

**Test** (`tests/test_rls.py`), reference run, 12 of 12 passed:

```
PASS anonymous gets 401
PASS wrong password gets 401
PASS forged cookie gets 401
PASS district user sees only JEN-D1 parcels
PASS district user Q19 has only JEN-D1
PASS district totals are smaller than national
PASS asking for another district gets 403
PASS another governorate returns nothing
PASS analytics role gets 403 on governance
PASS governance page opens for governance
PASS map coordinates are grid corners only
PASS no latitude or longitude field outside the grid
```

![1796758361036](image/FireWatch_Report/1796758361036.png)

![1796758368020](image/FireWatch_Report/1796758368020.png)

## 6.5 Application skeleton

Request path: browser, `/api/login`, signed HttpOnly cookie, `/api/analytics`, `current_user`, `apply_scope`, pandas aggregation, JSON. Gold is read by `dashboard/app/store.py` through WebHDFS (`LISTSTATUS`, `OPEN`).

```python
@app.get("/api/analytics")
def analytics(request: Request, year: int | None = None, month: int | None = None, cause: str | None = None,
              source: str | None = None, vegetation: str | None = None, governorate: str | None = None,
              district: str | None = None, user=Depends(sec.current_user)):
    if district and user["scope"] is not None and district not in user["scope"]:
        sec.audit(user["name"], user["role"], f"denied district={district}", False, request.client.host)
        raise HTTPException(403, "district outside your scope")
    dims = sec.apply_scope(store.read_table("gold/dim_district"), user)
    if governorate:
        dims = dims[dims.governorate_id == governorate]
    if district:
        dims = dims[dims.district_id == district]
    allowed = set(dims.district_id)

    def table(name, **flt):
        df = sec.apply_scope(store.read_table(f"gold/{name}"), user)
        df = df[df.district_id.isin(allowed)]
        for col, val in flt.items():
            if val is not None:
                df = df[df[col] == val]
        return df
```

# 7. Part F: Deploy and reproduce (Q16)

1. Install Docker with Compose v2; check `docker --version`, `docker compose version`.
2. Check ports: `ss -ltn | grep -E ':(9870|8088|8081|8501)'` returns nothing (Windows: `netstat -ano`).
3. `git clone [FILL: repository URL] firewatch && cd firewatch` (or unzip).
4. `bash scripts/init_env.sh`
5. `docker compose -f docker-compose.yml -f docker-compose.dashboard.yml up -d --build --wait`
6. `bash scripts/run_pipeline.sh`
7. Open http://localhost:8501 and sign in with a password from `.env`.
8. Verify: counts in the README, governance page shows MATCH, `python3 tests/test_rls.py` passes.
9. Proof of rebuild: `... down -v`, then repeat steps 5 to 8.

Environment-specific points: Windows needs WSL2 or Git Bash and LF line endings (`.gitattributes`); Apple Silicon runs the bde2020 images under emulation, if at all; memory limits assume 16 GB.

| Component                    | Pinned version                                                                                                                 |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| Hadoop images                | bde2020/hadoop-*:2.0.0-hadoop3.2.1-java8                                                                                       |
| Spark image                  | quay.io/jupyter/pyspark-notebook:spark-3.5.3 [verify: `docker run --rm <image> /usr/local/spark/bin/spark-submit --version`] |
| Dashboard base               | python:3.11-slim                                                                                                               |
| fastapi / uvicorn / pydantic | 0.115.6 / 0.32.1 / 2.10.4                                                                                                      |
| pandas / numpy / pyarrow     | 2.2.3 / 1.26.4 / 17.0.0                                                                                                        |
| requests / itsdangerous      | 2.32.3 / 2.2.0                                                                                                                 |
| ECharts                      | 5.5.1                                                                                                                          |

The Spark image tag fixes Spark but is not a content digest. After the first pull, record digests with `docker images --digests` and pin `image@sha256:...`.

Checklist: repository has no password; `.env` ignored; seed and row count fixed; all outputs overwritable; expected counts written; rebuild after `down -v` performed

# 8. Part G: Cloud mapping and governance

## 8.1 Q17: mapping

| Component here                    | AWS                                                    | Azure                                                                 |
| --------------------------------- | ------------------------------------------------------ | --------------------------------------------------------------------- |
| HDFS                              | S3                                                     | ADLS Gen2                                                             |
| NameNode metadata / table catalog | Glue Data Catalog                                      | Unity Catalog (Databricks); Microsoft Purview for estate-wide catalog |
| Spark standalone                  | EMR Serverless                                         | Azure Databricks                                                      |
| YARN + MapReduce                  | EMR on EC2 (only if MapReduce must stay)               | HDInsight (check current support status before choosing)              |
| Orchestration (shell script)      | Step Functions or Managed Workflows for Apache Airflow | Azure Data Factory                                                    |
| Image registry                    | ECR                                                    | Azure Container Registry                                              |
| Dashboard container               | ECS on Fargate + Application Load Balancer             | Azure Container Apps                                                  |
| Managed BI alternative            | AWS Quick Sight (formerly Amazon QuickSight)           | Power BI                                                              |
| Accounts and roles                | IAM, IAM Identity Center                               | Microsoft Entra ID, Azure RBAC                                        |
| Row and column rules              | Lake Formation data filters                            | Unity Catalog row filters and column masks                            |
| Secrets (.env)                    | Secrets Manager                                        | Key Vault                                                             |
| Logs and audit                    | CloudWatch, CloudTrail                                 | Azure Monitor, Log Analytics                                          |
| Encryption keys                   | KMS                                                    | Key Vault keys                                                        |

Lock-in risk: access rules written as Lake Formation filters or Unity Catalog functions do not move between clouds. Limits: data stays in Parquet, jobs stay plain PySpark with `FW_BASE` as the only storage setting, the dashboard stays a container, and the rules are documented in this matrix independently of any product.

## 8.2 Cost estimation approach

| Meter                         | AWS                                      | Azure                                             | Our sizing at 10x                     |
| ----------------------------- | ---------------------------------------- | ------------------------------------------------- | ------------------------------------- |
| Storage GB-month and requests | S3                                       | ADLS Gen2                                         | about 2 GB, plus versions and backups |
| Batch compute                 | EMR Serverless vCPU-hours and GB-hours   | Databricks units + VM hours (or serverless units) | 1 run per day, under 1 h              |
| Query / scan                  | Athena per TB, if used                   | Databricks SQL, if used                           | about 0.05 TB per month               |
| Dashboard                     | Fargate vCPU and GB hours, load balancer | Container Apps usage                              | 1 small replica                       |
| Logs and traffic              | CloudWatch ingestion, egress             | Monitor ingestion, egress                         | small                                 |

Method: measure bytes and job minutes on the cluster, multiply by 10, enter them in the AWS Pricing Calculator and the Azure Pricing Calculator for one region, and record the date. We quote only the course prices (section 6.3), not vendor list prices. Always-on load balancers and clusters, not data volume, would drive the bill.

## 8.3 Governance on the cloud

| Concern             | Measure                                                                                                                                                                                                                              |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Identity            | one group per district; federated sign-in replaces our three local accounts                                                                                                                                                          |
| Row rule            | filter `district_id` = district of the caller's group (Lake Formation data filter / Unity Catalog row filter). It applies to engines that enforce it; a dashboard reading files with its own service role must still filter itself |
| Coordinate rule     | restricted points in a separate bucket or container and separate key; column excluded or masked for all but the GIS officer; or kept on premises (our hybrid choice)                                                                 |
| Encryption          | at rest with SSE-KMS / storage encryption with customer-managed keys; TLS in transit; deny non-TLS requests                                                                                                                          |
| Audit               | CloudTrail data events / storage diagnostic logs, plus application login log                                                                                                                                                         |
| Catalog and lineage | Glue Data Catalog / Unity Catalog and Purview                                                                                                                                                                                        |

## 8.4 Q18: governance memo

**To:** manager, forest service. **Subject:** operating FireWatch.

1. **Access.** Named accounts through the identity provider; roles analyst (own district) and governance; least privilege for service identities; quarterly review of accounts.
2. **Personal data and residency.** The platform holds no personal data and none may be added without a new assessment. Ignition points are sensitive operational data (they may point to private land or help someone repeat an offence): keep them on premises or in an approved region. [FILL: have the legal officer confirm the national rules that apply]
3. **Quality.** Each load must reconcile (staged = loaded + rejected), pass the 9 checks and keep rejects at or below 1 %. A steward reviews rejects.
4. **Audit.** Keep login, refusal and data access logs for 1 year, stored where administrators of the application cannot edit them.
5. **Retention and backup.** Raw is kept unchanged for 10 years with a second copy in another location; derived zones are rebuilt; restore is tested twice a year.

| Criterion                         | Weight | Self-managed open source: score (1 to 5) | Weighted       | Managed service: score | Weighted       |
| --------------------------------- | ------ | ---------------------------------------- | -------------- | ---------------------- | -------------- |
| Operating effort for a small team | 0.35   | 2                                        | 0.70           | 4                      | 1.40           |
| Cost for a seasonal load          | 0.25   | 3                                        | 0.75           | 4                      | 1.00           |
| Security and audit features       | 0.25   | 2                                        | 0.50           | 4                      | 1.00           |
| Portability and control           | 0.15   | 5                                        | 0.75           | 3                      | 0.45           |
| **Total**                   | 1.00   |                                          | **2.70** |                        | **3.85** |

Recommendation: managed service for storage, Spark and identity, with open formats, and the restricted points on premises. The scores are our judgement, not measurements. Self-managed would win only if portability weighed far more than the other three.

# 9. Part H: Q19

```python
"""Q19: five districts with the longest mean intervention delay and their satellite share."""
from common import spark_session, path

spark = spark_session("firewatch-q19")
spark.read.parquet(path("curated", "fact_fire_event")).createOrReplaceTempView("fact")
spark.read.parquet(path("curated", "dim_district")).createOrReplaceTempView("dim_district")

SQL = """
WITH agg AS (
  SELECT district_id,
         SUM(intervention_delay_min)                                   AS delay_sum_min,
         COUNT(event_id)                                               AS events,
         SUM(CASE WHEN detection_source = 'satellite' THEN 1 ELSE 0 END) AS satellite_events
  FROM fact
  GROUP BY district_id
)
SELECT RANK() OVER (ORDER BY a.delay_sum_min / a.events DESC) AS rk,
       a.district_id, d.governorate_name, a.delay_sum_min, a.events,
       ROUND(a.delay_sum_min / a.events, 2)        AS mean_delay_min,
       a.satellite_events,
       ROUND(100 * a.satellite_events / a.events, 2) AS satellite_share_pct
FROM agg a JOIN dim_district d USING (district_id)
ORDER BY a.delay_sum_min / a.events DESC, a.district_id
LIMIT 5
"""
print("== Q19 top 5"); spark.sql(SQL).show(truncate=False)

print("== Context: national, and the gap split into source mix and within-source parts")
spark.sql("""SELECT ROUND(SUM(intervention_delay_min)/COUNT(*),2) AS national_mean_min,
  ROUND(100*AVG(CASE WHEN detection_source='satellite' THEN 1 ELSE 0 END),2) AS national_sat_pct FROM fact""").show()
spark.sql("""SELECT detection_source, ROUND(SUM(intervention_delay_min)/COUNT(*),2) AS mean_delay_min,
  COUNT(*) AS events FROM fact GROUP BY detection_source ORDER BY 2 DESC""").show()
spark.read.parquet(path("gold", "q19_district_delay")).orderBy("mean_delay_min", ascending=False).selectExpr(
    "district_id", "round(mean_delay_min,2) mean_delay", "round(mean_delay_min-national_mean_min,2) gap",
    "round(mix_effect_min,2) mix_effect", "round(within_effect_min,2) within_effect").show(5)
spark.stop()
```

**Result (reference run).**

| Rank | District | Governorate | Sum of delays (min) | Events | Mean delay (min) | Satellite events | Satellite share |
| ---- | -------- | ----------- | ------------------- | ------ | ---------------- | ---------------- | --------------- |
| 1    | SIL-D3   | Siliana     | 1,598,996           | 26,440 | 60.48            | 14,083           | 53.26 %         |
| 2    | KEF-D3   | Le Kef      | 1,549,226           | 26,492 | 58.48            | 13,640           | 51.49 %         |
| 3    | NAB-D1   | Nabeul      | 2,352,169           | 41,013 | 57.35            | 20,888           | 50.93 %         |
| 4    | BEJ-D1   | Beja        | 3,447,978           | 62,969 | 54.76            | 31,104           | 49.40 %         |
| 5    | BIZ-D2   | Bizerte     | 2,393,144           | 46,440 | 51.53            | 22,123           | 47.64 %         |

National: mean 39.04 min, satellite share 37.28 %.

**Why divide sums.** A mean cannot be added, and means of groups of different size cannot be averaged with equal weight. National mean = SUM(delay) / COUNT(event) = 39.04 min, whereas the plain average of the 24 district means is 39.41 min. Storing sum and count lets any roll-up (month, governorate, source) be computed correctly.

**Reading the satellite share.** By source, mean delay is 55.00 min (satellite), 32.56 (citizen), 26.32 (tower). For district d:

- expected_d = sum over sources s of (n_ds x national_mean_s) / n_d
- mix effect = expected_d - national mean
- within-source effect = mean_d - expected_d
- the two add up exactly to mean_d - national mean

| District | Gap to national | Source mix | Within source |
| -------- | --------------- | ---------- | ------------- |
| SIL-D3   | 21.43           | 4.43       | 17.01         |
| KEF-D3   | 19.44           | 3.98       | 15.46         |
| NAB-D1   | 18.31           | 3.78       | 14.52         |
| BEJ-D1   | 15.71           | 3.36       | 12.35         |
| BIZ-D2   | 12.49           | 2.88       | 9.61          |

(Rounded values may differ by 0.01.) The five slowest districts also rely most on satellites, but the source mix explains only about a fifth to a quarter of their gap; most of it appears within each source. In this synthetic data both come from the district remoteness parameter, so this is a check that the method recovers what the generator built in, not evidence about real forests, and a correlation between satellite share and delay would not by itself show that satellite detection causes delay.

# Appendix A: main code listings

## data/generate.py

```python
#!/usr/bin/env python3
"""FireWatch seeded generator. Same seed + same arguments + same numpy version => same files.

Writes: raw/fire_events.csv, dims/*.csv, raw/generation_manifest.json
Every record is synthetic. District and parcel codes are invented; governorate names are real.
--firms (optional) takes a NASA FIRMS CSV and calibrates the Jun-Sep month shares and FRP only.
"""
import argparse, hashlib, json, os
import numpy as np
import pandas as pd

YEARS = np.arange(2016, 2026)
YEAR_W = np.array([0.80, 1.15, 0.90, 0.85, 1.00, 1.15, 1.05, 1.20, 0.95, 0.95])
MONTH_W = np.array([.01, .01, .02, .04, .07, .14, .25, .27, .12, .04, .02, .01])

# governorate: code, name, forest weight, centre lat, centre lon (approximate)
GOVS = [("BIZ", "Bizerte", .14, 37.10, 9.60), ("BEJ", "Beja", .14, 36.85, 9.20),
        ("JEN", "Jendouba", .22, 36.65, 8.70), ("KEF", "Le Kef", .12, 36.15, 8.70),
        ("SIL", "Siliana", .12, 36.00, 9.35), ("NAB", "Nabeul", .09, 36.65, 10.70),
        ("ZAG", "Zaghouan", .07, 36.35, 10.05), ("KAS", "Kasserine", .10, 35.30, 8.75)]
VEG = ["aleppo_pine", "cork_oak", "zeen_oak", "maquis", "garrigue", "esparto_steppe", "eucalyptus", "mixed_forest"]
VEG_BETA = np.array([0.45, 0.20, -0.10, 0.35, 0.10, 0.55, 0.15, 0.00])
CAUSES = ["human", "lightning", "unknown"]
SOURCES = ["satellite", "tower", "citizen"]
SRC_BETA = np.array([0.45, -0.15, 0.00])
COLS = ["event_id", "detected_at", "reported_at", "parcel_id", "vegetation_type", "cause",
        "detection_source", "latitude", "longitude", "frp_mw", "confidence_pct",
        "intervention_delay_min", "burned_area_ha"]
DIRTY = {"missing_value": 900, "bad_type": 400, "out_of_period": 400, "bad_coordinates": 600,
         "negative_area": 600, "area_too_large": 200, "delay_out_of_range": 600,
         "unknown_category": 300, "unknown_parcel": 400, "duplicate_event_id": 600}  # per 1,000,000


def build_dims(rng, parcels_per_district=40):
    districts, parcels = [], []
    for code, gname, gw, lat, lon in GOVS:
        for k, (dlat, dlon, share) in enumerate([(0.10, -0.12, .45), (-0.08, 0.02, .33), (0.03, 0.15, .22)], 1):
            did = f"{code}-D{k}"
            districts.append(dict(district_id=did, district_name=f"{gname} district {k}",
                                  governorate_id=code, governorate_name=gname,
                                  weight=gw * share, remoteness=round(float(rng.uniform(0.05, 0.95)), 3),
                                  lat=lat + dlat, lon=lon + dlon))
            for p in range(1, parcels_per_district + 1):
                parcels.append(dict(parcel_id=f"{did}-P{p:03d}", district_id=did,
                                    parcel_area_ha=int(rng.integers(80, 900)),
                                    dominant_vegetation=VEG[int(rng.integers(len(VEG)))],
                                    lat=lat + dlat + float(rng.normal(0, .045)),
                                    lon=lon + dlon + float(rng.normal(0, .055))))
    return pd.DataFrame(districts), pd.DataFrame(parcels)


def firms_calibration(path):
    f = pd.read_csv(path)
    f.columns = [c.lower() for c in f.columns]
    month = pd.to_datetime(f["acq_date"]).dt.month
    summer = np.array([(month == m).sum() for m in (6, 7, 8, 9)], dtype=float)
    weights = MONTH_W.copy()
    if (summer > 0).all():
        weights[5:9] = summer / summer.sum() * MONTH_W[5:9].sum()
    frp = f["frp"].dropna().to_numpy(dtype=float)
    return weights, frp[frp > 0], len(f)


def generate(n, seed, firms=None):
    rng = np.random.default_rng(seed)
    districts, parcels = build_dims(rng)
    month_w, frp_pool, firms_rows = MONTH_W, None, 0
    if firms:
        month_w, frp_pool, firms_rows = firms_calibration(firms)

    year = rng.choice(YEARS, n, p=YEAR_W / YEAR_W.sum())
    month = rng.choice(np.arange(1, 13), n, p=month_w / month_w.sum())
    first = pd.to_datetime(dict(year=year, month=month, day=np.ones(n, int)))
    day = (rng.random(n) * first.dt.days_in_month.to_numpy()).astype(int)
    peak = rng.random(n) < 0.8
    hour = np.where(peak, np.mod(np.rint(rng.normal(14, 3, n)), 24), rng.integers(0, 24, n)).astype(int)
    sec = hour * 3600 + rng.integers(0, 3600, n)
    detected = first + pd.to_timedelta(day, unit="D") + pd.to_timedelta(sec, unit="s")

    dw = districts["weight"].to_numpy()
    d_idx = rng.choice(len(districts), n, p=dw / dw.sum())
    per = len(parcels) // len(districts)
    p_idx = d_idx * per + rng.integers(0, per, n)
    r = districts["remoteness"].to_numpy()[d_idx]

    # detection source depends on district remoteness
    p_sat, p_tow = 0.20 + 0.35 * r, 0.45 - 0.30 * r
    u = rng.random(n)
    src = np.where(u < p_sat, 0, np.where(u < p_sat + p_tow, 1, 2))
    summer = np.isin(month, [6, 7, 8, 9])
    u = rng.random(n)
    p_h = np.where(summer, 0.68, 0.80)
    p_l = np.where(summer, 0.12, 0.04)
    cause = np.where(u < p_h, 0, np.where(u < p_h + p_l, 1, 2))

    dom = parcels["dominant_vegetation"].map({v: i for i, v in enumerate(VEG)}).to_numpy()[p_idx]
    veg = np.where(rng.random(n) < 0.75, dom, rng.integers(0, len(VEG), n))

    night = (hour >= 20) | (hour < 6)
    ln_d = np.log(18) + 0.9 * r + SRC_BETA[src] + 0.20 * night + rng.normal(0, 0.45, n)
    delay = np.clip(np.rint(np.exp(ln_d)), 1, 1440).astype(int)
    ln_a = (np.log(0.25) + VEG_BETA[veg] + 0.55 * np.log(delay / 30) + 0.40 * np.isin(month, [7, 8])
            + rng.normal(0, 1.3, n))
    area = np.clip(np.round(np.exp(ln_a), 2), 0.01, 4999.0)

    lat = parcels["lat"].to_numpy()[p_idx] + rng.normal(0, 0.004, n)
    lon = parcels["lon"].to_numpy()[p_idx] + rng.normal(0, 0.004, n)
    base_frp = rng.choice(frp_pool, n) if frp_pool is not None else rng.lognormal(np.log(12), 0.8, n)
    frp = np.round(base_frp * (1 + 0.1 * np.log1p(area)), 1)
    conf = rng.integers(30, 101, n)
    sat = src == 0
    reported = detected + pd.to_timedelta(delay * 60 + rng.integers(1800, 6 * 3600, n), unit="s")

    order = np.argsort(detected.to_numpy(), kind="stable")
    df = pd.DataFrame({
        "detected_at": detected.dt.strftime("%Y-%m-%d %H:%M:%S"),
        "reported_at": reported.dt.strftime("%Y-%m-%d %H:%M:%S"),
        "parcel_id": parcels["parcel_id"].to_numpy()[p_idx],
        "vegetation_type": np.array(VEG)[veg], "cause": np.array(CAUSES)[cause],
        "detection_source": np.array(SOURCES)[src],
        "latitude": np.char.mod("%.5f", lat), "longitude": np.char.mod("%.5f", lon),
        "frp_mw": np.where(sat, np.char.mod("%.1f", frp), ""),
        "confidence_pct": np.where(sat, conf.astype(str), ""),
        "intervention_delay_min": delay.astype(str),
        "burned_area_ha": np.char.mod("%.2f", area)}).iloc[order].reset_index(drop=True)
    df.insert(0, "event_id", ["FW-%09d" % i for i in range(1, n + 1)])
    return rng, df[COLS], districts, parcels, firms_rows


def inject_dirty(rng, clean, n):
    """Append dirty lines; each one breaks exactly one rule. The clean rows are left untouched."""
    counts = {k: int(round(v * n / 1_000_000)) for k, v in DIRTY.items()}
    total = sum(counts.values())
    bad = clean.iloc[rng.choice(len(clean), total, replace=False)].copy().reset_index(drop=True)
    start, next_id, truth = 0, n + 1, []
    for rule, c in counts.items():
        ix = bad.index[start:start + c]
        start += c
        if rule != "duplicate_event_id":
            bad.loc[ix, "event_id"] = ["FW-%09d" % i for i in range(next_id, next_id + c)]
            next_id += c
        if rule == "missing_value":
            cols = np.array(["parcel_id", "burned_area_ha", "intervention_delay_min", "latitude", "detected_at"])
            pick = rng.integers(0, len(cols), len(ix))
            for j, col in enumerate(cols):
                bad.loc[ix[pick == j], col] = ""
        elif rule == "bad_type":
            bad.loc[ix, "burned_area_ha"] = "n/a"
        elif rule == "out_of_period":
            bad.loc[ix, "detected_at"] = "2031" + bad.loc[ix, "detected_at"].str[4:].str.replace("-02-29", "-02-28")
        elif rule == "bad_coordinates":
            half = len(ix) // 2
            bad.loc[ix[:half], ["latitude", "longitude"]] = "0.00000"
            bad.loc[ix[half:], "latitude"] = "95.00000"
        elif rule == "negative_area":
            bad.loc[ix, "burned_area_ha"] = "-" + bad.loc[ix, "burned_area_ha"]
        elif rule == "area_too_large":
            bad.loc[ix, "burned_area_ha"] = "99999.00"
        elif rule == "delay_out_of_range":
            half = len(ix) // 2
            bad.loc[ix[:half], "intervention_delay_min"] = "-15"
            bad.loc[ix[half:], "intervention_delay_min"] = "10000"
        elif rule == "unknown_category":
            bad.loc[ix, "cause"] = "arson??"
        elif rule == "unknown_parcel":
            bad.loc[ix, "parcel_id"] = "XXX-D9-P999"
        elif rule == "duplicate_event_id":
            # a field report sent twice: same event_id, later reported_at
            later = pd.to_datetime(bad.loc[ix, "reported_at"]) + pd.Timedelta(minutes=7)
            bad.loc[ix, "reported_at"] = later.dt.strftime("%Y-%m-%d %H:%M:%S")
        truth.append((rule, c))
    out = pd.concat([clean, bad], ignore_index=True)
    return out.iloc[rng.permutation(len(out))], dict(truth)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=1_000_000, help="clean rows; dirty lines are added on top")
    ap.add_argument("--seed", type=int, default=3)
    ap.add_argument("--out", default="/data")
    ap.add_argument("--firms", help="optional NASA FIRMS CSV used for calibration only")
    a = ap.parse_args()
    os.makedirs(f"{a.out}/raw", exist_ok=True)
    os.makedirs(f"{a.out}/dims", exist_ok=True)

    rng, clean, districts, parcels, firms_rows = generate(a.rows, a.seed, a.firms)
    full, truth = inject_dirty(rng, clean, a.rows)
    path = f"{a.out}/raw/fire_events.csv"
    full.to_csv(path, index=False, lineterminator="\n")

    districts[["district_id", "district_name", "governorate_id", "governorate_name"]].to_csv(
        f"{a.out}/dims/dim_district.csv", index=False)
    parcels[["parcel_id", "district_id", "parcel_area_ha", "dominant_vegetation"]].to_csv(
        f"{a.out}/dims/dim_parcel.csv", index=False)
    for name, col, values in [("dim_vegetation", "vegetation_type", VEG), ("dim_cause", "cause", CAUSES),
                              ("dim_source", "detection_source", SOURCES)]:
        pd.DataFrame({col: values}).to_csv(f"{a.out}/dims/{name}.csv", index=False)

    sha = hashlib.sha256(open(path, "rb").read()).hexdigest()
    manifest = dict(seed=a.seed, clean_rows=a.rows, dirty_lines=sum(truth.values()), staged_lines=len(full),
                    real_rows=0, firms_calibration_rows=firms_rows, bytes=os.path.getsize(path),
                    sha256=sha, injected=truth, numpy=np.__version__, pandas=pd.__version__)
    json.dump(manifest, open(f"{a.out}/raw/generation_manifest.json", "w"), indent=2)
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
```

## jobs/common.py

```python
"""Shared settings for all FireWatch Spark jobs."""
import os, uuid, datetime as dt
from pyspark.sql import SparkSession

BASE = os.environ.get("FW_BASE", "hdfs://namenode:9000/firewatch")
RUN_ID = os.environ.get("FW_RUN_ID") or dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:4]


def path(*parts):
    return "/".join([BASE, *parts])


def spark_session(app):
    b = (SparkSession.builder.appName(app)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", os.environ.get("FW_SHUFFLE", "8"))
         .config("spark.hadoop.dfs.replication", "2")
         .config("spark.sql.sources.partitionOverwriteMode", "static"))
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    return s


def now():
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0)


def log_run(spark, job, started, rows_out):
    """Append one line per job execution; the governance page reads it."""
    row = [(RUN_ID, job, started, now(), float((now() - started).total_seconds()), int(rows_out),
            spark.sparkContext.master)]
    cols = "run_id string, job string, started_at timestamp, ended_at timestamp, duration_s double, rows_out long, master string"
    spark.createDataFrame(row, cols).coalesce(1).write.mode("append").parquet(path("quality", "job_runs"))


def publish(spark, tmp, final):
    """Swap a fully written directory into place (HDFS rename is a metadata operation)."""
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    src, dst = jvm.org.apache.hadoop.fs.Path(tmp), jvm.org.apache.hadoop.fs.Path(final)
    fs = src.getFileSystem(conf)
    old = jvm.org.apache.hadoop.fs.Path(final + "__old")
    fs.delete(old, True)
    if fs.exists(dst):
        fs.rename(dst, old)
    if not fs.rename(src, dst):
        fs.rename(old, dst)
        raise RuntimeError(f"publish failed: {tmp} -> {final}")
    fs.delete(old, True)
```

## jobs/01_elt_clean.py

```python
"""ELT: raw CSV -> clean events + restricted ignition points + rejects. Idempotent (overwrite)."""
from pyspark.sql import functions as F, types as T, Window
from common import spark_session, path, publish, log_run, now, RUN_ID

RAW_COLS = ["event_id", "detected_at", "reported_at", "parcel_id", "vegetation_type", "cause",
            "detection_source", "latitude", "longitude", "frp_mw", "confidence_pct",
            "intervention_delay_min", "burned_area_ha"]
RAW_SCHEMA = T.StructType([T.StructField(c, T.StringType(), True) for c in RAW_COLS])
REQUIRED = [c for c in RAW_COLS if c not in ("frp_mw", "confidence_pct")]
TS = "yyyy-MM-dd HH:mm:ss"
GRID = 0.05  # degrees; about 5.6 km north-south and 4.5 km east-west at 36 N

started = now()
spark = spark_session("firewatch-01-elt-clean")
raw = spark.read.schema(RAW_SCHEMA).option("header", True).option("enforceSchema", False).csv(path("raw", "events"))


def dim(name):
    return spark.read.option("header", True).csv(path("raw", "dims", f"{name}.csv"))


parcels = dim("dim_parcel").select("parcel_id", "district_id")
veg = [r[0] for r in dim("dim_vegetation").collect()]
causes = [r[0] for r in dim("dim_cause").collect()]
sources = [r[0] for r in dim("dim_source").collect()]

typed = (raw
         .withColumn("detected_ts", F.to_timestamp("detected_at", TS))
         .withColumn("reported_ts", F.to_timestamp("reported_at", TS))
         .withColumn("lat", F.col("latitude").cast("double"))
         .withColumn("lon", F.col("longitude").cast("double"))
         .withColumn("delay_min", F.col("intervention_delay_min").cast("int"))
         .withColumn("area_ha", F.col("burned_area_ha").cast("decimal(10,2)"))
         .join(F.broadcast(parcels.withColumnRenamed("parcel_id", "p_id")), F.col("parcel_id") == F.col("p_id"), "left"))

missing = F.lit(False)
for c in REQUIRED:
    missing = missing | F.col(c).isNull()
bad_type = (F.col("detected_ts").isNull() | F.col("reported_ts").isNull() | F.col("lat").isNull()
            | F.col("lon").isNull() | F.col("delay_min").isNull() | F.col("area_ha").isNull())

# first matching rule wins
reason = (F.when(missing, "missing_value")
          .when(bad_type, "bad_type")
          .when((F.col("detected_ts") < F.lit("2016-01-01").cast("timestamp"))
                | (F.col("detected_ts") >= F.lit("2026-01-01").cast("timestamp")), "out_of_period")
          .when(~F.col("lat").between(30.2, 37.6) | ~F.col("lon").between(7.5, 11.7), "bad_coordinates")
          .when(F.col("area_ha") < 0, "negative_area")
          .when(F.col("area_ha") > 5000, "area_too_large")
          .when(~F.col("delay_min").between(0, 1440), "delay_out_of_range")
          .when(~F.col("vegetation_type").isin(veg) | ~F.col("cause").isin(causes)
                | ~F.col("detection_source").isin(sources), "unknown_category")
          .when(F.col("p_id").isNull(), "unknown_parcel"))
flagged = typed.withColumn("reject_reason", reason)

# duplicates are judged only among otherwise valid lines: keep the earliest field report
w = Window.partitionBy("event_id").orderBy(F.col("reported_ts"), F.col("detected_ts"), F.col("parcel_id"))
ranked = (flagged.filter(F.col("reject_reason").isNull())
          .withColumn("rn", F.row_number().over(w)))
valid = ranked.filter("rn = 1").drop("rn", "p_id", "reject_reason")
dups = ranked.filter("rn > 1").drop("rn").withColumn("reject_reason", F.lit("duplicate_event_id"))
rejects = (flagged.filter(F.col("reject_reason").isNotNull()).select(*RAW_COLS, "reject_reason")
           .unionByName(dups.select(*RAW_COLS, "reject_reason"))
           .withColumn("run_id", F.lit(RUN_ID)))

valid = valid.persist()
events = valid.select(
    "event_id", "detected_ts", "reported_ts",
    F.year("detected_ts").alias("event_year"), F.month("detected_ts").alias("event_month"),
    F.hour("detected_ts").alias("event_hour"),
    "parcel_id", "district_id", "vegetation_type", "cause", "detection_source",
    F.col("frp_mw").cast("double").alias("frp_mw"), F.col("confidence_pct").cast("int").alias("confidence_pct"),
    F.col("delay_min").alias("intervention_delay_min"), F.col("area_ha").alias("burned_area_ha"),
    # protected location: south-west corner of the 0.05 degree cell, as integer cell indexes
    F.floor(F.col("lat") / GRID).cast("int").alias("cell_y"),
    F.floor(F.col("lon") / GRID).cast("int").alias("cell_x"))
points = valid.select("event_id", F.year("detected_ts").alias("event_year"), "district_id",
                      F.col("lat").alias("latitude"), F.col("lon").alias("longitude"))

for df, zone, name in [(events, "clean", "events"), (points, "restricted", "ignition_points")]:
    tmp = path("_tmp", RUN_ID, name)
    df.repartition("event_year").write.mode("overwrite").partitionBy("event_year").parquet(tmp)
    publish(spark, tmp, path(zone, name))
rejects.coalesce(2).write.mode("overwrite").parquet(path("rejects", "events"))

staged = raw.count()
loaded = spark.read.parquet(path("clean", "events")).count()
rej = spark.read.parquet(path("rejects", "events"))
rejected = rej.count()
by_reason = {r["reject_reason"]: r["count"] for r in rej.groupBy("reject_reason").count().collect()}
ORDER = ["missing_value", "bad_type", "out_of_period", "bad_coordinates", "negative_area",
         "area_too_large", "delay_out_of_range", "unknown_category", "unknown_parcel", "duplicate_event_id"]
rules = [(i + 1, r, int(by_reason.get(r, 0)), float(100.0 * by_reason.get(r, 0) / staged), RUN_ID, now())
         for i, r in enumerate(ORDER)]
spark.createDataFrame(rules, "rule_order int, reason string, rejected_lines long, pct_of_staged double, run_id string, run_at timestamp") \
    .coalesce(1).write.mode("overwrite").parquet(path("quality", "dq_rules"))
spark.createDataFrame([(RUN_ID, now(), staged, loaded, rejected, staged == loaded + rejected,
                        bool(100.0 * rejected / staged <= 1.0))],
                      "run_id string, run_at timestamp, staged long, loaded long, rejected long, reconciled boolean, reject_rate_ok boolean") \
    .coalesce(1).write.mode("overwrite").parquet(path("quality", "dq_summary"))

print(f"RECONCILIATION staged={staged} loaded={loaded} rejected={rejected} ok={staged == loaded + rejected}")
for r in ORDER:
    print(f"  {r:22s} {by_reason.get(r, 0)}")
log_run(spark, "01_elt_clean.py", started, loaded)
assert staged == loaded + rejected, "reconciliation failed"
spark.stop()
```

## jobs/02_curated.py

```python
"""Curated star schema (fact + dimensions, no exact coordinates) and post-load quality checks."""
from pyspark.sql import functions as F
from common import spark_session, path, publish, log_run, now, RUN_ID

started = now()
spark = spark_session("firewatch-02-curated")
events = spark.read.parquet(path("clean", "events"))


def dim(name):
    return spark.read.option("header", True).csv(path("raw", "dims", f"{name}.csv"))


d_district = dim("dim_district")
d_parcel = dim("dim_parcel").withColumn("parcel_area_ha", F.col("parcel_area_ha").cast("int"))
d_date = (events.select(F.to_date("detected_ts").alias("date")).distinct()
          .select(F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"), "date",
                  F.month("date").alias("month"), F.year("date").alias("year"),
                  F.month("date").isin(6, 7, 8, 9).alias("is_fire_season")))
fact = events.select(
    "event_id", F.date_format("detected_ts", "yyyyMMdd").cast("int").alias("date_key"),
    "event_year", "event_month", "event_hour", "parcel_id", "district_id", "vegetation_type", "cause",
    "detection_source", F.lit(1).alias("event_count"), "intervention_delay_min",
    (F.col("burned_area_ha") * 100).cast("long").alias("burned_centiha"),
    F.when(F.col("intervention_delay_min") <= 15, "A_le15")
     .when(F.col("intervention_delay_min") <= 30, "B_16_30")
     .when(F.col("intervention_delay_min") <= 60, "C_31_60")
     .otherwise("D_gt60").alias("delay_band"),
    "cell_y", "cell_x")

tmp = path("_tmp", RUN_ID, "fact")
fact.repartition("event_year").write.mode("overwrite").partitionBy("event_year").parquet(tmp)
publish(spark, tmp, path("curated", "fact_fire_event"))
for name, df in [("dim_district", d_district), ("dim_parcel", d_parcel), ("dim_date", d_date)]:
    df.coalesce(1).write.mode("overwrite").parquet(path("curated", name))

f = spark.read.parquet(path("curated", "fact_fire_event"))
n = f.count()
checks = [
    ("null_in_key_or_measure", f.filter(" OR ".join(f"{c} IS NULL" for c in
        ["event_id", "date_key", "parcel_id", "district_id", "intervention_delay_min", "burned_centiha"])).count()),
    ("duplicate_event_id", n - f.select("event_id").distinct().count()),
    ("orphan_parcel", f.join(d_parcel, "parcel_id", "left_anti").count()),
    ("orphan_district", f.join(d_district, "district_id", "left_anti").count()),
    ("orphan_date", f.join(d_date, "date_key", "left_anti").count()),
    ("parcel_district_mismatch", f.join(d_parcel.select("parcel_id", F.col("district_id").alias("d2")), "parcel_id")
        .filter("district_id <> d2").count()),
    ("area_out_of_range", f.filter("burned_centiha < 0 OR burned_centiha > 500000").count()),
    ("delay_out_of_range", f.filter("intervention_delay_min < 0 OR intervention_delay_min > 1440").count()),
    ("exact_coordinate_column", len([c for c in f.columns if c.lower() in ("latitude", "longitude", "lat", "lon")])),
]
spark.createDataFrame([(c, int(v), v == 0, RUN_ID) for c, v in checks],
                      "check_name string, violations long, passed boolean, run_id string") \
    .coalesce(1).write.mode("overwrite").parquet(path("quality", "dq_checks"))
for c, v in checks:
    print(f"CHECK {c:28s} violations={v} {'PASS' if v == 0 else 'FAIL'}")
log_run(spark, "02_curated.py", started, n)
assert all(v == 0 for _, v in checks), "quality gate failed: gold must not be rebuilt"
spark.stop()
```

## jobs/03_gold.py

```python
"""Gold: small aggregates for the dashboard. Only additive measures are stored (counts and sums)."""
from pyspark.sql import functions as F
from common import spark_session, path, publish, log_run, now, RUN_ID

K_MIN = 5  # a map cell with fewer events in a year is not published
started = now()
spark = spark_session("firewatch-03-gold")
f = spark.read.parquet(path("curated", "fact_fire_event")).cache()
dd = spark.read.parquet(path("curated", "dim_district"))

measures = [F.sum("event_count").alias("events"),
            F.sum("burned_centiha").alias("burned_centiha"),
            F.sum("intervention_delay_min").alias("delay_sum_min"),
            F.sum(F.when(F.col("detection_source") == "satellite", 1).otherwise(0)).alias("satellite_events"),
            F.sum(F.when(F.col("delay_band") == "D_gt60", 1).otherwise(0)).alias("late_events")]


def with_names(df):
    return df.join(F.broadcast(dd), "district_id")


tables = {
    "kpi_cube": with_names(f.groupBy("district_id", "event_year", "event_month", "vegetation_type",
                                     "cause", "detection_source").agg(*measures)),
    "delay_hist": f.groupBy("district_id", "event_year", "cause", "detection_source",
                            (F.least(F.floor(F.col("intervention_delay_min") / 10), F.lit(18)) * 10).alias("bin_min"))
                   .agg(F.sum("event_count").alias("events")),
    "hour_month": f.groupBy("district_id", "event_year", "event_month", "event_hour")
                   .agg(F.sum("event_count").alias("events")),
    "parcel_year": f.groupBy("district_id", "parcel_id", "event_year").agg(*measures),
    "map_grid": f.groupBy("district_id", "event_year", "cell_y", "cell_x").agg(*measures[:3])
                 .filter(F.col("events") >= K_MIN),
}

# Q19: district mean = SUM(delay) / SUM(events), plus a split of the gap to the national mean
by_ds = f.groupBy("district_id", "detection_source").agg(F.sum("event_count").alias("n"),
                                                         F.sum("intervention_delay_min").alias("s"))
nat_src = by_ds.groupBy("detection_source").agg((F.sum("s") / F.sum("n")).alias("nat_src_mean"))
tot = by_ds.agg(F.sum("s"), F.sum("n")).first()
national = tot[0] / tot[1]
q19 = (by_ds.join(nat_src, "detection_source").groupBy("district_id")
       .agg(F.sum("n").alias("events"), F.sum("s").alias("delay_sum_min"),
            F.sum(F.when(F.col("detection_source") == "satellite", F.col("n")).otherwise(0)).alias("satellite_events"),
            F.sum(F.col("n") * F.col("nat_src_mean")).alias("expected_sum"))
       .withColumn("mean_delay_min", F.col("delay_sum_min") / F.col("events"))
       .withColumn("satellite_share", F.col("satellite_events") / F.col("events"))
       .withColumn("national_mean_min", F.lit(national))
       .withColumn("mix_effect_min", F.col("expected_sum") / F.col("events") - F.lit(national))
       .withColumn("within_effect_min", F.col("mean_delay_min") - F.col("expected_sum") / F.col("events"))
       .drop("expected_sum"))
tables["q19_district_delay"] = with_names(q19)

tmp = path("_tmp", RUN_ID, "gold")
catalog = []
for name, df in tables.items():
    df.coalesce(1).write.mode("overwrite").parquet(f"{tmp}/{name}")
    rows = spark.read.parquet(f"{tmp}/{name}").count()
    catalog.append((name, "03_gold.py", RUN_ID, now(), rows))
    print(f"GOLD {name:22s} rows={rows}")
dd.coalesce(1).write.mode("overwrite").parquet(f"{tmp}/dim_district")
catalog.append(("dim_district", "03_gold.py", RUN_ID, now(), dd.count()))
spark.createDataFrame(catalog, "table_name string, job string, run_id string, produced_at timestamp, rows long") \
    .coalesce(1).write.mode("overwrite").parquet(f"{tmp}/_catalog")

# every additive gold table must carry the same event total as the fact table
n = f.count()
for name in ["kpi_cube", "delay_hist", "hour_month", "parcel_year", "q19_district_delay"]:
    got = spark.read.parquet(f"{tmp}/{name}").agg(F.sum("events")).first()[0]
    assert got == n, f"{name}: {got} events, fact has {n}"
publish(spark, tmp, path("gold"))
log_run(spark, "03_gold.py", started, sum(c[4] for c in catalog))
spark.stop()
```

## jobs/07_mr_compare.py

```python
"""Compare Spark gold with both MapReduce outputs. Integers only, so the tolerance is zero."""
from pyspark.sql import functions as F
from common import spark_session, path, log_run, now, RUN_ID

started = now()
spark = spark_session("firewatch-07-mr-compare")
sp = spark.read.parquet(path("gold", "q19_district_delay")).select("district_id", F.col("events").alias("spark_events"))
area = (spark.read.parquet(path("gold", "kpi_cube")).groupBy("district_id")
        .agg(F.sum("burned_centiha").alias("spark_centiha")))
wc = spark.read.option("sep", "\t").csv(path("mr", "out_wordcount"),
                                        schema="district_id string, wc_events long")
st = spark.read.option("sep", "\t").csv(path("mr", "out_stats"),
                                        schema="district_id string, mr_events long, mr_centiha long")
res = (sp.join(area, "district_id", "full").join(wc, "district_id", "full").join(st, "district_id", "full")
       .withColumn("match", F.coalesce(
           (F.col("spark_events") == F.col("wc_events")) & (F.col("spark_events") == F.col("mr_events"))
           & (F.col("spark_centiha") == F.col("mr_centiha")), F.lit(False)))
       .withColumn("run_id", F.lit(RUN_ID)).orderBy("district_id"))
res.coalesce(1).write.mode("overwrite").parquet(path("quality", "mr_check"))
res.drop("run_id").show(30, truncate=False)
bad = res.filter(~F.col("match")).count()
t = res.agg(F.sum("spark_events"), F.sum("wc_events"), F.sum("mr_events"),
            F.sum("spark_centiha"), F.sum("mr_centiha")).first()
print(f"TOTAL events spark={t[0]} wordcount={t[1]} custom={t[2]} | centiha spark={t[3]} custom={t[4]} | mismatches={bad}")
# zone sizes are measured here, by the pipeline owner: the dashboard user cannot list protected zones
jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
sizes = []
for zone in ["raw", "clean", "restricted", "rejects", "curated", "gold", "quality", "mr"]:
    hp = jvm.org.apache.hadoop.fs.Path(path(zone))
    fs = hp.getFileSystem(conf)
    sizes.append((zone, int(fs.getContentSummary(hp).getLength()) if fs.exists(hp) else 0, RUN_ID))
spark.createDataFrame(sizes, "zone string, bytes long, run_id string").coalesce(1) \
    .write.mode("overwrite").parquet(path("quality", "zone_sizes"))
log_run(spark, "07_mr_compare.py", started, res.count())
assert bad == 0, "Spark and MapReduce disagree"
spark.stop()
```
