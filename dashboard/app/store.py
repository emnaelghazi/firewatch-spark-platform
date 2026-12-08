"""Read-only access to gold/ and quality/ Parquet, through WebHDFS or a local folder (tests)."""
import io, os, time
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import requests

NAMENODE = os.environ.get("FW_NAMENODE", "http://namenode:9870")
HDFS_ROOT = os.environ.get("FW_HDFS_ROOT", "/firewatch")
LOCAL = os.environ.get("FW_LOCAL_LAKE")  # set only for tests outside the cluster
HDFS_USER = os.environ.get("FW_HDFS_USER", "fwdash")
TTL = int(os.environ.get("FW_CACHE_TTL", "30"))
ALLOWED = ("gold/", "quality/")  # the application never opens raw, clean, curated or restricted
_cache = {}


def _url(path, op, **params):
    return requests.Request("GET", f"{NAMENODE}/webhdfs/v1{HDFS_ROOT}/{path}",
                            params={"op": op, "user.name": HDFS_USER, **params}).prepare().url


def _list(path):
    r = requests.get(_url(path, "LISTSTATUS"), timeout=5)
    r.raise_for_status()
    return r.json()["FileStatuses"]["FileStatus"]


def _open(path):
    """The NameNode redirects to a DataNode. If that one is down, ask again and exclude it."""
    excluded, last = [], None
    for _ in range(3):
        params = {"excludedatanodes": ",".join(excluded)} if excluded else {}
        r = requests.get(_url(path, "OPEN", **params), allow_redirects=False, timeout=5)
        if r.status_code != 307:
            r.raise_for_status()
            return r.content
        target = r.headers["Location"]
        try:
            d = requests.get(target, timeout=(2, 15))
            d.raise_for_status()
            return d.content
        except requests.RequestException as exc:
            last = exc
            excluded.append(requests.utils.urlparse(target).netloc)
    raise RuntimeError(f"no DataNode could serve {path}: {last}")


def read_table(name):
    if not name.startswith(ALLOWED) or ".." in name:
        raise PermissionError(name)
    hit = _cache.get(name)
    if hit and time.time() - hit[0] < TTL:
        return hit[1]
    if LOCAL:
        frames = [pq.read_table(p, partitioning=None).to_pandas()
                  for p in sorted((Path(LOCAL) / name).glob("*.parquet"))]
    else:
        frames = [pq.read_table(io.BytesIO(_open(f"{name}/{f['pathSuffix']}"))).to_pandas()
                  for f in _list(name) if f["pathSuffix"].endswith(".parquet")]
    if not frames:
        raise FileNotFoundError(name)
    df = pd.concat(frames, ignore_index=True)
    _cache[name] = (time.time(), df)
    return df


def cluster_health():
    if LOCAL:
        return {"available": False, "note": "local test mode: no NameNode"}
    try:
        def bean(n):
            return requests.get(f"{NAMENODE}/jmx", params={"qry": f"Hadoop:service=NameNode,name={n}"},
                                timeout=5).json()["beans"][0]
        s = bean("FSNamesystemState")
        return {"available": True, "live": s["NumLiveDataNodes"], "dead": s["NumDeadDataNodes"],
                "under_replicated": s["UnderReplicatedBlocks"], "used_bytes": s["CapacityUsed"],
                "total_bytes": s["CapacityTotal"]}
    except Exception as exc:  # the page must still render when HDFS is degraded
        return {"available": False, "note": str(exc)}


def zone_sizes():
    """Logical bytes per zone, measured by jobs/07_mr_compare.py (before replication)."""
    try:
        return records_of(read_table("quality/zone_sizes"))
    except Exception:
        return []


def records_of(df):
    return [{"zone": r.zone, "bytes": int(r.bytes)} for r in df.itertuples()]
