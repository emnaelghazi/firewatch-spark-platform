"""FireWatch dashboard API. The browser only ever receives aggregates already filtered for its user."""
import json
import os
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from . import security as sec
from . import store

STATIC = Path(__file__).parent / "static"
OPS = Path(os.environ.get("FW_OPS_DIR", "/ops"))
GRID = 0.05
app = FastAPI(title="FireWatch", docs_url=None, redoc_url=None, openapi_url=None)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


class Login(BaseModel):
    username: str
    password: str


def records(df):
    return json.loads(df.to_json(orient="records", date_format="iso"))


@app.exception_handler(FileNotFoundError)
def not_ready(request, exc):
    return JSONResponse({"detail": f"table not built yet: {exc}"}, status_code=503)


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/api/login")
def login(body: Login, request: Request, response: Response):
    ip = request.client.host if request.client else "?"
    if not sec.check_password(body.username, body.password):
        sec.audit(body.username, None, "login", False, ip)
        raise HTTPException(401, "wrong user or password")
    role = sec.ACCOUNTS[body.username][0]
    sec.audit(body.username, role, "login", True, ip)
    response.set_cookie("fw_session", sec.make_cookie(body.username), httponly=True, samesite="strict",
                        max_age=sec.SESSION_SECONDS)
    return {"role": role}


@app.post("/api/logout")
def logout(response: Response):
    response.delete_cookie("fw_session")
    return {}


@app.get("/api/me")
def me(user=Depends(sec.current_user)):
    dims = sec.apply_scope(store.read_table("gold/dim_district"), user)
    cube = sec.apply_scope(store.read_table("gold/kpi_cube"), user)
    return {**user, "districts": records(dims.sort_values("district_id")),
            "years": sorted(int(x) for x in cube.event_year.unique()),
            "vegetation": sorted(cube.vegetation_type.unique()), "causes": sorted(cube.cause.unique()),
            "sources": ["satellite", "tower", "citizen"]}


def kpis(df):
    n = int(df.events.sum())
    return {"events": n, "burned_ha": float(df.burned_centiha.sum()) / 100,
            "mean_delay_min": float(df.delay_sum_min.sum()) / n if n else None,
            "satellite_share": float(df.satellite_events.sum()) / n if n else None,
            "late_share": float(df.late_events.sum()) / n if n else None}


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

    common = dict(event_year=year, cause=cause, detection_source=source)
    cube = table("kpi_cube", event_month=month, vegetation_type=vegetation, **common)
    m = ["events", "burned_centiha", "delay_sum_min", "satellite_events", "late_events"]

    series = cube.groupby(["event_year", "event_month"], as_index=False)[m].sum()
    hist = table("delay_hist", **common).groupby("bin_min", as_index=False).events.sum()
    donut = cube.groupby("detection_source", as_index=False).events.sum()
    causeveg = cube.groupby(["vegetation_type", "cause"], as_index=False)[["events", "burned_centiha"]].sum()
    heat = table("hour_month", event_year=year, event_month=month) \
        .groupby(["event_month", "event_hour"], as_index=False).events.sum()
    grid = table("map_grid", event_year=year).groupby(["cell_y", "cell_x"], as_index=False)[
        ["events", "burned_centiha", "delay_sum_min"]].sum()
    grid = grid.assign(lat=(grid.cell_y * GRID).round(2), lon=(grid.cell_x * GRID).round(2))

    # hierarchy: governorate -> district -> parcel
    if district or (user["scope"] is not None and len(user["scope"]) == 1):
        level = "parcel"
        h = table("parcel_year", event_year=year).groupby("parcel_id", as_index=False)[m].sum() \
            .rename(columns={"parcel_id": "key"}).nlargest(15, "burned_centiha")
        h["label"] = h["key"]
    elif governorate:
        level = "district"
        h = cube.groupby("district_id", as_index=False)[m].sum().rename(columns={"district_id": "key"})
        h["label"] = h["key"]
    else:
        level = "governorate"
        h = cube.groupby(["governorate_id", "governorate_name"], as_index=False)[m].sum() \
            .rename(columns={"governorate_id": "key", "governorate_name": "label"})

    # Q19 view follows the user's scope and the drill selection, over all years
    q19 = table("q19_district_delay").sort_values("mean_delay_min", ascending=False).head(5)
    catalog = store.read_table("gold/_catalog")
    return {"kpis": kpis(cube), "series": records(series), "hist": records(hist), "donut": records(donut),
            "causeveg": records(causeveg), "heat": records(heat), "grid": records(grid[["lat", "lon", "events",
            "burned_centiha", "delay_sum_min"]]), "hierarchy": {"level": level, "rows": records(h)},
            "q19": records(q19), "lineage": records(catalog)}


@app.get("/api/governance")
def governance(user=Depends(sec.current_user)):
    if user["role"] != "governance":
        sec.audit(user["name"], user["role"], "denied governance page", False, "-")
        raise HTTPException(403, "governance role required")

    def maybe(name):
        try:
            return records(store.read_table(f"quality/{name}"))
        except Exception:
            return []

    zones = store.zone_sizes()
    size = {z: 0 for z in ("raw", "clean", "curated")}
    size.update({z["zone"]: z["bytes"] for z in zones})
    # Chapter 10 illustrative prices, platform at 10 times today's data
    tb = 1e12
    storage_tb = sum(size.values()) * 10 / tb
    scan_tb = (size["raw"] + size["clean"] + size["curated"]) * 10 * 30 / tb
    storage, scan = storage_tb * 20, scan_tb * 5
    nodes_on, nodes_job = 3 * 730 * 0.25, 3 * 1 * 30 * 0.25
    q = store.read_table("gold/q19_district_delay")
    total = q.events.sum()
    chargeback = q.assign(share=q.events / total, eur_month=q.events / total * (storage + scan + nodes_on))
    stats = []
    if (OPS / "docker_stats.jsonl").exists():
        stats = [json.loads(x) for x in (OPS / "docker_stats.jsonl").read_text().splitlines() if x.strip()]
    return {"summary": maybe("dq_summary"), "rules": maybe("dq_rules"), "checks": maybe("dq_checks"),
            "runs": sorted(maybe("job_runs"), key=lambda r: r["started_at"], reverse=True)[:12],
            "mr": maybe("mr_check"), "cluster": store.cluster_health(), "zones": zones, "stats": stats,
            "cost": {"storage_tb": storage_tb, "scan_tb": scan_tb, "storage_eur": storage, "scan_eur": scan,
                     "nodes_always_on_eur": nodes_on, "nodes_per_job_eur": nodes_job,
                     "total_always_on_eur": storage + scan + nodes_on,
                     "total_per_job_eur": storage + scan + nodes_job},
            "chargeback": records(chargeback.sort_values("eur_month", ascending=False)[
                ["district_id", "events", "share", "eur_month"]]),
            "access": sec.last_events(),
            "accounts": [{"user": u, "role": a[0], "districts": ", ".join(a[1]) if a[1] else "all"}
                         for u, a in sec.ACCOUNTS.items()]}
