"""Access-rule tests against a running dashboard.  Usage: python tests/test_rls.py http://localhost:8501
Passwords are read from the same environment variables as the container."""
import os, sys
import requests

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8501"


def session(user, env):
    s = requests.Session()
    r = s.post(f"{BASE}/api/login", json={"username": user, "password": os.environ[env]}, timeout=30)
    assert r.status_code == 200, (user, r.status_code)
    return s


def check(name, cond):
    print(("PASS " if cond else "FAIL ") + name)
    assert cond, name


jen = session("analyst_jen", "FW_PWD_ANALYST_JEN")
gov = session("governance", "FW_PWD_GOVERNANCE")

check("anonymous gets 401", requests.get(f"{BASE}/api/analytics", timeout=30).status_code == 401)
check("wrong password gets 401", requests.post(f"{BASE}/api/login", json={"username": "governance", "password": "x"}, timeout=30).status_code == 401)
check("forged cookie gets 401", requests.get(f"{BASE}/api/me", cookies={"fw_session": "governance.aaa.bbb"}, timeout=30).status_code == 401)
a = jen.get(f"{BASE}/api/analytics", timeout=60).json()
g = gov.get(f"{BASE}/api/analytics", timeout=60).json()
check("district user sees only JEN-D1 parcels", all(r["key"].startswith("JEN-D1-") for r in a["hierarchy"]["rows"]))
check("district user Q19 has only JEN-D1", [r["district_id"] for r in a["q19"]] == ["JEN-D1"])
check("district totals are smaller than national", a["kpis"]["events"] < g["kpis"]["events"])
check("asking for another district gets 403", jen.get(f"{BASE}/api/analytics?district=SIL-D3", timeout=30).status_code == 403)
other = jen.get(f"{BASE}/api/analytics?governorate=SIL", timeout=30).json()
check("another governorate returns nothing", other["kpis"]["events"] == 0)
check("analytics role gets 403 on governance", jen.get(f"{BASE}/api/governance", timeout=30).status_code == 403)
check("governance page opens for governance", gov.get(f"{BASE}/api/governance", timeout=60).status_code == 200)
exact = [c for c in g["grid"] if abs(c["lat"] / 0.05 - round(c["lat"] / 0.05)) > 1e-6]
check("map coordinates are grid corners only", not exact)
check("no latitude or longitude field outside the grid", "latitude" not in str(g) and "longitude" not in str(g))
