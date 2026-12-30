#!/usr/bin/env python3
"""
v3.10 平台自算验收（要联网抓腾讯行情，所以单独一个文件，不塞进 smoke）。

前提：被测实例以 GATE_MIN_SYMBOLS=5（或更小）启动 —— 只有 5 只样本时才算得出闸门。
    GATE_MIN_SYMBOLS=5 DATABASE_URL=... uvicorn app.main:app --port 8130

用法： python tests/test_selfcalc.py --base-url http://127.0.0.1:8130
"""
import argparse
import json
import sys
import time

import httpx
from urllib.parse import unquote

PASS, FAIL = [], []


def check(name, cond, detail=""):
    if cond:
        PASS.append(name)
        print(f"  ✅ {name}")
    else:
        FAIL.append(f"{name} {detail}")
        print(f"  ❌ {name} {detail}")


def routines(c):
    r = c.get("/api/routines")
    return {it["code"]: it for it in r.json().get("routines", [])} if r.status_code == 200 else {}


def wait_code(c, code, timeout=240):
    t0 = time.time()
    while time.time() - t0 < timeout:
        it = routines(c).get(code) or {}
        if it.get("status") in ("ok", "fail", "timeout"):
            return it
        time.sleep(2)
    return routines(c).get(code) or {}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8130")
    ap.add_argument("--admin-pw", default="admin123")
    args = ap.parse_args()
    base = args.base_url.rstrip("/")
    print(f"目标：{base}\n")

    c = httpx.Client(base_url=base, follow_redirects=False, timeout=90)
    r = c.post("/login", data={"username": "admin", "password": args.admin_pw})
    check("管理员登录", r.status_code == 303, r.status_code)

    pack = {
        "project": {"code": "finance", "name": "个人金融",
                    "brief": "自算验收用", "rules": "纪律：数字必须来自脚本输出"},
        "make_primary": True, "replace_docs": False,
        "watchlist": [{"symbol": s} for s in
                      ("sh510050", "sh510300", "sh510500", "sh518880", "sh512880")],
        "routines": [
            {"code": "platform_fetch", "name": "09:32 平台抓日线", "at_time": "09:32",
             "grace_minutes": 30, "executor": "fetch_daily", "checklist": "抓日线"},
            {"code": "platform_gate", "name": "09:33 平台算池闸门", "at_time": "09:33",
             "grace_minutes": 30, "executor": "gate_calc", "checklist": "算池闸门"},
        ],
    }
    r = c.post("/admin/projects/import",
               files={"file": ("p.json", json.dumps(pack, ensure_ascii=False).encode(),
                               "application/json")}, follow_redirects=False)
    check("导入含清单与自算例程的包", r.status_code == 303, r.status_code)

    rs = routines(c)
    check("两条自算例程都在", "platform_fetch" in rs and "platform_gate" in rs, list(rs))
    fetch_id = (rs.get("platform_fetch") or {}).get("id")
    gate_id = (rs.get("platform_gate") or {}).get("id")

    print("[1] 平台自己抓行情")
    r = c.post(f"/routines/{fetch_id}/run", follow_redirects=False)
    check("抓取例程建单并自执行", "平台正在自算" in unquote(r.headers.get("location", "")),
          r.headers.get("location", "")[:90])
    it = wait_code(c, "platform_fetch")
    check("抓取例程跑完（ok）", it.get("status") == "ok", f"{it.get('status')} {(it.get('report') or '')[:80]}")
    check("报告写明抓了几只、几根K线", "抓取" in (it.get("report") or "") and "根K线" in (it.get("report") or ""),
          (it.get("report") or "")[:100])
    hz = c.get("/healthz").json()
    check("行情真的进库了", (hz.get("quotes") or 0) > 0, hz.get("quotes"))
    check("清单条数对得上", (hz.get("watchlist") or 0) == 5, hz.get("watchlist"))

    print("[2] 平台自己算闸门")
    r = c.post(f"/routines/{gate_id}/run", follow_redirects=False)
    check("闸门例程建单并自执行", "平台正在自算" in unquote(r.headers.get("location", "")),
          r.headers.get("location", "")[:90])
    it2 = wait_code(c, "platform_gate")
    rep = it2.get("report") or ""
    check("闸门例程跑完（ok）", it2.get("status") == "ok", f"{it2.get('status')} {rep[:90]}")
    check("报告有日期与 20 日数值", "池20日" in rep, rep[:110])
    check("报告带阈值与亮灯判定", ("阈值" in rep) and ("亮灯" in rep), rep[:110])
    check("报告带样本口径", "个交易日" in rep, rep[:110])

    print("[3] 单子被平台自己收掉")
    tasks = c.get("/tasks").text
    check("任务列表里有两张自算单", "平台抓日线" in tasks and "平台算池闸门" in tasks)
    page = c.get("/routines").text
    check("例程页显示平台自算标识", "平台自算" in page)

    print("\n" + "=" * 46)
    print(f"通过 {len(PASS)} 项，失败 {len(FAIL)} 项")
    if FAIL:
        for f in FAIL:
            print("   FAIL:", f)
        return 1
    print("全部通过 ✅")
    return 0


if __name__ == "__main__":
    sys.exit(main())
