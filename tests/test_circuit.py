#!/usr/bin/env python3
"""v3.11 验收：熔断（Phase 3.5）。连续失败到阈值自动停跑，人工放行后才继续。

用法（实例指向一个必然失败的 AI 地址，例如未启动的 8198 端口）：
    AI_BASE_URL_OVERRIDE=http://127.0.0.1:8198/v1 KIMI_API_KEY=test DEEPSEEK_API_KEY=test \
    TASK_FAIL_STREAK_LIMIT=3 uvicorn app.main:app --port 8135
    python tests/test_circuit.py --base-url http://127.0.0.1:8135
"""
import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

PASS = 0
FAIL = 0


def check(cond, name, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}")
    else:
        FAIL += 1
        print(f"  ❌ {name}  {extra}")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


OPENER = urllib.request.build_opener(_NoRedirect)


class C:
    def __init__(self, base):
        self.base = base.rstrip("/")
        self.cookie = ""
        self.last_location = ""

    def req(self, method, path, data=None, form=False, raw=False):
        headers = {}
        body = None
        if data is not None:
            if form:
                body = urllib.parse.urlencode(data).encode()
                headers["content-type"] = "application/x-www-form-urlencoded"
            else:
                body = json.dumps(data).encode()
                headers["content-type"] = "application/json"
        if self.cookie:
            headers["cookie"] = self.cookie
        r = urllib.request.Request(self.base + path, data=body, headers=headers, method=method)
        try:
            with OPENER.open(r, timeout=40) as resp:
                sc, ck, loc, payload = resp.status, resp.headers.get("set-cookie"), resp.headers.get("location"), resp.read().decode()
        except urllib.error.HTTPError as e:
            sc, ck, loc, payload = e.code, e.headers.get("set-cookie"), e.headers.get("location"), e.read().decode()
        if ck:
            self.cookie = ck.split(";")[0]
        if loc:
            self.last_location = loc
        if raw:
            return sc, payload
        try:
            return sc, json.loads(payload)
        except ValueError:
            return sc, {"_text": payload[:200]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", required=True)
    a = ap.parse_args()
    c = C(a.base_url)

    sc, _ = c.req("POST", "/login", {"username": "admin", "password": "admin123"}, form=True)
    check(sc == 303, "登录", str(sc))

    sc, _ = c.req("POST", "/tasks/create", {"title": "熔断探针", "description": "故意让 AI 调用失败"}, form=True, raw=True)
    m = re.search(r"/tasks/(\d+)", c.last_location or "")
    tid = int(m.group(1)) if m else 0
    check(bool(tid), "建任务", f"loc={c.last_location}")

    print("== 连续失败 ==")
    sc, r = c.req("POST", f"/tasks/{tid}/dispatch")
    check(sc == 200, "首次派发（会失败）", f"{sc} {str(r)[:80]}")
    for i in range(6):
        time.sleep(2.5)
        sc, page = c.req("GET", f"/tasks/{tid}", raw=True)
        if "已熔断" in page:
            break
        c.req("POST", f"/tasks/{tid}/ai-run")
    sc, page = c.req("GET", f"/tasks/{tid}", raw=True)
    check("已熔断" in page, "连续失败到阈值后页面显示已熔断")
    check("连续失败" in page and "放行" in page, "页面给出失败次数与放行入口")

    print("== 熔断拦截 ==")
    sc, r = c.req("POST", f"/tasks/{tid}/ai-run")
    check(sc == 423, "熔断状态下补跑被拒（423）", f"{sc} {r}")
    sc, r2 = c.req("POST", f"/tasks/{tid}/discuss")
    check(sc in (423, 400), "熔断状态下讨论也被拒", f"{sc} {r2}")

    print("== 人工放行 ==")
    sc, r3 = c.req("POST", f"/tasks/{tid}/circuit-reset")
    check(sc == 200 and r3.get("circuit_open") is False, "放行成功", f"{sc} {r3}")
    sc, page2 = c.req("GET", f"/tasks/{tid}", raw=True)
    check("已熔断" not in page2, "放行后页面不再显示熔断")
    sc, r4 = c.req("POST", f"/tasks/{tid}/ai-run")
    check(sc == 200, "放行后可以再跑", f"{sc} {str(r4)[:80]}")

    print(f"\n通过 {PASS} 项，失败 {FAIL} 项")
    sys.exit(0 if FAIL == 0 else 1)


if __name__ == "__main__":
    main()
