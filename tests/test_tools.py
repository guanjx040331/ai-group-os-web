#!/usr/bin/env python3
"""v3.12 验收：工具市场（注册/适配/权限/限额/流水）。

用法：
    python tests/test_tools.py --base-url http://127.0.0.1:8138
会真访问腾讯行情（fetch_daily 用），所以需要外网；不通时那几项会失败并说明原因。
"""
import argparse
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

PASS = 0
FAIL = 0
BOUNDARY = "----aigosbindary7f3a"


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

    def _send(self, r, raw=False):
        try:
            with OPENER.open(r, timeout=120) as resp:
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
            return sc, {"_text": payload[:300]}

    def req(self, method, path, data=None, raw=False):
        headers = {"cookie": self.cookie} if self.cookie else {}
        body = None
        if data is not None:
            body = json.dumps(data).encode()
            headers["content-type"] = "application/json"
        return self._send(urllib.request.Request(self.base + path, data=body, headers=headers, method=method), raw)

    def form(self, path, fields, raw=False):
        body = urllib.parse.urlencode(fields).encode()
        headers = {"content-type": "application/x-www-form-urlencoded"}
        if self.cookie:
            headers["cookie"] = self.cookie
        return self._send(urllib.request.Request(self.base + path, data=body, headers=headers, method="POST"), raw)

    def upload(self, path, filename, content: bytes, raw=False):
        head = (
            f"--{BOUNDARY}\r\n"
            f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
            "Content-Type: application/json\r\n\r\n"
        ).encode()
        tail = f"\r\n--{BOUNDARY}--\r\n".encode()
        body = head + content + tail
        headers = {"content-type": f"multipart/form-data; boundary={BOUNDARY}",
                   "content-length": str(len(body))}
        if self.cookie:
            headers["cookie"] = self.cookie
        return self._send(urllib.request.Request(self.base + path, data=body, headers=headers, method="POST"), raw)


def make_pack():
    """最小可用项目包：2 只 ETF + 主项目 + 1 条例程。"""
    return {
        "project": {"code": "tooltest", "name": "工具验收项目",
                    "brief": "验证工具市场：抓数、看闸门、看例程状态。",
                    "rules": "只验证机制，不据此下任何交易结论。"},
        "make_primary": True,
        "docs": [{"title": "纪律样例", "category": "纪律", "path": "x.md", "ext": ".md",
                  "size": 10, "excerpt": "验证用，不参与交易。"}],
        "routines": [{"code": "tool_probe", "name": "09:00 工具探针", "at_time": "09:00",
                      "weekdays": "1,2,3,4,5", "checklist": "验证例程状态工具", "grace_minutes": 30}],
        "watchlist": [{"symbol": "sh510050", "name": "50ETF"}, {"symbol": "sh510300", "name": "300ETF"}],
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", required=True)
    a = ap.parse_args()
    c = C(a.base_url)

    print("== 登录与工具清单 ==")
    sc, _ = c.form("/login", {"username": "admin", "password": "admin123"})
    check(sc == 303, "登录", str(sc))
    sc, tl = c.req("GET", "/api/tools")
    codes = [x["code"] for x in (tl.get("items") or [])]
    check(sc == 200 and len(codes) >= 4, "内置工具已注册", f"{sc} {codes}")
    for expect in ("pool_gate", "fetch_daily", "routine_status", "project_brief"):
        check(expect in codes, f"含 {expect}")

    print("== 没有项目时应说清楚，而不是崩 ==")
    sc, r = c.req("POST", "/api/tools/project_brief/run", {})
    check(sc == 400, "无项目时返回 400", f"{sc} {r}")
    check("主项目" in str(r.get("error", "")), "错误里点明缺主项目", str(r.get("error"))[:60])

    print("== 导入项目包 ==")
    sc, _ = c.upload("/admin/projects/import", "pack.json",
                     json.dumps(make_pack(), ensure_ascii=False).encode())
    check(sc == 303, "导入成功（重定向）", f"{sc} {c.last_location}")
    sc, hz = c.req("GET", "/healthz")
    check(hz.get("primary_project") == "工具验收项目", "主项目已就位", str(hz.get("primary_project")))
    check(hz.get("watchlist") == 2, "盯盘 2 只", str(hz.get("watchlist")))

    print("== 内置工具真跑 ==")
    sc, r = c.req("POST", "/api/tools/project_brief/run", {})
    check(sc == 200 and r.get("ok"), "project_brief 跑通", f"{sc} {r}")
    check("工具验收项目" in str(r.get("output", "")), "概况里带项目名")
    check("盯盘 2 只" in str(r.get("output", "")), "概况里带盯盘数", str(r.get("output"))[:120])

    sc, r = c.req("POST", "/api/tools/routine_status/run", {})
    check(sc == 200 and r.get("ok"), "routine_status 跑通", f"{sc} {r}")
    check("工具探针" in str(r.get("output", "")), "例程状态里列出了那条例程")

    sc, r = c.req("POST", "/api/tools/fetch_daily/run", {"limit": "2"})
    check(sc == 200 and r.get("ok"), "fetch_daily 真抓两只", f"{sc} {str(r)[:160]}")
    out = str(r.get("output", ""))
    check("抓取" in out, "抓取结果有可读摘要", out[:80])
    sc, hz2 = c.req("GET", "/healthz")
    check(int(hz2.get("quotes") or 0) > 100, "K线已入库（>100 根）", str(hz2.get("quotes")))

    sc, r = c.req("POST", "/api/tools/pool_gate/run", {})
    if sc == 200:
        check(bool(r.get("ok")), "pool_gate 跑通", str(r)[:120])
        check("阈值" in str(r.get("output", "")), "闸门输出带阈值")
    else:
        # 2 只标的达不到 ≥20 只的门槛，失败但要能读懂为什么
        check("至少" in str(r.get("error", "")) or "≥" in str(r.get("error", "")) or "只有" in str(r.get("error", "")),
              "池闸门拒绝时说清了差什么", str(r.get("error"))[:80])

    print("== 每日限额 ==")
    hz3 = c.req("GET", "/healthz")[1]
    # fetch_daily 上限 3 次/日，刚用掉 1 次，再调 2 次应成功、第 4 次被挡
    ok_calls = 0
    for _ in range(3):
        sc, rr = c.req("POST", "/api/tools/fetch_daily/run", {"limit": "1"})
        if sc == 200:
            ok_calls += 1
        elif sc == 403:
            break
    check(ok_calls >= 2, "额度内可以继续调", f"成功 {ok_calls} 次")
    sc, rr = c.req("POST", "/api/tools/fetch_daily/run", {"limit": "1"})
    check(sc == 403, "超出当日上限被挡（403）", f"{sc} {rr}")
    check("上限" in str(rr.get("error", "")), "挡下时说明到了上限", str(rr.get("error"))[:60])

    print("== 启停 ==")
    sc, r = c.req("POST", "/tools/project_brief/toggle")
    check(sc == 200 and r.get("enabled") is False, "管理员可停用", f"{sc} {r}")
    sc, r2 = c.req("POST", "/api/tools/project_brief/run", {})
    check(sc == 403 and "停用" in str(r2.get("error", "")), "停用后调用被挡且说清原因", f"{sc} {r2}")
    sc, r3 = c.req("POST", "/tools/project_brief/toggle")
    check(sc == 200 and r3.get("enabled") is True, "可再启用", f"{sc} {r3}")

    print("== 注册新工具不用改核心 ==")
    sc, r = c.req("POST", "/admin/tools/import",
                  {"code": "evil_local", "name": "指向本机的坏工具", "kind": "http",
                   "endpoint": "http://127.0.0.1:8138/healthz", "method": "GET"})
    check(sc == 400 and "内网" in str(r.get("detail", "")), "指向本机被拒（SSRF）", f"{sc} {r}")
    sc, r = c.req("POST", "/admin/tools/import",
                  {"code": "evil_meta", "name": "指向元数据的坏工具", "kind": "http",
                   "endpoint": "http://169.254.169.254/latest/meta-data/", "method": "GET"})
    check(sc == 400, "指向云元数据地址被拒", f"{sc} {r}")
    sc, r = c.req("POST", "/admin/tools/import",
                  {"code": "ext_ping", "name": "外部连通性探针", "kind": "http",
                   "endpoint": "https://example.com", "method": "GET",
                   "desc": "验证 http 适配器：注册即生效，不改一行核心代码", "max_calls_per_day": 5})
    check(sc == 201, "合法 http 工具注册成功", f"{sc} {r}")
    sc, tl2 = c.req("GET", "/api/tools")
    got = {x["code"]: x for x in (tl2.get("items") or [])}
    check("ext_ping" in got and got["ext_ping"]["kind"] == "http", "新工具立刻出现在清单里", str(list(got.keys())))

    print("== 页面与流水 ==")
    sc, page = c.req("GET", "/tools", raw=True)
    check(sc == 200 and "工具" in page, "工具页可访问", str(sc))
    sc, page = c.req("GET", "/tools/project_brief", raw=True)
    check(sc == 200 and "最近 15 次调用" in page, "工具详情页含调用历史")
    sc, page = c.req("GET", "/usage", raw=True)
    check("工具调用" in page, "用量页有工具段")
    hz4 = c.req("GET", "/healthz")[1]
    check(int(hz4.get("tool_runs") or 0) >= 5, "调用流水已记账", str(hz4.get("tool_runs")))

    print(f"\n通过 {PASS} 项，失败 {FAIL} 项")
    sys.exit(0 if FAIL == 0 else 1)


if __name__ == "__main__":
    main()
