#!/usr/bin/env python3
"""
v3.11 验收：共享黑板 + 结构化讨论 + 主持人定稿 + token 记账 + 预算硬顶 + 熔断。

不碰真密钥：应用实例以 AI_BASE_URL_OVERRIDE 指向 tests/mock_ai.py 起。
    python tests/mock_ai.py 8199
    python tests/test_discuss.py --base-url http://127.0.0.1:8133
"""
import argparse
import json
import sys
import time
import urllib.error
import urllib.request

PASS = 0
FAIL = 0


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """不让 urllib 自动跟 303：我们要自己看 Location 和 Set-Cookie。"""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


OPENER = urllib.request.build_opener(_NoRedirect)


def check(cond, name, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}")
    else:
        FAIL += 1
        print(f"  ❌ {name}  {extra}")


class C:
    def __init__(self, base):
        self.base = base.rstrip("/")
        self.cookie = ""
        self.last_location = ""

    def req(self, method, path, data=None, form=False, raw=False):
        url = self.base + path
        body = None
        headers = {}
        if data is not None:
            if form:
                body = urllib.parse.urlencode(data).encode()
                headers["content-type"] = "application/x-www-form-urlencoded"
            else:
                body = json.dumps(data).encode()
                headers["content-type"] = "application/json"
        if self.cookie:
            headers["cookie"] = self.cookie
        r = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with OPENER.open(r, timeout=30) as resp:
                sc = resp.status
                sc_cookie = resp.headers.get("set-cookie")
                self.last_location = resp.headers.get("location") or ""
                payload = resp.read().decode()
        except urllib.error.HTTPError as e:
            sc = e.code
            sc_cookie = e.headers.get("set-cookie")
            self.last_location = e.headers.get("location") or ""
            payload = e.read().decode()
        if sc_cookie:
            self.cookie = sc_cookie.split(";")[0]
        if raw:
            return sc, payload
        try:
            return sc, json.loads(payload)
        except ValueError:
            return sc, {"_text": payload[:300]}


import urllib.parse  # noqa: E402  (上面 req 用到，放在这里避免顺序问题)


def _tid(location: str):
    """从 /tasks/12?ok=... 里取任务号。"""
    import re
    m = re.search(r"/tasks/(\d+)", location or "")
    return int(m.group(1)) if m else 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", required=True)
    ap.add_argument("--budget-only", action="store_true", help="只验预算硬顶（实例需以极小 MONTHLY_TOKEN_BUDGET 起）")
    a = ap.parse_args()
    c = C(a.base_url)

    print("== 登录 ==")
    sc, _ = c.req("POST", "/login", {"username": "admin", "password": "admin123"}, form=True)
    check(sc in (200, 303), "管理员登录", f"status={sc}")
    sc, hz = c.req("GET", "/healthz")
    check(hz.get("version", "").startswith("v3"), "版本 v3.11+", hz.get("version"))
    check("discussions" in hz and "token_usage" in hz, "healthz 带 discussions/token_usage", str(list(hz.keys())))

    if a.budget_only:
        print("== 预算硬顶（本实例以极小的 MONTHLY_TOKEN_BUDGET 启动）==")
        sc, u = c.req("GET", "/api/usage")
        check(sc == 200, "/api/usage 可读", str(sc))
        check(u.get("month", {}).get("blocked") is False, "开跑前还没超（0 < 上限）", str(u.get("month")))

        # 先让第一段讨论把额度烧过线
        sc, _ = c.req("POST", "/tasks/create", {"title": "烧额度任务", "description": "把本月额度用掉"}, form=True, raw=True)
        ta = _tid(c.last_location)
        sc, r = c.req("POST", f"/tasks/{ta}/discuss")
        check(sc == 200, "额度未超时讨论允许启动", f"{sc} {r}")
        for _ in range(20):
            time.sleep(1.5)
            sc2, u2 = c.req("GET", "/api/usage")
            if u2.get("month", {}).get("blocked"):
                break
        check(u2.get("month", {}).get("blocked") is True, "跑着跑着超了上限（blocked=true）", str(u2.get("month")))
        check(int(u2.get("month", {}).get("used") or 0) > 1, "已用量真的涨上去", str(u2.get("month")))

        # 超线之后：新任务一进门就被拦
        sc, _ = c.req("POST", "/tasks/create", {"title": "预算拦截探针", "description": "验证超预算后不再派发"}, form=True, raw=True)
        tid = _tid(c.last_location)
        check(bool(tid), "建任务", f"loc={c.last_location}")
        sc, r = c.req("POST", f"/tasks/{tid}/dispatch")
        check(sc == 429, "超预算派发被拦（429）", f"{sc} {r}")
        check("MONTHLY_TOKEN_BUDGET" in str(r.get("detail", "")), "拦下的理由点名了预算变量", str(r.get("detail"))[:100])
        sc, r2 = c.req("POST", f"/tasks/{tid}/discuss")
        check(sc == 429, "超预算讨论同样被拦（429）", f"{sc} {r2}")

        # 放弃度那个任务：讨论应停在半路，且留下中止原因
        sc, d = c.req("GET", f"/api/discussions?task_id={ta}")
        items = d.get("items") or []
        check(not any(x["stage"] == "final" for x in items), "超预算的讨论没有硬跑到定稿", f"{len(items)} 条")
        page = ""
        for _ in range(8):                      # 中止留痕是在下一阶段开始前写的，给它几秒
            time.sleep(1.5)
            _, page = c.req("GET", "/messages", raw=True)
            if "MONTHLY_TOKEN_BUDGET" in page:
                break
        check("MONTHLY_TOKEN_BUDGET" in page, "消息流水里留了预算中止的痕迹")
        done()
        return

    print("== 建任务 → 讨论 ==")
    sc, _ = c.req("POST", "/tasks/create", {"title": "讨论模式验收任务", "description": "验证黑板、隔离、定稿、记账"}, form=True, raw=True)
    tid = _tid(c.last_location)
    check(sc in (200, 303) and tid, "建任务", f"{sc} loc={c.last_location}")
    sc, r = c.req("POST", f"/tasks/{tid}/discuss")
    check(sc == 200 and r.get("auto_run") is True, "启动讨论", f"{sc} {r}")

    print("== 等讨论跑完 ==")
    items = []
    for _ in range(40):
        time.sleep(1.2)
        sc, d = c.req("GET", f"/api/discussions?task_id={tid}")
        items = d.get("items") or []
        if any(x["stage"] == "final" for x in items):
            break
    check(bool(items), "有发言落库", f"count={len(items)}")

    stages = {}
    for x in items:
        stages.setdefault(x["stage"], []).append(x)
    check(len(stages.get("understand", [])) >= 5, "理解轮每岗一条", f"{len(stages.get('understand', []))}")
    check(len(stages.get("debate", [])) >= 5, "争议轮每岗一条", f"{len(stages.get('debate', []))}")
    check(len(stages.get("consensus", [])) >= 5, "共识轮每岗一条", f"{len(stages.get('consensus', []))}")
    check(len(stages.get("final", [])) == 1, "定稿只有一条", f"{len(stages.get('final', []))}")

    # 岗位频道隔离：争议轮是私下频道，理解/共识是公开的
    deb = stages.get("debate", [])
    check(all(x["visibility"].startswith("role:") for x in deb), "争议轮全走本岗频道", str([x["visibility"] for x in deb]))
    vis_set = {x["visibility"] for x in deb}
    check(len(vis_set) == 6 and all(v.startswith("role:") for v in vis_set)
          and "role:executor" in vis_set,
          "6 个岗位各一个独立频道（含执行员）", str(sorted(vis_set)))
    check(all(x["visibility"] == "public" for x in stages.get("understand", [])), "理解轮公开可见")
    check(all(x["visibility"] == "public" for x in stages.get("consensus", [])), "共识轮公开可见")

    fin = (stages.get("final") or [{}])[0]
    check(fin.get("speaker") == "platform", "定稿人=平台", str(fin.get("speaker")))
    check(fin.get("decided_by") == "platform", "定稿标记 decided_by=platform", str(fin.get("decided_by")))
    fc = fin.get("content") or ""
    check("平台定稿" in fc, "定稿正文自报是平台合成")
    for kw in ("方案与取舍", "成本与预算", "验收结论"):
        check(kw in fc, f"定稿按岗位分区含「{kw}」")

    print("== 任务收口 ==")
    sc, task = c.req("GET", f"/tasks/{tid}")
    check(sc in (200, 303), "任务页可访问", str(sc))
    sc, api = c.req("GET", "/api/usage")
    m = api.get("month", {})
    check(int(m.get("used") or 0) > 0, "本月 token 已记账", str(m))
    check(api.get("finance_cap", 0) >= 200, "财务单步上限存在", str(api.get("finance_cap")))

    print("== 用量页 ==")
    sc, page = c.req("GET", "/usage", raw=True)
    check(sc == 200 and "按引擎" in page, "用量页渲染", str(sc))
    check("按步骤" in page, "用量页有按步骤拆分")

    # 记账口径：mock 返回了 usage，应当全是"实"而不是"估"
    sc, u2 = c.req("GET", "/api/usage")
    check("by_engine" in u2 and len(u2["by_engine"]) >= 1, "按引擎有数据", str(u2.get("by_engine")))

    print("== 幂等与互斥 ==")
    sc, r3 = c.req("POST", f"/tasks/{tid}/discuss")
    check(sc in (400, 409, 423), "已完成的任务不能重复开讨论", f"{sc} {str(r3)[:80]}")

    done()


def done():
    print(f"\n通过 {PASS} 项，失败 {FAIL} 项")
    sys.exit(0 if FAIL == 0 else 1)


if __name__ == "__main__":
    main()
