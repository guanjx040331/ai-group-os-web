#!/usr/bin/env python3
"""
AI Group OS 验收脚本（可对着本地或线上跑）

本地：
    python tests/test_smoke.py --base-url http://127.0.0.1:8013
线上：
    python tests/test_smoke.py --base-url https://web-production-23886a0b.up.railway.app

注意：会真的建账号、建任务、派发、写结果，最后把自建数据删掉。
线上跑会污染一点真实数据（会自己清理），介意就只跑本地。

依赖：pip install httpx
"""
import argparse
import json
import re
import sys
import time
from urllib.parse import unquote
import threading

import httpx

PASS, FAIL = [], []


def check(name, cond, detail=""):
    if cond:
        PASS.append(name)
        print(f"  ✅ {name}")
    else:
        FAIL.append(f"{name} {detail}")
        print(f"  ❌ {name} {detail}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8013")
    args = ap.parse_args()
    base = args.base_url.rstrip("/")
    stamp = str(int(time.time()))
    admin_pw = "admin123"
    print(f"目标：{base}\n")

    # ---------- 匿名 ----------
    print("[1] 匿名访问")
    anon = httpx.Client(base_url=base, follow_redirects=False, timeout=30)
    r = anon.get("/")
    check("首页 200", r.status_code == 200, r.status_code)
    check("首页未登录显示「立即登录」", "立即登录" in r.text)
    check("首页不出现欢迎语", "欢迎回来" not in r.text)
    r = anon.get("/tasks")
    check("未登录访问 /tasks 跳登录", r.status_code == 303 and "/login" in r.headers.get("location", ""), r.status_code)
    r = anon.get("/healthz")
    check("健康检查 200 且 ok=true", r.status_code == 200 and r.json().get("ok") is True)
    hz = r.json()
    check("healthz 报 persistent 字段（布尔）", isinstance(hz.get("persistent"), bool), hz.get("persistent"))
    check("数据库目录可创建、无报错", hz.get("db_dir_error") == "", hz.get("db_dir_error"))
    r = anon.get("/no-such-page")
    check("404 返回 HTML 页而非裸 JSON", r.status_code == 404 and "404" in r.text)

    # ---------- 登录 ----------
    print("[2] 登录与登录态")
    r = anon.post("/login", data={"username": "admin", "password": "wrong-password"})
    check("密码错误 → 303 回登录页带错误", r.status_code == 303 and "err=" in r.headers.get("location", ""), r.status_code)

    admin = httpx.Client(base_url=base, follow_redirects=False, timeout=30)
    r = admin.post("/login", data={"username": "admin", "password": admin_pw})
    check("登录成功 → 303 /tasks", r.status_code == 303 and r.headers.get("location") == "/tasks", r.status_code)
    cookie = r.headers.get("set-cookie", "")
    check("Cookie 带 HttpOnly/Path=/",
          "httponly" in cookie.lower() and "path=/" in cookie.lower(), cookie[:80])

    r = admin.get("/")
    check("登录后首页显示「欢迎回来」", "欢迎回来" in r.text)
    check("登录后首页不再显示「立即登录」", "立即登录" not in r.text)
    r = admin.get("/tasks")
    check("登录后 /tasks 200", r.status_code == 200)
    check("/tasks 显示当前用户", "当前用户" in r.text or "👤 admin" in r.text)
    r = admin.get("/login")
    check("已登录访问 /login 直接回首页", r.status_code == 303 and r.headers.get("location") == "/", r.status_code)

    # ---------- 注册 ----------
    print("[3] 注册与权限隔离")
    import random
    uname = f"tester{random.randint(1000, 99999)}"
    member = httpx.Client(base_url=base, follow_redirects=False, timeout=30)
    r = member.post("/register", data={"username": uname, "password": "test123456", "password2": "test123456"})
    check("注册成功 → 303 并自动登录", r.status_code == 303, r.status_code)
    r = member.get("/tasks")
    check("新成员看到的是空任务列表", "还没有任务" in r.text)
    r = member.get("/messages")
    check("新成员消息页可访问", r.status_code == 200)

    # ---------- 任务与派发 ----------
    print("[4] 建任务 + 并发派发去重")
    title = f"验收任务-{uname}"
    r = admin.post("/tasks/create", data={"title": title, "description": "验收用，稍后删除", "priority": "2"})
    check("创建任务 → 303 到详情", r.status_code == 303 and "/tasks/" in r.headers.get("location", ""), r.status_code)
    task_url = r.headers["location"].split("?")[0]
    task_id = int(task_url.rstrip("/").split("/")[-1])

    results = []

    def fire():
        c = httpx.Client(base_url=base, follow_redirects=False, timeout=30)
        c.cookies.update(admin.cookies)
        results.append(c.post(f"/tasks/{task_id}/dispatch"))

    threads = [threading.Thread(target=fire) for _ in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    created = [x.json().get("created", 0) for x in results if x.status_code == 200]
    check("8 并发派发只有一次真正创建", sorted(created) == [0, 0, 0, 0, 0, 0, 0, 6], created)
    body = [x.json() for x in results if x.status_code == 200 and x.json().get("created") == 6][0]
    check("派发响应带 auto_run 字段", "auto_run" in body, body)
    if body.get("auto_run") is False:
        check("未配密钥时给出明确提示而非静默", "未配置密钥" in (body.get("warning") or ""), body.get("warning"))

    r = admin.get(task_url)
    check("详情页出现 6 个流水线标题",
          all(t in r.text for t in ["需求分析", "方案设计", "执行处理", "任务执行", "检查总结", "财务审核"]))
    check("财务步骤带 💰 徽标", "💰 财务" in r.text)

    # ---------- 顺序 + 结果 + 失败 + 重试 ----------
    print("[5] 子任务顺序 / 产出落库 / 失败留痕 / 重试")

    def subtask_ids():
        r = admin.get(task_url)
        import re
        return [int(x) for x in re.findall(r'data-subtask-id="(\d+)"', r.text)]

    ids = subtask_ids()
    check("拿到 6 个子任务 id", len(set(ids)) == 6, ids)
    first, second = ids[0], ids[1]

    r = admin.post(f"/subtasks/{second}/start")
    check("跳过第 1 步直接开始第 2 步被拒（400）", r.status_code == 400, r.status_code)

    r = admin.post(f"/subtasks/{first}/start")
    check("第 1 步开始执行", r.status_code == 200 and r.json().get("message") == "started")

    r = admin.post(f"/subtasks/{first}/complete", data={"result": ""})
    check("产出为空 → 拒绝并回详情页带错误", r.status_code == 303 and "err=" in r.headers.get("location", ""), r.status_code)

    r = admin.post(f"/subtasks/{first}/complete", data={"result": "需求清单：登录态、派发、产出、失败四件事"})
    check("第 1 步标记完成", r.status_code == 303)
    r = admin.get(task_url)
    check("产出已显示在页面上", "需求清单：登录态" in r.text)

    r = admin.post(f"/subtasks/{second}/start")
    check("第 2 步开始", r.status_code == 200)
    r = admin.post(f"/subtasks/{second}/fail", data={"error_message": "缺少上游接口文档"})
    check("第 2 步标记失败并回跳", r.status_code == 303 and "err=" in r.headers.get("location", ""), r.status_code)
    r = admin.get(task_url)
    check("失败原因可见", "缺少上游接口文档" in r.text)
    check("失败状态可见", "失败" in r.text)

    r = admin.post(f"/subtasks/{second}/start")
    check("失败可重试 → 返回 retried", r.status_code == 200 and r.json().get("message") == "retried", r.status_code)
    r = admin.get(task_url)
    check("重试次数已记（已重试 1 次）", "已重试 1 次" in r.text)

    r = admin.post(f"/subtasks/{second}/complete", data={"result": "方案：沿用 SQLite 单文件，启动时幂等补列"})
    check("重试后完成第 2 步", r.status_code == 303)

    # 剩下 3、4、5
    r = admin.post(f"/subtasks/{ids[2]}/start")
    check("第 3 步（执行处理）开始", r.status_code == 200)
    admin.post(f"/subtasks/{ids[2]}/complete", data={"result": "已实现并自测：7 列迁移、8 并发只建 4 条"})
    # v3.29：第 4 步是执行员（任务执行）
    r = admin.post(f"/subtasks/{ids[3]}/start")
    check("第 4 步（任务执行）开始", r.status_code == 200)
    admin.post(f"/subtasks/{ids[3]}/complete",
               data={"result": "执行：python scripts/gate_lamp.py 退出码 0，亮灯 8 天，数据 asof 2027-01-01"})
    r = admin.post(f"/subtasks/{ids[4]}/start")
    check("第 5 步（检查总结）开始", r.status_code == 200)
    admin.post(f"/subtasks/{ids[4]}/complete", data={"result": "全部用例通过，无 500"})

    # 第 6 步：财务审核
    r = admin.post(f"/subtasks/{ids[5]}/start")
    check("第 6 步（财务审核）开始", r.status_code == 200)
    admin.post(f"/subtasks/{ids[5]}/complete",
               data={"result": "成本 3 人日、预算未超支、投产比 1.8、无财务风险"})

    r = admin.get(task_url)
    check("6 步全完成后任务自动「已完成」", "已完成" in r.text)
    check("财务产出进入任务汇总", "投产比" in r.text)
    check("任务级产出汇总已生成", "任务最终产出" in r.text)
    check("汇总里包含四步标题",
          "需求清单：登录态" in r.text and "方案：沿用 SQLite" in r.text and "全部用例通过" in r.text)

    # ---------- 消息流水 ----------
    print("[6] 消息流水")
    r = admin.get("/messages")
    for kind in ["任务派发", "子任务开始", "子任务失败", "子任务重试", "子任务完成", "任务完成"]:
        check(f"流水含「{kind}」", kind in r.text)

    # ---------- 权限隔离 ----------
    print("[7] 权限隔离")
    r = member.get(task_url)
    check("他人任务详情被拦（303 带 err）", r.status_code == 303 and "err=" in r.headers.get("location", ""), r.status_code)
    r = member.post(f"/tasks/{task_id}/dispatch")
    check("他人任务派发被拒（403）", r.status_code == 403, r.status_code)
    r = member.post(f"/subtasks/{first}/start")
    check("他人子任务操作被拒（403）", r.status_code == 403, r.status_code)

    # ---------- 转义 ----------
    print("[8] 输入转义（XSS）")
    xss = "<script>alert(1)</script>"
    r = admin.post("/tasks/create", data={"title": xss, "description": xss, "priority": "1"})
    xss_id = int(r.headers["location"].split("?")[0].rstrip("/").split("/")[-1])
    r = admin.get(f"/tasks/{xss_id}")
    check("标题里的脚本被转义", "<script>alert(1)</script>" not in r.text and "&lt;script&gt;" in r.text)
    admin.post(f"/tasks/{xss_id}/delete")

    # ---------- 重置 ----------
    print("[9] 重置派发")
    r = admin.post("/tasks/create", data={"title": "重置测试", "description": "重置用", "priority": "1"})
    rid = int(r.headers["location"].split("?")[0].rstrip("/").split("/")[-1])
    admin.post(f"/tasks/{rid}/dispatch")
    r = admin.get(f"/tasks/{rid}")
    import re
    rid_sub = int(re.findall(r'data-subtask-id="(\d+)"', r.text)[0])
    admin.post(f"/subtasks/{rid_sub}/start")
    r = admin.post(f"/tasks/{rid}/reset")
    check("重置成功并清空子任务", r.status_code == 200 and r.json().get("removed") == 6, r.json())
    r = admin.get(f"/tasks/{rid}")
    check("重置后回到待处理", "分发给 AI 执行" in r.text)

    # ---------- 改密 ----------
    print("[10] 修改密码")
    r = member.post("/account/password", data={"old_password": "wrong", "new_password": "newpass123"})
    check("旧密码错 → 拒绝", r.status_code == 303 and "err=" in r.headers.get("location", ""), r.status_code)
    old_token = member.cookies.get("token")
    r = member.post("/account/password", data={"old_password": "test123456", "new_password": "newpass123"})
    check("改密成功", r.status_code == 303 and "ok=" in r.headers.get("location", ""), r.status_code)
    c2 = httpx.Client(base_url=base, follow_redirects=False, timeout=30)
    r = c2.post("/login", data={"username": uname, "password": "newpass123"})
    check("新密码可登录", r.status_code == 303 and r.headers.get("location") == "/tasks")
    c3 = httpx.Client(base_url=base, follow_redirects=False, timeout=30)
    r = c3.post("/login", data={"username": uname, "password": "test123456"})
    check("旧密码已失效", r.status_code == 303 and "err=" in r.headers.get("location", ""))

    # ---------- v3.1：会话版本 / 限流 / 管理页 / 筛选 ----------
    print("[11] 改密后旧会话立即失效")
    stale = httpx.Client(base_url=base, follow_redirects=False, timeout=30)
    stale.cookies.set("token", old_token or "")
    r = stale.get("/tasks")
    check("改密前的旧 cookie → 跳登录", r.status_code == 303 and "/login" in r.headers.get("location", ""),
          (r.status_code, r.headers.get("location")))
    r = stale.get("/")
    check("旧 cookie 打开首页不显示欢迎语", "欢迎回来" not in r.text)
    r = c2.get("/tasks")
    check("改密时下发的新 cookie 有效", r.status_code == 200, r.status_code)

    print("[12] 登录失败限流")
    victim_name = f"throttle{int(__import__('time').time()) % 100000}"
    reg = httpx.Client(base_url=base, follow_redirects=False, timeout=30)
    r = reg.post("/register", data={"username": victim_name, "password": "throttle123", "password2": "throttle123"})
    check("限流测试账号注册成功", r.status_code == 303 and "ok=" in r.headers.get("location", ""), r.status_code)
    probe = httpx.Client(base_url=base, follow_redirects=False, timeout=30)
    tips = []
    for i in range(5):
        r = probe.post("/login", data={"username": victim_name, "password": "bad-password"})
        tips.append(unquote(r.headers.get("location", "")))
    check("前 4 次失败提示剩余次数", "还可尝试" in tips[0] and "还可尝试 4 次" in tips[0], tips[0])
    check("第 5 次失败提示临时锁定", "临时锁定" in tips[-1], tips[-1])
    r = probe.post("/login", data={"username": victim_name, "password": "throttle123"})
    lock_loc = unquote(r.headers.get("location", ""))
    check("锁定期内即使密码正确也被拦", r.status_code == 303 and "分钟后再试" in lock_loc, lock_loc)
    r = probe.post("/login", data={"username": "admin", "password": admin_pw})
    check("限流只锁该账号，不影响其他账号", r.status_code == 303 and r.headers.get("location") == "/tasks",
          r.headers.get("location"))

    print("[13] Secure Cookie")
    https_cli = httpx.Client(base_url=base, follow_redirects=False, timeout=30,
                             headers={"x-forwarded-proto": "https"})
    r = https_cli.post("/login", data={"username": "admin", "password": admin_pw})
    sc = r.headers.get("set-cookie", "")
    check("https 登录下发 Secure Cookie", "secure" in sc.lower(), sc[:120])
    plain_cli = httpx.Client(base_url=base, follow_redirects=False, timeout=30)
    r = plain_cli.post("/login", data={"username": "admin", "password": admin_pw})
    sc = r.headers.get("set-cookie", "")
    if base.startswith("http://"):
        check("本地 http 登录不带 Secure（否则 localhost 调试登不上）", "secure" not in sc.lower(), sc[:120])
    else:
        # 线上走 Railway 边缘 TLS，代理会一律注入 x-forwarded-proto: https，所以必须带 Secure
        check("线上登录一律带 Secure（代理注入 https）", "secure" in sc.lower(), sc[:120])

    print("[14] 用户管理")
    r = c2.get("/admin/users")
    check("非管理员访问用户管理被拦截", r.status_code == 303 and "err=" in r.headers.get("location", ""), r.status_code)
    html = admin.get("/admin/users").text
    check("管理员用户管理页 200 且列出账号", victim_name in html and "重置密码" in html)
    m = re.search(r"<strong>" + re.escape(victim_name) + r"</strong>.*?/admin/users/(\d+)/reset", html, re.S | re.I)
    check("能定位到目标账号 ID", bool(m))
    vid = int(m.group(1)) if m else 0
    victim_cookie = reg.cookies.get("token")
    r = admin.post(f"/admin/users/{vid}/reset")
    loc = unquote(r.headers.get("location", ""))
    check("重置密码成功并回显新密码", r.status_code == 303 and "新密码" in loc, loc[:100])
    mm = re.search(r"新密码\s+([A-Za-z0-9_\-]+)", loc)
    temp_pw = mm.group(1) if mm else ""
    check("能解析出临时密码", bool(temp_pw), loc[:120])
    v2 = httpx.Client(base_url=base, follow_redirects=False, timeout=30)
    r = v2.post("/login", data={"username": victim_name, "password": temp_pw})
    check("临时密码可登录", r.status_code == 303 and r.headers.get("location") == "/tasks", r.headers.get("location"))
    r = v2.post("/login", data={"username": victim_name, "password": "throttle123"})
    check("旧密码已被重置", r.status_code == 303 and "err=" in r.headers.get("location", ""))
    vstale = httpx.Client(base_url=base, follow_redirects=False, timeout=30)
    vstale.cookies.set("token", victim_cookie or "")
    r = vstale.get("/tasks")
    check("被重置账号的旧 cookie 立即失效", r.status_code == 303 and "/login" in r.headers.get("location", ""), r.status_code)
    r = admin.post(f"/admin/users/{vid}/delete")
    check("删除无任务账号成功", r.status_code == 303 and "ok=" in r.headers.get("location", ""),
          r.headers.get("location"))
    check("删除后名单里没有该账号", victim_name not in admin.get("/admin/users").text)
    r = admin.post("/admin/users/1/delete")
    check("不能删除自己", r.status_code == 303 and "err=" in r.headers.get("location", ""),
          r.headers.get("location"))

    print("[15] 消息按任务筛选")
    r = admin.get(f"/messages?task_id={task_id}")
    check("按任务筛选 200", r.status_code == 200, r.status_code)
    check("筛选结果只含该任务", f"任务#{task_id}" in r.text and "看全部" in r.text)
    r = admin.get("/messages?task_id=999999")
    check("无流水的任务显示空态", "还没有流水记录" in r.text)
    r = admin.get("/messages?task_id=abc")
    check("非法 task_id 不报错", r.status_code == 200, r.status_code)
    r = member.get(f"/messages?task_id={task_id}")
    check("成员看不到别人的任务流水（筛选不绕过权限）", r.status_code == 200 and f"任务#{task_id}" not in r.text)

    print("[15b] v3.5 消息分组 · 未读 · 一键已读")
    r = admin.get("/messages")
    check("消息页有 5 个语义分组",
          all(k in r.text for k in ["全部", "AI 执行", "任务", "步骤", "账号与安全"]))
    r = admin.get("/messages?g=task")
    check("分组筛选 g=task 200", r.status_code == 200, r.status_code)
    check("分组筛选后只剩任务类消息",
          ("任务派发" in r.text or "任务创建" in r.text) and "账号注册" not in r.text)
    r = admin.get("/messages?g=nonsense")
    check("非法分组回退到全部、不报错", r.status_code == 200 and "消息记录" in r.text, r.status_code)
    r = admin.get("/messages")
    check("有未读时页面出现「一键已读」", "一键已读" in r.text and "条未读" in r.text)
    r = admin.post("/messages/read")
    check("一键已读 → 303 带 ok", r.status_code == 303 and "ok=" in r.headers.get("location", ""),
          r.headers.get("location"))
    r = admin.get("/messages")
    check("已读后未读提示消失", "条未读" not in r.text and "一键已读" not in r.text)
    check("已读不删除任何消息", "消息记录" in r.text)

    print("[15c] v3.5 操作日志")
    r = admin.get("/admin/audit")
    check("管理员打开操作日志 200", r.status_code == 200 and "操作日志" in r.text, r.status_code)
    check("审计里能查到登录与建任务", "登录" in r.text and "创建任务" in r.text)
    r = admin.get("/admin/audit?action=" + "创建任务")
    check("按动作筛选生效", r.status_code == 200 and "创建任务" in r.text, r.status_code)
    r = admin.get("/admin/audit?who=nobody-here")
    check("按操作者筛选无结果时给空态", r.status_code == 200 and "还没有操作记录" in r.text, r.status_code)
    r = member.get("/admin/audit")
    check("普通成员被挡在操作日志外", r.status_code == 303 and "err=" in r.headers.get("location", ""),
          r.headers.get("location"))
    r = anon.get("/admin/audit")
    check("匿名访问操作日志跳登录", r.status_code == 303 and "/login" in r.headers.get("location", ""))
    r = admin.get("/tasks")
    check("管理员导航里有「操作日志」入口", 'href="/admin/audit"' in r.text)
    check("成员导航里没有操作日志入口", 'href="/admin/audit"' not in member.get("/tasks").text)

    print("[15d] v3.5 导出")
    import json as _json
    r = admin.get("/export/tasks.csv")
    check("CSV 导出 200", r.status_code == 200, r.status_code)
    check("CSV 是附件且带 UTF-8 BOM", "attachment" in r.headers.get("content-disposition", "")
          and r.content.startswith(b"\xef\xbb\xbf") and "csv" in r.headers.get("content-type", ""),
          r.headers.get("content-type"))
    check("CSV 含中文表头", "任务ID" in r.text)
    admin_rows = [ln for ln in r.text.splitlines() if ln.strip()]
    check("管理员 CSV 含至少一条任务", len(admin_rows) >= 2, f"行数 {len(admin_rows)}")
    r = admin.get("/export/tasks.json")
    check("JSON 导出 200", r.status_code == 200, r.status_code)
    try:
        payload = _json.loads(r.text)
    except Exception as e:
        payload = {}
        check("JSON 可解析", False, str(e))
    else:
        check("JSON 可解析", True)
    check("JSON 含 exported_at 与 tasks 数组",
          isinstance(payload.get("tasks"), list) and "exported_at" in payload,
          list(payload.keys())[:5])
    check("JSON 里子任务带出来", any(t.get("subtasks") for t in payload.get("tasks", [])))
    r = member.get("/export/tasks.csv")
    member_rows = [ln for ln in r.text.splitlines() if ln.strip()]
    check("成员导出只有自己那部分（0 条任务 = 只有表头）", r.status_code == 200 and len(member_rows) == 1,
          f"行数 {len(member_rows)}")
    r = anon.get("/export/tasks.json")
    check("未登录导出跳登录", r.status_code == 303 and "/login" in r.headers.get("location", ""))
    r = admin.get("/admin/audit?action=导出")
    check("导出动作被写进审计", r.status_code == 200 and "导出" in r.text, r.status_code)

    print("[15e] v3.6 看板")
    r = admin.get("/board")
    check("看板 200", r.status_code == 200, r.status_code)
    check("看板有 待处理/已派发/已完成 三列", all(k in r.text for k in ["待处理", "已派发", "已完成"]))
    check("看板能给回列表视图", 'href="/tasks"' in r.text)
    r = anon.get("/board")
    check("匿名看板跳登录", r.status_code == 303 and "/login" in r.headers.get("location", ""))

    print("[15f] v3.6 任务状态切换")
    r = admin.post("/tasks/create", data={"title": "看板状态验收", "description": "只用于状态切换断言", "priority": "2"})
    loc = r.headers.get("location", "")
    mm = re.search(r"/tasks/(\d+)", loc)
    bid = int(mm.group(1)) if mm else 0
    check("建了一张空任务", bid > 0, loc)
    r = member.post(f"/tasks/{bid}/status", data={"status": "completed"})
    check("成员不能改别人的任务状态", r.status_code == 303 and "err=" in r.headers.get("location", ""),
          r.headers.get("location"))
    r = admin.post(f"/tasks/{bid}/status", data={"status": "completed"})
    check("没有子任务的任务可直接标完成", r.status_code == 303 and "ok=" in r.headers.get("location", ""),
          r.headers.get("location"))
    r = admin.get(f"/tasks/{bid}")
    check("详情页状态变为已完成", "已完成" in r.text)
    r = admin.post(f"/tasks/{bid}/status", data={"status": "pending"})
    check("可以重新打开", r.status_code == 303 and "ok=" in r.headers.get("location", ""),
          r.headers.get("location"))
    r = admin.post(f"/tasks/{bid}/status", data={"status": "nonsense"})
    check("非法状态被拒", r.status_code == 303 and "err=" in r.headers.get("location", ""),
          r.headers.get("location"))
    admin.post(f"/tasks/{bid}/delete")

    r = admin.post("/tasks/create", data={"title": "看板未完成验收", "description": "派发但不跑", "priority": "1"})
    mm = re.search(r"/tasks/(\d+)", r.headers.get("location", ""))
    bid2 = int(mm.group(1)) if mm else 0
    admin.post(f"/tasks/{bid2}/dispatch")
    r = admin.post(f"/tasks/{bid2}/status", data={"status": "completed"})
    check("有未完成子任务时拒绝标完成", r.status_code == 303 and "err=" in r.headers.get("location", ""),
          r.headers.get("location"))
    admin.post(f"/tasks/{bid2}/delete")
    check("状态切换写进操作日志", "改任务状态" in admin.get("/admin/audit").text)

    print("[15g] v3.6 统计")
    r = admin.get("/stats")
    check("统计页 200", r.status_code == 200, r.status_code)
    check("统计含关键指标",
          all(k in r.text for k in ["任务总数", "完成率", "平均耗时", "AI 实际调用", "重试次数"]))
    check("管理员看的是全部用户口径", "全部用户" in r.text)
    check("统计页有按引擎分布表", "按引擎分布" in r.text)
    check("统计页有近 7 天趋势", "近 7 天新建任务" in r.text)
    r = member.get("/stats")
    check("成员只看到自己的统计", r.status_code == 200 and "仅你自己" in r.text, r.status_code)
    r = anon.get("/stats")
    check("匿名统计跳登录", r.status_code == 303 and "/login" in r.headers.get("location", ""))
    r = admin.get("/tasks")
    check("导航里有看板与统计入口", 'href="/board"' in r.text and 'href="/stats"' in r.text)

    print("[15h] v3.7 超时提醒")
    r = admin.post("/tasks/create", data={"title": "超时提醒验收", "description": "派发后不跑，等扫描", "priority": "1"})
    mm = re.search(r"/tasks/(\d+)", r.headers.get("location", ""))
    tid = int(mm.group(1)) if mm else 0
    admin.post(f"/tasks/{tid}/dispatch")
    r = admin.post("/admin/timeouts/sweep?sub_minutes=-1&task_minutes=0")
    check("扫出「派发后一步没动」", r.status_code == 200 and r.json().get("created", 0) >= 1, r.text[:120])
    r = admin.post("/admin/timeouts/sweep?sub_minutes=-1&task_minutes=0")
    check("同一个任务不重复提醒", r.status_code == 200 and r.json().get("created") == 0, r.text[:120])
    r = admin.get("/messages")
    check("消息里出现「超时提醒」", "超时提醒" in r.text)
    r = admin.get("/messages?g=alert")
    check("「提醒」分组能单独筛出来", r.status_code == 200 and "超时提醒" in r.text, r.status_code)

    html = admin.get(f"/tasks/{tid}").text
    mm2 = re.search(r"/subtasks/(\d+)/start", html)
    sid = int(mm2.group(1)) if mm2 else 0
    if not sid:
        check("详情页能找到步骤「开始」按钮", False, "没解析到 /subtasks/N/start")
    else:
        r = admin.post(f"/subtasks/{sid}/start")
        check("把第 1 步置为执行中", r.status_code == 200 and r.json().get("message") == "started",
              r.text[:80])
        r = admin.post("/admin/timeouts/sweep?sub_minutes=0&task_minutes=-1")
        check("扫出「步骤卡住」", r.status_code == 200 and r.json().get("created", 0) >= 1, r.text[:120])
        r = admin.post("/admin/timeouts/sweep?sub_minutes=0&task_minutes=-1")
        check("步骤提醒同样不重复", r.status_code == 200 and r.json().get("created") == 0, r.text[:120])

    r = member.post("/admin/timeouts/sweep")
    check("普通成员不能手动扫超时", r.status_code == 303, r.status_code)
    r = anon.post("/admin/timeouts/sweep")
    check("匿名不能手动扫超时", r.status_code == 303 and "/login" in r.headers.get("location", ""),
          r.headers.get("location"))
    r = admin.post("/admin/timeouts/sweep?sub_minutes=abc")
    check("非法阈值参数返回 400", r.status_code == 400, r.status_code)
    admin.post(f"/tasks/{tid}/delete")
    check("超时扫描写进操作日志", "超时扫描" in admin.get("/admin/audit").text)

    # ---------- v3.8 项目层 ----------
    print("[16] 项目层（项目包导入 / 主项目 / 任务归属 / 项目提示注入）")
    BADGE = 'vertical-align:middle">主项目'
    r = admin.get("/projects")
    check("项目页可访问", r.status_code == 200 and ("项目" in r.text), r.status_code)

    def upload(payload, client=None):
        c = client or admin
        return c.post("/admin/projects/import",
                      files={"file": ("pack.json",
                                      json.dumps(payload, ensure_ascii=False).encode(),
                                      "application/json")},
                      follow_redirects=False)

    pack_a = {
        "project": {"code": "acc-main", "name": "验收主线项目",
                    "brief": "这是验收用项目背景。", "rules": "纪律一：先写台账再返回数据。",
                    "source_path": "/tmp/fake"},
        "make_primary": True, "replace_docs": True,
        "docs": [
            {"title": "总控台说明", "category": "文档", "path": "a.md", "ext": "md", "size": 120,
             "excerpt": "总控台正文占位。"},
            {"title": "交易总结账本", "category": "台账", "path": "b.md", "ext": "md", "size": 200,
             "excerpt": "一笔一条，净利等于毛利减佣金。"},
            {"title": "行情数据", "category": "数据", "path": "c.csv", "ext": "csv", "size": 900,
             "excerpt": ""},
        ],
    }
    r = upload(pack_a)
    check("导入项目包返回 303", r.status_code == 303, r.status_code)
    r = admin.get("/projects")
    check("项目出现在列表", "验收主线项目" in r.text)
    check("主项目徽标出现", BADGE in r.text)
    check("资料计数正确（3 篇）", "资料 3 篇" in r.text)
    m = re.search(r'href="/projects/(\d+)"[^>]*>验收主线项目', r.text)
    pid_a = int(m.group(1)) if m else 0
    check("能解析出项目 id", pid_a > 0, pid_a)
    r = admin.get(f"/projects/{pid_a}")
    check("详情页含背景", "这是验收用项目背景" in r.text)
    check("详情页含纪律", "先写台账再返回数据" in r.text)
    check("详情页按类分组", "台账（1）" in r.text and "数据（1）" in r.text)
    check("未收录正文的资料有说明", "只登记了位置" in r.text)

    r = admin.post("/tasks/create", data={"title": "验收-主项目归属", "description": "验证默认挂主项目",
                                          "priority": "1"})
    loc = r.headers.get("location", "")
    tid2 = int(re.search(r"/tasks/(\d+)", loc).group(1)) if "/tasks/" in loc else 0
    r = admin.get(f"/tasks/{tid2}")
    check("新任务默认挂主项目", "验收主线项目" in r.text and "· 主项目" in r.text, r.status_code)

    pack_b = {"project": {"code": "acc-second", "name": "验收副项目", "brief": "副项目背景", "rules": ""},
              "make_primary": False, "replace_docs": True, "docs": []}
    upload(pack_b)
    r = admin.get("/projects")
    m = re.search(r'href="/projects/(\d+)"[^>]*>验收副项目', r.text)
    pid_b = int(m.group(1)) if m else 0
    r = admin.post(f"/projects/{pid_b}/primary", follow_redirects=False)
    check("设为主项目返回 303", r.status_code == 303, r.status_code)
    check("副项目已成为主项目", BADGE in admin.get(f"/projects/{pid_b}").text)
    check("原主项目已摘掉徽标", BADGE not in admin.get(f"/projects/{pid_a}").text)
    # 摘掉之后，没指定项目的任务应落到新主项目
    r = admin.post("/tasks/create", data={"title": "验收-主项目切换后归属", "description": "x", "priority": "1"})
    loc = r.headers.get("location", "")
    tid3 = int(re.search(r"/tasks/(\d+)", loc).group(1)) if "/tasks/" in loc else 0
    check("主项目切换后新任务跟新主项目", "验收副项目" in admin.get(f"/tasks/{tid3}").text)

    r = upload({"project": {"code": ""}})
    check("缺 code 返回 400", r.status_code == 400, r.status_code)
    r = admin.post("/admin/projects/import",
                   files={"file": ("bad.json", b"{not json", "application/json")}, follow_redirects=False)
    check("非法 JSON 返回 400", r.status_code == 400, r.status_code)
    anon = httpx.Client(base_url=base, timeout=30)
    r = upload({"project": {"code": "x"}}, client=anon)
    check("匿名导入被挡（303 跳登录）", r.status_code == 303, r.status_code)
    r = httpx.get(base + "/projects", timeout=30, follow_redirects=False)
    check("匿名访问项目页跳登录", r.status_code == 303, r.status_code)
    check("导入写进操作日志", "导入项目包" in admin.get("/admin/audit").text)
    check("设主项目写进操作日志", "设为主项目" in admin.get("/admin/audit").text)
    admin.post(f"/tasks/{tid3}/delete")
    admin.post(f"/tasks/{tid2}/delete")

    # ---------- v3.9 例程 ----------
    print("[17] 例程（到点建单 / 回填 / 令牌 / 幂等 / 权限）")
    pack_r = {"project": {"code": "acc-routine", "name": "例程验收项目", "brief": "例程测试", "rules": ""},
              "make_primary": True, "replace_docs": True, "docs": [],
              "routines": [
                  {"code": "acc_pre", "name": "09:00 验收自检", "at_time": "09:00",
                   "grace_minutes": 5, "checklist": "跑自检并回填。"},
                  {"code": "acc_eval", "name": "09:05 验收评估", "at_time": "09:05",
                   "grace_minutes": 5, "checklist": "评估并回填。"}]}
    upload(pack_r)
    r = admin.get("/routines")
    check("例程页可访问", r.status_code == 200 and "例程" in r.text, r.status_code)
    check("列出了导入的例程", "09:00 验收自检" in r.text)
    check("例程页显示今日进度", "今天已完成" in r.text)
    m = re.search(r"X-Project-Token: ([a-f0-9]{32})", r.text)
    tok = m.group(1) if m else ""
    check("管理员能看到回填令牌", len(tok) == 32, len(tok))
    m = re.search(r"/routines/(\d+)/run", r.text)
    rid = int(m.group(1)) if m else 0
    check("能解析例程 id", rid > 0, rid)
    r = admin.post(f"/routines/{rid}/run", follow_redirects=False)
    check("立即建单返回 303", r.status_code == 303, r.status_code)
    loc = unquote(r.headers.get("location", ""))
    check("建单回执带任务号", "已建单" in loc, loc[:60])
    r2 = admin.post(f"/routines/{rid}/run", follow_redirects=False)
    loc2 = unquote(r2.headers.get("location", ""))
    check("重复建单被挡（今天已建过）", "已经建过单" in loc2, loc2[:60])
    check("任务列表出现该作业", "09:00 验收自检" in admin.get("/tasks").text)
    payload = {"status": "ok", "summary": "闸门 7/7 通过，八档齐全", "asof": "2026-12-31 09:03"}
    r = httpx.post(f"{base}/api/routines/acc_pre/report",
                   headers={"X-Project-Token": tok}, json=payload, timeout=20)
    check("令牌回填成功", r.status_code == 200 and r.json().get("ok") is True, r.text[:120])
    check("回填后状态为 ok", r.json().get("status") == "ok", r.json().get("status"))
    check("页面显示已回填通过", "已回填·通过" in admin.get("/routines").text)
    r = httpx.post(f"{base}/api/routines/acc_pre/report",
                   headers={"X-Project-Token": tok}, json=payload, timeout=20)
    check("重复回填仍 200（幂等）", r.status_code == 200, r.status_code)
    r = httpx.post(f"{base}/api/routines/acc_pre/report", json=payload, timeout=20)
    check("不带令牌被拒 403", r.status_code == 403, r.status_code)
    r = httpx.post(f"{base}/api/routines/acc_pre/report",
                   headers={"X-Project-Token": "bad"}, json=payload, timeout=20)
    check("令牌错误被拒 403", r.status_code == 403, r.status_code)
    r = httpx.post(f"{base}/api/routines/no_such_job/report",
                   headers={"X-Project-Token": tok}, json=payload, timeout=20)
    check("例程不存在 404", r.status_code == 404, r.status_code)
    r = admin.post(f"/routines/{rid}/toggle", follow_redirects=False)
    check("暂停返回 303", r.status_code == 303, r.status_code)
    check("页面显示已暂停", "已暂停" in admin.get("/routines").text)
    admin.post(f"/routines/{rid}/toggle")
    r = admin.post(f"/routines/{rid}/skip", follow_redirects=False)
    check("今日跳过返回 303", r.status_code == 303, r.status_code)
    check("页面显示今日跳过", "今日跳过" in admin.get("/routines").text)
    check("例程操作写进操作日志", "切换例程" in admin.get("/admin/audit").text)
    check("建单写进消息流水", "例程建单" in admin.get("/messages").text)
    r = member.post(f"/routines/{rid}/toggle", follow_redirects=False)
    check("普通成员不能改例程", r.status_code == 303, r.status_code)
    r = httpx.get(f"{base}/routines", timeout=20, follow_redirects=False)
    check("匿名访问例程页跳登录", r.status_code == 303, r.status_code)

    # ---------- v3.10 自算内核 ----------
    print("[18] 自算内核（盯盘清单 / 平台自算标识）")
    pack_c = {"project": {"code": "acc-main", "name": "验收主线项目",
                          "brief": "这是验收用项目背景。", "rules": "纪律一：先写台账再返回数据。"},
              "watchlist": [{"symbol": "sh510050", "name": "上证50ETF"},
                            {"symbol": "sh510300", "name": "沪深300ETF"}],
              "routines": [
                  {"code": "acc_fetch", "name": "验收抓日线", "at_time": "09:35",
                   "checklist": "抓全部标的日线", "executor": "fetch_daily", "grace_minutes": 30},
                  {"code": "acc_gate", "name": "验收池闸门", "at_time": "09:40",
                   "checklist": "算池等权20日", "executor": "gate_calc", "grace_minutes": 30},
                  {"code": "acc_ext", "name": "验收外部例程", "at_time": "09:45",
                   "checklist": "外部脚本跑", "executor": "", "grace_minutes": 30},
                  {"code": "acc_fresh", "name": "验收行情新鲜度自检", "at_time": "23:59",
                   "checklist": "检查行情新鲜度", "executor": "", "grace_minutes": 30},
              ],
              "replace_docs": False}
    r = upload(pack_c)
    check("带清单与例程的包导入成功", r.status_code == 303, r.status_code)
    hz = admin.get("/healthz").json()
    check("healthz 报盯盘清单条数", hz.get("watchlist") == 2, hz.get("watchlist"))
    check("healthz 报行情条数（初始 0）", hz.get("quotes") == 0, hz.get("quotes"))
    r = admin.get("/routines")
    check("例程页标出「平台自算」", "平台自算" in r.text)
    check("例程页标出「等外部回填」", "等外部回填" in r.text)
    check("自算例程名随包更新（三条）",
          "验收抓日线" in r.text and "验收池闸门" in r.text and "验收外部例程" in r.text)
    upload({"project": {"code": "acc-main", "name": "验收主线项目"}, "replace_docs": False})
    hz = admin.get("/healthz").json()
    check("不带 watchlist 的包不会清空已有清单", hz.get("watchlist") == 2, hz.get("watchlist"))
    check("重导后例程仍在（同名覆盖不丢）", "验收抓日线" in admin.get("/routines").text)

    # ---------- v3.47 自主接入（AI 雷达） ----------
    print("[18b] AI 雷达 / 自主接入")
    r = admin.get("/admin/ai-radar")
    check("AI 雷达页 200", r.status_code == 200, r.status_code)
    check("AI 雷达页写明只支持 OpenAI 兼容", "OpenAI 兼容" in r.text)
    check("AI 雷达页列出做不到的事（不假装有）", "自动发现新 AI" in r.text and "做不到的" in r.text)
    r = admin.post("/admin/ai-radar/add", data={"name": "验收厂商", "vendor": "验收",
                                                "doc_url": "https://example.com/", "notes": "冒烟"})
    check("登记候选返回 303", r.status_code == 303, r.status_code)
    r = admin.get("/admin/ai-radar")
    check("候选出现在雷达里", "验收厂商" in r.text and "待评估" in r.text)
    # v3.48：手机上先看到表单位置，说明卡收到最后并默认折叠
    page = r.text
    check("登记表单排在候选表之前（手机不用先翻长说明）",
          page.find("登记一个候选") < page.find("AI 雷达 · 候选") < page.find("这份功能能做到什么"))
    check("说明卡默认收起（details/summary）",
          "<details>" in page and "手机上默认收起" in page)
    check("接入表单有常见服务预置下拉", "常见服务一键预置" in page and "applyPreset" in page)
    check("预置含 OpenRouter 与真实 base_url", "openrouter.ai/api/v1" in page)
    # v3.49：datalist 在安卓上点了没反应，改成真下拉 + JS 回填
    check("文档地址改成真下拉（不用 dartalist）", "常用文档" in page and "fillDoc" in page and "datalist" not in page)
    check("下拉里是真实文档地址", "https://openrouter.ai/docs/quickstart" in page)
    r = admin.post("/admin/ai-radar/add", data={"name": "只填名字"}, follow_redirects=True)
    check("只填名字也能登记（文档地址非必填）", r.status_code == 200 and "只填名字" in r.text, r.status_code)

    r = admin.post("/admin/ai-radar/1/integrate", data={
        "engine_name": "accvendor", "display": "验收厂商",
        "base_url": "https://api.example.com/v1", "model": "acc-model",
        "api_key": "sk-smoke-1234", "strengths": "验收", "bind_role": ""})
    check("接入返回 303", r.status_code == 303, r.status_code)
    hz = admin.get("/healthz").json()
    check("healthz 引擎数 +1（接入即进表）", hz.get("ai_engines") == 18, hz.get("ai_engines"))
    r = admin.get("/admin/providers")
    check("引擎密钥页出现新引擎", "验收厂商" in r.text and "平台内登记" in r.text)
    check("页面不回显明文密钥", "sk-smoke-1234" not in r.text)
    r = admin.post("/admin/ai-radar/1/integrate", data={
        "engine_name": "accvendor", "display": "验收厂商",
        "base_url": "https://api.example.com/v1", "model": "", "api_key": "x"})
    check("缺模型名被拒（不静默接入）", r.status_code == 303 and "err=" in r.headers.get("location", ""),
          r.headers.get("location", "")[:40])
    r = admin.post("/admin/ai-radar/1/integrate", data={
        "engine_name": "glm", "display": "冒名", "base_url": "https://a.example.com/v1",
        "model": "m", "api_key": "x"})
    check("与内置引擎重名被拒", "err=" in r.headers.get("location", ""))
    r = admin.get("/admin/ai-radar")
    check("接入日志有记录", "登记候选" in r.text and "接入" in r.text)
    r = admin.post("/admin/ai-providers/1/toggle")
    hz = admin.get("/healthz").json()
    check("停用后引擎数回落", r.status_code == 303 and hz.get("ai_engines") == 17, hz.get("ai_engines"))
    admin.post("/admin/ai-providers/1/toggle")
    r = admin.post("/admin/ai-providers/1/delete")
    hz = admin.get("/healthz").json()
    check("删除后引擎数与库都清干净", r.status_code == 303 and hz.get("ai_engines") == 17, hz.get("ai_engines"))

    # ---------- v3.50 一把 Key 挂多个模型 / 接入后自动试调 ----------
    print("[18c] 同 Key 多模型")
    admin.post("/admin/ai-radar/add", data={"name": "第二家", "vendor": "X"})
    page = admin.get("/admin/ai-radar").text
    cid = int(sorted(set(re.findall(r"/admin/ai-radar/(\d+)/integrate", page)))[-1])
    r = admin.post(f"/admin/ai-radar/{cid}/integrate", data={
        "engine_name": "accv2", "display": "第二家", "base_url": "https://api.example.com/v1",
        "model": "acc-model", "api_key": "sk-smoke-4321"})
    check("接入仍返回 303（自动试调失败也放行，只在提示里说）", r.status_code == 303, r.status_code)
    page = admin.get("/admin/ai-radar").text
    check("接入后写了「自动试调」日志", "接入后自动试调" in page)
    pid = int(sorted(set(re.findall(r"/admin/ai-providers/(\d+)/add-model", page)))[-1])
    r = admin.post(f"/admin/ai-providers/{pid}/add-model", data={
        "engine_name": "accv2b", "display": "第二家·另一个模型", "model": "acc-model-2"})
    hz = admin.get("/healthz").json()
    check("用同一把密钥挂新模型 → 引擎数 +1", r.status_code == 303 and hz.get("ai_engines") == 19,
          hz.get("ai_engines"))
    page = admin.get("/admin/ai-radar").text
    check("已接入表有「再挂一个模型」入口", "用同一把密钥再挂一个模型" in page)
    check("新引擎继承同一把密钥（尾号 4321，不用再粘）", page.count("密钥尾号 4321") >= 2)
    check("接入表单有「从剪贴板粘贴」按钮", "从剪贴板粘贴" in page and "pasteKey" in page)
    r = admin.post(f"/admin/ai-providers/{pid}/add-model", data={"engine_name": "accv2c", "model": ""})
    check("挂模型缺模型名被拒", "err=" in r.headers.get("location", ""))
    for p in sorted(set(re.findall(r"/admin/ai-providers/(\d+)/add-model", page))):
        admin.post(f"/admin/ai-providers/{p}/delete")
    hz = admin.get("/healthz").json()
    check("清理两个引擎后回到 17", hz.get("ai_engines") == 17, hz.get("ai_engines"))
    r = anon.get("/admin/ai-radar")
    check("匿名访问 AI 雷达跳登录", r.status_code == 303, r.status_code)

    # ---------- v3.50 / v3.51 批量接入 + 内置引擎也能在平台内填 Key ----------
    print("[18c] 批量接入 / 内置引擎填 Key")
    r = admin.get("/admin/ai-radar")
    check("登记卡里有「一次全接上」入口", "一次全接上" in r.text and "/admin/ai-radar/bulk" in r.text)
    r = admin.get("/admin/providers")
    check("引擎密钥页每行可填 Key", 'action="/admin/providers/kimi/key"' in r.text)
    r = admin.post("/admin/providers/kimi/key", data={"api_key": "abc"})
    check("太短的密钥被挡（不静默存）", "err=" in r.headers.get("location", "")
          and "%E5%AF%86%E9%92%A5%E5%A4%AA%E7%9F%AD" in r.headers.get("location", ""),
          r.headers.get("location", "")[:50])
    n_before = admin.get("/healthz").json().get("ai_engines")
    r = admin.post("/admin/ai-radar/bulk", data={"lines": "kimi | https://api.moonshot.cn/v1 | kimi-k2.6 | sk-smoke-kimi-1234"})
    hz = admin.get("/healthz").json()
    check("批量给内置引擎填 Key 成功", "ok=" in r.headers.get("location", ""), r.headers.get("location", "")[:40])
    check("内置引擎只绑 Key、不新增引擎", hz.get("ai_engines") == n_before, hz.get("ai_engines"))
    check("内置引擎因此变成已配置", "kimi" in hz.get("ai_configured", []), hz.get("ai_configured"))
    r = admin.get("/admin/providers")
    check("页面标明「平台内填写」", "平台内填写" in r.text)
    check("Key 明文不回显", "sk-smoke-kimi-1234" not in r.text)
    r = admin.post("/admin/ai-radar/bulk", data={"lines": "badlineonly"})
    check("批量里写错的行会点名报错", "err=" in r.headers.get("location", ""))
    r = admin.post("/admin/ai-radar/bulk", data={"lines": "\n\n"})
    check("空批次被挡", "err=" in r.headers.get("location", ""))

    # ---------- v3.52 任务完成自动沉淀项目资料（补 P0 衔接缺口） ----------
    print("[18d] 任务产出 → 项目资料沉淀")
    pid, n_before = 0, 0
    for cand in re.findall(r'href="/projects/(\d+)"', admin.get("/projects").text):
        pg = admin.get(f"/projects/{cand}").text
        m = re.search(r"任务产出（(\d+)）", pg)
        if m and int(m.group(1)) > 0:
            pid, n_before = int(cand), int(m.group(1))
            break
    check("项目页出现「任务产出」分组（跑完自动沉淀）", n_before > 0, (pid, n_before))

    tid = 0
    for cand in re.findall(r'href="/tasks/(\d+)"', admin.get("/tasks").text):
        tp = admin.get(f"/tasks/{cand}").text
        if "已沉淀到项目资料" in tp:
            tid = int(cand)
            break
    check("已完成任务页显示已沉淀状态", tid > 0, tid)
    r = admin.post(f"/tasks/{tid}/settle")
    check("手动补沉淀返回 303", r.status_code == 303, r.status_code)
    m3 = re.search(r"任务产出（(\d+)）", admin.get(f"/projects/{pid}").text)
    n_after = int(m3.group(1)) if m3 else -1
    check("重复沉淀不重复建（幂等）", n_after == n_before, (n_before, n_after))

    # ---------- v3.53 例程执行器看板 ----------
    print("[18e] 例程执行器看板")
    r = admin.get("/routines/dashboard")
    check("看板页 200", r.status_code == 200, r.status_code)
    check("看板区分平台自算/等外部回填", "平台自算" in r.text and "等外部回填" in r.text)
    check("看板写明耗时口径（建单→回填）", "建单 → 回填" in r.text or "建单→回填" in r.text)
    check("看板有近 7 天列", "近7天" in r.text)
    r = admin.get("/routines")
    check("例程页有看板入口", "/routines/dashboard" in r.text)
    dash = admin.get("/routines/dashboard").text
    all_ids = {int(x) for x in re.findall(r"/routines/(\d+)/toggle", admin.get("/routines").text)}
    auto_ids = {int(x) for x in re.findall(r"/routines/(\d+)/run-now", dash)}
    ext_ids = all_ids - auto_ids
    auto_id = sorted(auto_ids)[0] if auto_ids else 0
    ext_id = sorted(ext_ids)[0] if ext_ids else 0
    check("看板里能分出平台自算/等外部回填两类", auto_id > 0 and ext_id > 0, (sorted(auto_ids), sorted(ext_ids)))
    r = admin.post(f"/routines/{ext_id}/run-now")
    check("外部回填的例程不给「立即跑」（明说替不了）",
          "err=" in r.headers.get("location", "") and "%E5%A4%96%E9%83%A8%E5%9B%9E%E5%A1%AB" in r.headers.get("location", ""),
          r.headers.get("location", "")[:40])
    r = admin.post(f"/routines/{ext_id}/nudge")
    check("催办只写平台提醒并返回 303", r.status_code == 303 and "ok=" in r.headers.get("location", ""),
          r.status_code)
    r = admin.post(f"/routines/{auto_id}/run-now")
    check("平台自算的例程可立即补跑", r.status_code == 303 and "ok=" in r.headers.get("location", ""),
          r.headers.get("location", "")[:40])
    r = anon.get("/routines/dashboard")
    check("匿名看板跳登录", r.status_code == 303, r.status_code)

    # ---------- v3.54 执行员默认豆包 + 绑了没配密钥的岗位标红 ----------
    print("[18f] 岗位绑定诊断")
    r = admin.get("/admin/providers")
    check("绑定表标红「绑了但没配密钥」", "还没有可用密钥" in r.text)
    check("绑定表有一键清理入口", "/admin/agents/unbind-unconfigured" in r.text)
    check("新库执行员默认豆包", '<option value="doubao" selected>' in r.text)
    r = admin.post("/admin/agents/unbind-unconfigured")
    check("一键解绑返回 303", r.status_code == 303 and "ok=" in r.headers.get("location", ""), r.status_code)
    r2 = admin.post("/admin/agents/unbind-unconfigured")
    check("再点一次是 0 条（幂等、不误伤）", "%E4%B8%8D%E7%94%A8%E6%94%B9" in r2.headers.get("location", ""),
          r2.headers.get("location", "")[:40])
    r3 = admin.get("/admin/providers")
    check("解绑后显示走主备池", "按主备顺序自动选" in r3.text)

    # ---------- v3.55 停用但保留密钥 ----------
    print("[18g] 引擎停用（保留 Key）")
    r = admin.post("/admin/engines/no_such_engine/mute", data={"on": "1"})
    check("停用不存在的引擎被挡", "err=" in r.headers.get("location", ""), r.status_code)
    r = admin.post("/admin/engines/glm/mute", data={"on": "1", "reason": "旧Key过期"},
                   follow_redirects=False)
    check("停用 glm 返回 303", r.status_code == 303, r.status_code)
    r = admin.get("/admin/providers")
    check("页面出现「已停用」标记", "⏸ 已停用" in r.text)
    check("页面显示停用原因", "旧Key过期" in r.text)
    check("页面有「重新启用」入口", "/admin/engines/glm/mute" in r.text and "重新启用" in r.text)
    r = admin.get("/healthz")
    check("/healthz 的 ai_muted 里有 glm", "glm" in r.json().get("ai_muted", []),
          r.json().get("ai_muted"))
    # 停用必须真的挡住路由（不能只是页面显示停用、背后照用）：
    # /admin/providers 顶部「已配置 x 家」与 healthz 的 ai_configured 都要把它排除
    r = admin.get("/healthz")
    check("停用后不进 ai_configured", "glm" not in r.json().get("ai_configured", []),
          r.json().get("ai_configured"))
    r = admin.post("/admin/engines/glm/mute", data={"on": "0"}, follow_redirects=False)
    check("重新启用返回 303", r.status_code == 303, r.status_code)
    r = admin.get("/healthz")
    check("/healthz 的 ai_muted 清空", r.json().get("ai_muted") == [], r.json().get("ai_muted"))
    r = admin.get("/admin/providers")
    check("页面不再标停用", "⏸ 已停用" not in r.text)

    # ---------- v3.56 出网探针 + 更多例程改平台自算 ----------
    print("[18h] 出网探针与自算判定")
    r = admin.get("/healthz")
    eg = r.json().get("egress") or {}
    check("/healthz 带 egress 字段", "ok" in eg and "host" in eg, eg)
    check("egress 报的是行情源主机", eg.get("host") == "proxy.finance.qq.com", eg.get("host"))
    d = admin.get("/routines/dashboard")
    check("看板有「平台能接的手动活」面板", "平台能接的手动活" in d.text)
    check("看板对替不了的例程写明理由", "平台替不了" in d.text)
    check("面板把能接的/替不了的分开列", "能接的" in d.text and "接不了的" in d.text)
    from urllib.parse import unquote as _uq
    ids_sc = re.findall(r"/routines/(\d+)/selfcompute", d.text)
    check("能接的例程给了「改成平台自算」按钮", bool(ids_sc), ids_sc)
    good = 0
    for i in ids_sc:
        rr = admin.post(f"/routines/{i}/selfcompute", follow_redirects=False)
        loc = _uq(rr.headers.get("location", ""))
        if "已改成平台自算" in loc:
            good = int(i)
            break
    check("至少有一条例程能一键改成平台自算", good > 0, ids_sc)
    d2 = admin.get("/routines/dashboard")
    check("改完显示平台自算 · quote_fresh", "平台自算 · quote_fresh" in d2.text or
          "平台自算 · fetch_daily" in d2.text or "平台自算 · gate_calc" in d2.text)
    if good:
        rr = admin.post(f"/routines/{good}/selfcompute", follow_redirects=False)
        check("再改一次不重复改（已经是）", "已经是" in _uq(rr.headers.get("location", "")),
              _uq(rr.headers.get("location", ""))[:60])
        rr = admin.post(f"/routines/{good}/run-now", follow_redirects=False)
        check("点立即跑有明确回话（不静默）", "location" in {k.lower() for k in rr.headers.keys()},
              rr.status_code)

    # ---------- v3.57 手动指定执行器（判定猜不中时的出口） ----------
    print("[18i] 手动指定执行器")
    d = admin.get("/routines/dashboard").text
    check("每条例程都有「指定执行器」入口", "指定执行器" in d)
    ids = re.findall(r'/routines/(\d+)/executor', d)
    check("执行器表单个数 ≥ 例程数", len(ids) >= len(re.findall(r'/routines/(\d+)/toggle',
                                                          admin.get("/routines").text)))
    rid_x = int(ids[0]) if ids else 0
    r = admin.post(f"/routines/{rid_x}/executor", data={"executor": "no_such"}, follow_redirects=False)
    check("无效执行器被挡", "err=" in r.headers.get("location", ""), r.status_code)
    # 找一个当前是「等外部回填」的例程
    rows = re.findall(r'/routines/(\d+)/executor', d)
    target = None
    for i in rows:
        t = admin.get("/routines/dashboard").text
        if f'/routines/{i}/run-now' not in t:
            target = int(i); break
    if target:
        r = admin.post(f"/routines/{target}/executor", data={"executor": "gate_calc"},
                       follow_redirects=False)
        check("手动指定 gate_calc 返回 303", r.status_code == 303, r.status_code)
        check("改完出现在平台自算里", "平台自算 · gate_calc" in admin.get("/routines/dashboard").text)
        r = admin.post(f"/routines/{target}/executor", data={"executor": "gate_calc"},
                       follow_redirects=False)
        check("再存一次是「本来就是」，不重复写", "%E6%9C%AC%E6%9D%A5%E5%B0%B1%E6%98%AF" in
              r.headers.get("location", ""), r.headers.get("location", "")[:60])
        r = admin.post(f"/routines/{target}/executor", data={"executor": ""}, follow_redirects=False)
        check("选空 = 改回等外部回填", r.status_code == 303, r.status_code)
        t = admin.get("/routines/dashboard").text
        k = t.find(f'/routines/{target}/executor')
        win = t[max(0, k - 900):k]
        check("改回后这一条不再是平台自算", "平台自算 · " not in win, win[-120:])

    # ---------- 清理 ----------
    print("[19] 清理与退出")
    r = admin.post(f"/tasks/{task_id}/delete")
    check("删除任务成功", r.status_code == 303 and "ok=" in r.headers.get("location", ""), r.status_code)
    admin.post(f"/tasks/{rid}/delete")
    r = admin.get("/logout")
    check("退出返回 303 并清 Cookie",
          r.status_code == 303 and 'token=""' in r.headers.get("set-cookie", "") or "max-age=0" in r.headers.get("set-cookie", "").lower(),
          r.headers.get("set-cookie", "")[:80])
    r = admin.get("/tasks")
    check("退出后 /tasks 跳登录", r.status_code == 303)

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
