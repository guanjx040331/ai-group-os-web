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
import sys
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
    check("8 并发派发只有一次真正创建", sorted(created) == [0, 0, 0, 0, 0, 0, 0, 4], created)

    r = admin.get(task_url)
    check("详情页出现 4 个流水线标题",
          all(t in r.text for t in ["需求分析", "方案设计", "执行处理", "检查总结"]))

    # ---------- 顺序 + 结果 + 失败 + 重试 ----------
    print("[5] 子任务顺序 / 产出落库 / 失败留痕 / 重试")

    def subtask_ids():
        r = admin.get(task_url)
        import re
        return [int(x) for x in re.findall(r'data-subtask-id="(\d+)"', r.text)]

    ids = subtask_ids()
    check("拿到 4 个子任务 id", len(set(ids)) == 4, ids)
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

    # 剩下 3、4
    r = admin.post(f"/subtasks/{ids[2]}/start")
    check("第 3 步开始", r.status_code == 200)
    admin.post(f"/subtasks/{ids[2]}/complete", data={"result": "已实现并自测：7 列迁移、8 并发只建 4 条"})
    r = admin.post(f"/subtasks/{ids[3]}/start")
    check("第 4 步开始", r.status_code == 200)
    admin.post(f"/subtasks/{ids[3]}/complete", data={"result": "全部用例通过，无 500"})

    r = admin.get(task_url)
    check("4 步全完成后任务自动「已完成」", "已完成" in r.text)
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
    check("重置成功并清空子任务", r.status_code == 200 and r.json().get("removed") == 4, r.json())
    r = admin.get(f"/tasks/{rid}")
    check("重置后回到待处理", "分发给 AI 执行" in r.text)

    # ---------- 改密 ----------
    print("[10] 修改密码")
    r = member.post("/account/password", data={"old_password": "wrong", "new_password": "newpass123"})
    check("旧密码错 → 拒绝", r.status_code == 303 and "err=" in r.headers.get("location", ""), r.status_code)
    r = member.post("/account/password", data={"old_password": "test123456", "new_password": "newpass123"})
    check("改密成功", r.status_code == 303 and "ok=" in r.headers.get("location", ""), r.status_code)
    c2 = httpx.Client(base_url=base, follow_redirects=False, timeout=30)
    r = c2.post("/login", data={"username": uname, "password": "newpass123"})
    check("新密码可登录", r.status_code == 303 and r.headers.get("location") == "/tasks")
    c3 = httpx.Client(base_url=base, follow_redirects=False, timeout=30)
    r = c3.post("/login", data={"username": uname, "password": "test123456"})
    check("旧密码已失效", r.status_code == 303 and "err=" in r.headers.get("location", ""))

    # ---------- 清理 ----------
    print("[11] 清理与退出")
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
