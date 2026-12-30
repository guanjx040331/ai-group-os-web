#!/usr/bin/env python3
"""
AI 执行链验收（独立脚本，指向"已配密钥 + 假端点"的实例）

为什么单独一个脚本：主验收脚本要同时覆盖"没有密钥时的手动流程"，
而 AI 自动执行会抢占子任务状态，两者放一起必然互相踩。

用法：
    python tests/mock_ai.py 8199 &
    AI_BASE_URL_OVERRIDE=http://127.0.0.1:8199/v1 \
    KIMI_API_KEY=test DEEPSEEK_API_KEY=test DOUBAO_API_KEY=test \
    DATABASE_URL=sqlite:////tmp/ai.db JWT_SECRET=... \
    uvicorn app.main:app --port 8110 &
    python tests/test_ai.py --base-url http://127.0.0.1:8110

对真实密钥的实例同样适用（--base-url 指线上），只是断言会检查真实模型产出。
"""
import argparse
import sys
import time
import re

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
    ap.add_argument("--base-url", default="http://127.0.0.1:8110")
    ap.add_argument("--admin-pw", default="admin123")
    ap.add_argument("--expect", default="MOCK 产出",
                    help="子任务产出里应包含的标记（真实密钥实例可留空）")
    args = ap.parse_args()
    base = args.base_url.rstrip("/")
    print(f"目标：{base}\n")

    c = httpx.Client(base_url=base, follow_redirects=False, timeout=40)
    r = c.post("/login", data={"username": "admin", "password": args.admin_pw})
    check("管理员登录", r.status_code == 303 and r.headers.get("location") == "/tasks", r.status_code)

    print("[A] 引擎配置可见")
    r = c.get("/admin/providers")
    check("AI 引擎页 200", r.status_code == 200, r.status_code)
    check("至少一家显示已配置", "已配置" in r.text)
    r = c.post("/admin/providers/deepseek/test")
    loc = r.headers.get("location", "")
    check("连通测试通过", r.status_code == 303 and "ok=" in loc, loc[:100])

    print("[B] 派发 → 真实调用 → 产出落库")
    stamp = str(int(time.time()))
    r = c.post("/tasks/create", data={"title": f"AI 链路验收 {stamp}",
                                     "description": "验证派发后自动调用 AI、产出落库、任务自动汇总",
                                     "priority": "2"})
    loc = r.headers.get("location", "")
    tid = int(re.search(r"/tasks/(\d+)", loc).group(1))
    check("建任务", r.status_code == 303 and tid > 0, r.status_code)
    r = c.post(f"/tasks/{tid}/dispatch")
    d = r.json() if r.status_code == 200 else {}
    check("派发立即返回（非阻塞）", r.status_code == 200 and d.get("created") == 4, d)
    check("自动执行已启动", d.get("auto_run") is True, d)

    done, html = False, ""
    for _ in range(60):
        time.sleep(1)
        html = c.get(f"/tasks/{tid}").text
        if "全部子任务已完成" in html or "任务已完成" in html:
            done = True
            break
    check("流水线跑完（≤60s）", done, "最后状态未见完成")

    subs = re.findall(r'data-subtask-id="(\d+)"', html)
    check("4 个子任务都在", len(set(subs)) == 4, subs)
    if args.expect:
        check(f"产出含 {args.expect} ≥4 处", html.count(args.expect) >= 4, html.count(args.expect))
    check("任务级结果已汇总（4 段）", "任务最终产出" in html and html.count("【") >= 4 and "检查总结】" in html,
          html.count("【"))
    check("任务状态变为已完成", "✅ 任务已完成" in html or "全部子任务已完成" in html)
    check("耗时已显示", "耗时" in html)

    print("[C] 流水与失败留痕")
    msg = c.get(f"/messages?task_id={tid}").text
    check("有 AI 呼叫记录", "AI 呼叫" in msg)
    check("有 AI 产出记录", "AI 产出" in msg)
    r = c.post(f"/tasks/{tid}/delete")
    check("清理验收任务", r.status_code == 303)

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
