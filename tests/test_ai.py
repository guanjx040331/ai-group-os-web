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
    ap.add_argument("--mock-url", default="", help="假端点地址（给出则实测并发上限）")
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
    r = c.post("/admin/providers/kimi/test")
    loc = r.headers.get("location", "")
    check("连通测试通过", r.status_code == 303 and "ok=" in loc, loc[:100])

    # v3.4：引擎从 8 家扩到 18 家，新增的必须真的出现在页面上（而不是只写了字典）
    r = c.get("/admin/providers")
    check("引擎页显示总数 17 家", "共 <b>17</b> 家引擎" in r.text)
    for disp in ["智谱 GLM", "腾讯混元", "讯飞星火", "MiniMax", "硅基流动", "Groq", "Mistral", "Grok (xAI)"]:
        check(f"新增引擎可见：{disp}", disp in r.text)
    check("已停服厂商不上架（零一万物）", "零一万物" not in r.text)
    check("自建/兼容 OpenAI 槽位可见", "自建/兼容 OpenAI" in r.text)

    # 新增引擎端到端：不是只写进字典，真点一次连通测试（GLM_API_KEY 指到假端点）
    r = c.post("/admin/providers/glm/test", follow_redirects=True)
    check("新增引擎连通（智谱 GLM 真调一次）",
          "智谱 GLM 连通正常" in r.text, r.text[:120].replace("\n", " "))

    # 自建槽位端到端：只用环境变量指到假端点，不改一行代码
    r = c.post("/admin/providers/custom/test", follow_redirects=True)
    check("自建端点连通（CUSTOM_BASE_URL 指到假端点）",
          "自建/兼容 OpenAI 连通正常" in r.text, r.text[:120].replace("\n", " "))

    r = c.get("/healthz")
    check("healthz 报 17 家引擎", r.json().get("ai_engines") == 17, r.json().get("ai_engines"))
    check("healthz 列出已配置引擎", "kimi" in r.json().get("ai_configured", []), r.json().get("ai_configured"))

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
    check("派发立即返回（非阻塞）", r.status_code == 200 and d.get("created") == 5, d)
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
    check("5 个子任务都在", len(set(subs)) == 5, subs)
    if args.expect:
        check(f"产出含 {args.expect} ≥5 处", html.count(args.expect) >= 5, html.count(args.expect))
    check("任务级结果已汇总（5 段，含财务）", "任务最终产出" in html and html.count("【") >= 5
          and "检查总结】" in html and "财务审核】" in html,
          html.count("【"))
    check("任务状态变为已完成", "✅ 任务已完成" in html or "全部子任务已完成" in html)
    check("耗时已显示", "耗时" in html)

    print("[C] 流水与失败留痕")
    msg = c.get(f"/messages?task_id={tid}").text
    check("有 AI 呼叫记录", "AI 呼叫" in msg)
    check("有 AI 产出记录", "AI 产出" in msg)
    r = c.post(f"/tasks/{tid}/delete")
    check("清理验收任务", r.status_code == 303)

    if args.mock_url:
        print("[D] 并发上限实测（3 个任务同时派发）")
        import json as _json
        # v3.8：先建一个验收项目并设为主项目，用来验证"AI 每步都带项目背景"
        pack = {"project": {"code": "acc-ai", "name": "AI注入验收项目",
                            "brief": "这段项目背景只用于验证提示词注入。",
                            "rules": "纪律：所有数字必须来自脚本输出。"},
                "make_primary": True, "replace_docs": True, "docs": []}
        r = c.post("/admin/projects/import",
                   files={"file": ("p.json", _json.dumps(pack, ensure_ascii=False).encode(),
                                   "application/json")},
                   follow_redirects=False)
        check("验收项目导入并设为主项目", r.status_code == 303, r.status_code)
        stats0 = _json.loads(httpx.get(args.mock_url.rstrip("/") + "/stats", timeout=10).text)
        tids = []
        for i in range(3):
            r = c.post("/tasks/create", data={"title": f"并发验收 {stamp}-{i}",
                                             "description": "并发上限实测", "priority": "1"})
            tids.append(int(re.search(r"/tasks/(\d+)", r.headers.get("location", "")).group(1)))
        auto = [c.post(f"/tasks/{t}/dispatch").json().get("auto_run") for t in tids]
        check("3 个任务都被接受（不拒绝、不丢）", all(auto), auto)
        done = 0
        for _ in range(120):
            time.sleep(1)
            done = sum(1 for t in tids if "任务最终产出" in c.get(f"/tasks/{t}").text)
            if done == 3:
                break
        check("3 个任务排队后全部跑完", done == 3, done)
        stats = _json.loads(httpx.get(args.mock_url.rstrip("/") + "/stats", timeout=10).text)
        # v3.24：每单跑完会多做一次「写总结」调用，所以是 3×(5+1)=18 次
        _delta = stats["calls"] - stats0["calls"]
        check("调用次数增加 18（3 单 × 5 步 + 3 次总结）", _delta == 18, _delta)
        check("同时调用数始终 ≤ 2（上限生效）", stats["max_seen"] <= 2, stats["max_seen"])
        # v3.8：提示词真带上了项目背景（不是只写在页面上）
        samples = stats.get("samples") or []
        hit = sum(1 for s in samples if "AI注入验收项目" in s)
        check("AI 提示词带主项目背景", hit >= 5, f"{hit}/{len(samples)} 条命中")
        for t in tids:
            c.post(f"/tasks/{t}/delete")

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
