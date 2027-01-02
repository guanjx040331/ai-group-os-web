#!/usr/bin/env python3
"""
本地假 AI 端点（验收专用，不参与线上）

用途：不花一分钱、不碰真密钥，把「派发 → 后台调 AI → 产出落库 → 任务汇总」整条链
在不联网的情况下真跑一遍。接口形状对齐 OpenAI /chat/completions。

用法：
    python tests/mock_ai.py 8199
然后带这些环境变量启动应用：
    AI_BASE_URL_OVERRIDE=http://127.0.0.1:8199/v1
    KIMI_API_KEY=test  DEEPSEEK_API_KEY=test  DOUBAO_API_KEY=test
"""
import json
import re
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOCK = threading.Lock()
STATE = {"active": 0, "max_seen": 0, "calls": 0, "samples": [], "reject_left": 0}
DELAY = 0.6


class H(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.startswith("/stats"):
            data = json.dumps(STATE).encode()
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        self.send_error(404)

    def do_POST(self):
        # v3.25：允许测试里让「检查总结」先判几次不通过，用来验评审回环
        if self.path.startswith("/mode"):
            n = int(self.headers.get("content-length") or 0)
            raw = self.rfile.read(n).decode("utf-8", "ignore")
            try:
                body = json.loads(raw or "{}")
            except ValueError:
                body = {}
            with LOCK:
                STATE["reject_left"] = int(body.get("reject", 0))
            data = json.dumps({"ok": True, "reject_left": STATE["reject_left"]}).encode()
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        with LOCK:
            STATE["active"] += 1
            STATE["calls"] += 1
            STATE["max_seen"] = max(STATE["max_seen"], STATE["active"])
        try:
            time.sleep(DELAY)
            self._reply()
        finally:
            with LOCK:
                STATE["active"] -= 1

    def _reply(self):
        n = int(self.headers.get("content-length") or 0)
        raw = self.rfile.read(n).decode("utf-8", "ignore")
        try:
            body = json.loads(raw or "{}")
        except ValueError:
            body = {}
        prompt = ""
        for m in body.get("messages", []):
            if m.get("role") == "user":
                prompt = m.get("content") or ""
        with LOCK:
            STATE["samples"].append(prompt[:400])
            del STATE["samples"][:-20]      # 滚动保留最近 20 条
        step = re.search(r"第\s*(\d+)\s*步：([^\n]+)", prompt)
        title = (step.group(2).strip() if step else "步骤")
        idx = step.group(1) if step else "?"
        # v3.11：讨论模式要能分辨阶段与岗位，否则测不出"谁在第几轮说了什么"
        stage = re.search(r"阶段：([a-z]+)", prompt)
        role = re.search(r"岗位：([^\n]+)", prompt)
        stage_v = stage.group(1) if stage else ""
        role_v = role.group(1).strip() if role else ""
        if stage_v:
            content = (
                f"MOCK 发言｜{role_v}｜{stage_v}\n"
                f"结论：这一步按 {stage_v} 的要求作答。\n"
                f"边界：本条是假端点产出，仅用于验证讨论落库与定稿，不代表真实结论。\n"
                f"交给谁：下游按平台规则取用。收到提示词 {len(prompt)} 字。"
            )
        elif "检查总结" in title and STATE.get("reject_left", 0) > 0:
            with LOCK:
                STATE["reject_left"] -= 1
            content = (
                "1. 逐条核对\n"
                "AC-1：不通过 —— 证据：第 4 步正文只有命令清单，没有实际输出。\n"
                "AC-2：通过 —— 证据：第 5 步正文可读。\n"
                "2. 发现的问题\n"
                "- 归属：第 3 步「执行处理」 ｜ 问题：只给了伪代码，没有可运行片段 ｜ 影响：第 4 步没法照着跑\n"
                "3. 修复建议\n- 把上一条补成可以直接复制运行的片段，别停在概念\n"
                "4. 验收结论：不通过"
            )
        elif "需求分析" in title:
            content = (
                f"MOCK 产出｜第 {idx} 步「{title}」\n"
                "1. 背景\n- 假端点，仅用于验证链路。\n"
                "2. 目标\n- 跑通派发→调用→落库→汇总。\n"
                "3. 用户场景\n- 验收脚本。\n"
                "4. 功能清单\n- 略。\n"
                "5. 验收标准\n"
                "AC-1：每次派发都能建出 6 个子任务 —— 证据：任务页步骤数。\n"
                "AC-2：每步产出都落库并能在任务页看到 —— 证据：子任务正文。\n"
                f"（收到提示词 {len(prompt)} 字，模型名 {body.get('model')}。）"
            )
        elif "检查总结" in title:
            content = (
                "1. 逐条核对\n"
                "AC-1：通过 —— 证据：任务页显示 6 个步骤，均已建出。\n"
                "AC-2：通过 —— 证据：子任务正文均有产出。\n"
                "2. 发现的问题\n- 无。\n"
                "3. 修复建议\n- 无。\n"
                "4. 验收结论：通过"
            )
        else:
            content = (
                f"MOCK 产出｜第 {idx} 步「{title}」\n"
                f"1. 这是假端点返回的正文，用于验证整条执行链。\n"
                f"2. 收到提示词 {len(prompt)} 字，模型名 {body.get('model')}。\n"
                "3. 若看到这段文字出现在子任务产出里，说明调用、落库、汇总三处都通了。"
            )
        pt = max(1, len(prompt) // 2)
        ct = max(1, len(content) // 2)
        out = {"choices": [{"message": {"role": "assistant", "content": content}}],
               "usage": {"prompt_tokens": pt, "completion_tokens": ct, "total_tokens": pt + ct}}
        data = json.dumps(out, ensure_ascii=False).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8199
    # 必须多线程：单线程 Server 会把并发请求排队，测出来的"最大并发"永远 1
    ThreadingHTTPServer(("127.0.0.1", port), H).serve_forever()
