"""
AI 引擎适配层（v3.2）

设计取舍（与"把 8 家 key 存进数据库"的常见做法不同）：
- **密钥只从环境变量读，绝不入库、绝不落盘**。库是随 Volume 持久化的 SQLite，
  一旦密钥写进去，备份、导出、误传仓库都会泄露；环境变量是 Railway 唯一正当位置。
- 每家一个适配函数，统一抛 AIError，错误信息直接面向人（"未配置 DEEPSEEK_API_KEY"）。
- 支持 AI_BASE_URL_OVERRIDE 与 <NAME>_BASE_URL，用于本地 mock 验收与代理转发。
"""
import os
from typing import Optional

import httpx

AI_TIMEOUT = 60.0
MAX_RESULT_CHARS = 5000


class AIError(Exception):
    """任何可归因于配置/网络/上游的失败，都用它抛出，message 原样进 error_message。"""


SPECS = {
    "kimi": {
        "display": "Kimi",
        "kind": "openai",
        "base": "https://api.moonshot.cn/v1",
        "model": "moonshot-v1-8k",
        "key_env": "KIMI_API_KEY",
        "strengths": "长文本、技术文档",
    },
    "doubao": {
        "display": "豆包",
        "kind": "openai",
        "base": "https://ark.cn-beijing.volces.com/api/v3",
        "model": "doubao-pro-32k",
        "key_env": "DOUBAO_API_KEY",
        "strengths": "项目管理、中文表达",
    },
    "deepseek": {
        "display": "DeepSeek",
        "kind": "openai",
        "base": "https://api.deepseek.com/v1",
        "model": "deepseek-chat",
        "key_env": "DEEPSEEK_API_KEY",
        "strengths": "代码生成、算法",
    },
    "openai": {
        "display": "ChatGPT",
        "kind": "openai",
        "base": "https://api.openai.com/v1",
        "model": "gpt-4o-mini",
        "key_env": "OPENAI_API_KEY",
        "strengths": "通用对话、文档",
    },
    "qwen": {
        "display": "通义千问",
        "kind": "openai",
        "base": "https://dashscope.aliyuncs.com/compatible-mode/v1",
        "model": "qwen-turbo",
        "key_env": "QWEN_API_KEY",
        "strengths": "中文理解、分析",
    },
    "wenxin": {
        "display": "文心一言",
        "kind": "wenxin",
        "base": "https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/chat",
        "model": "ernie-bot-turbo",
        "key_env": "WENXIN_ACCESS_TOKEN",
        "strengths": "中文理解、知识问答",
    },
    "claude": {
        "display": "Claude",
        "kind": "claude",
        "base": "https://api.anthropic.com/v1",
        "model": "claude-3-5-haiku-20241022",
        "key_env": "CLAUDE_API_KEY",
        "strengths": "代码审查、长文推理",
    },
    "gemini": {
        "display": "Gemini",
        "kind": "gemini",
        "base": "https://generativelanguage.googleapis.com/v1beta",
        "model": "gemini-1.5-flash",
        "key_env": "GEMINI_API_KEY",
        "strengths": "多模态、快速问答",
    },
}

# 回退顺序：指定引擎没配密钥时，按这个顺序找第一个能用的，绝不静默换人（会记流水）
FALLBACK_ORDER = ["deepseek", "kimi", "doubao", "qwen", "openai", "claude", "gemini", "wenxin"]

ROLE_DEFAULT_PROVIDER = {
    "product_manager": "kimi",
    "architect": "deepseek",
    "developer": "deepseek",
    "tester": "doubao",
    "finance": "doubao",
}


def spec(name: str) -> dict:
    s = SPECS.get((name or "").lower())
    if not s:
        raise AIError(f"未知的 AI 引擎「{name}」")
    return s


def base_url(name: str) -> str:
    s = spec(name)
    per_provider = (os.getenv(f"{(name or '').upper()}_BASE_URL") or "").strip()
    override = (os.getenv("AI_BASE_URL_OVERRIDE") or "").strip()
    return (per_provider or override or s["base"]).rstrip("/")


def model_name(name: str) -> str:
    s = spec(name)
    return (os.getenv(f"{(name or '').upper()}_MODEL") or "").strip() or s["model"]


def api_key(name: str) -> str:
    s = spec(name)
    return (os.getenv(s["key_env"]) or "").strip()


def configured(name: str) -> bool:
    try:
        return bool(api_key(name))
    except AIError:
        return False


def pick(preferred: str) -> tuple:
    """返回 (实际使用的引擎, 是否发生回退)。全都没配则返回 (None, False)。"""
    if preferred and configured(preferred):
        return preferred, False
    for cand in FALLBACK_ORDER:
        if configured(cand):
            return cand, True
    return None, False


def any_configured() -> list:
    return [n for n in SPECS if configured(n)]


def status_of(name: str) -> dict:
    """给管理页用：不泄露密钥，只报有没有、多长。"""
    s = spec(name)
    key = api_key(name)
    return {
        "name": name,
        "display": s["display"],
        "configured": bool(key),
        "key_env": s["key_env"],
        "key_hint": f"已配置（{len(key)} 字符）" if key else "未配置",
        "model": model_name(name),
        "base": base_url(name),
        "strengths": s["strengths"],
    }


def _clip(text: str) -> str:
    text = (text or "").strip()
    if len(text) > MAX_RESULT_CHARS:
        return text[:MAX_RESULT_CHARS] + "\n…（已截断）"
    return text


async def chat(name: str, prompt: str, system: str = "你是一个严谨的软件工程助手。") -> str:
    """统一入口：返回纯文本，失败抛 AIError（消息可直接展示给人）。"""
    s = spec(name)
    key = api_key(name)
    if not key:
        raise AIError(f"未配置 {s['key_env']}，无法调用 {s['display']}")
    kind = s["kind"]
    base, model = base_url(name), model_name(name)
    try:
        async with httpx.AsyncClient(timeout=AI_TIMEOUT) as client:
            if kind == "openai":
                r = await client.post(
                    f"{base}/chat/completions",
                    headers={"Authorization": f"Bearer {key}"},
                    json={"model": model, "messages": [
                        {"role": "system", "content": system},
                        {"role": "user", "content": prompt},
                    ]},
                )
                data = _json_or_error(r, name)
                try:
                    return _clip(data["choices"][0]["message"]["content"])
                except (KeyError, IndexError, TypeError):
                    raise AIError(f"{s['display']} 返回格式异常：{str(data)[:180]}")

            if kind == "claude":
                r = await client.post(
                    f"{base}/messages",
                    headers={"x-api-key": key, "anthropic-version": "2023-06-01"},
                    json={"model": model, "max_tokens": 4096, "system": system,
                          "messages": [{"role": "user", "content": prompt}]},
                )
                data = _json_or_error(r, name)
                try:
                    return _clip(data["content"][0]["text"])
                except (KeyError, IndexError, TypeError):
                    raise AIError(f"{s['display']} 返回格式异常：{str(data)[:180]}")

            if kind == "gemini":
                r = await client.post(
                    f"{base}/models/{model}:generateContent?key={key}",
                    json={"contents": [{"parts": [{"text": f"{system}\n\n{prompt}"}]}]},
                )
                data = _json_or_error(r, name)
                try:
                    return _clip(data["candidates"][0]["content"]["parts"][0]["text"])
                except (KeyError, IndexError, TypeError):
                    raise AIError(f"{s['display']} 返回格式异常：{str(data)[:180]}")

            if kind == "wenxin":
                r = await client.post(
                    f"{base}/completions?access_token={key}",
                    json={"messages": [
                        {"role": "user", "content": f"{system}\n\n{prompt}"},
                    ]},
                )
                data = _json_or_error(r, name)
                if "result" not in data:
                    raise AIError(f"{s['display']} 返回异常：{data.get('error_msg') or str(data)[:180]}")
                return _clip(data["result"])

            raise AIError(f"{s['display']} 适配类型 {kind} 未实现")
    except httpx.TimeoutException:
        raise AIError(f"{s['display']} 调用超时（>{int(AI_TIMEOUT)}s）")
    except httpx.HTTPError as e:
        raise AIError(f"{s['display']} 网络错误：{type(e).__name__}")


def _json_or_error(r: httpx.Response, name: str) -> dict:
    s = spec(name)
    if r.status_code >= 400:
        body = (r.text or "").strip().replace("\n", " ")[:200]
        raise AIError(f"{s['display']} 接口返回 {r.status_code}：{body}")
    try:
        return r.json()
    except ValueError:
        raise AIError(f"{s['display']} 返回不是 JSON：{(r.text or '')[:180]}")
