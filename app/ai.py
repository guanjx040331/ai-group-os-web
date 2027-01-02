"""
AI 引擎适配层（v3.4）

设计取舍（与"把 8 家 key 存进数据库"的常见做法不同）：
- **密钥只从环境变量读，绝不入库、绝不落盘**。库是随 Volume 持久化的 SQLite，
  一旦密钥写进去，备份、导出、误传仓库都会泄露；环境变量是 Railway 唯一正当位置。
- 每家一个适配函数，统一抛 AIError，错误信息直接面向人（"未配置 DEEPSEEK_API_KEY"）。
- 支持 AI_BASE_URL_OVERRIDE 与 <NAME>_BASE_URL，用于本地 mock 验收与代理转发。
"""
import asyncio
import os
import re
from typing import Optional

import httpx

# v3.21：默认 60 秒对"带深度思考的长任务"根本不够（实测一步能跑 58 秒）。
# 改成 150 秒并可用 AI_TIMEOUT_SECONDS 覆盖。
AI_TIMEOUT = float((os.getenv("AI_TIMEOUT_SECONDS") or "150").strip() or 150)
# v3.21：智谱 GLM-4.7-Flash 是混合思考模型，默认会先写一大段 reasoning。
# 实测同一请求：开思考 57.8s / 3749 tokens / 正文 964 字；关思考 32.5s / 675 tokens / 正文 1424 字。
# 关掉既快又省，正文还更长。GLM_THINKING=1 可恢复默认行为。
GLM_THINKING = (os.getenv("GLM_THINKING") or "0").strip() == "1"
# v3.14：429/5xx 自动退避重试。免费档（GLM-4.7-Flash）高峰期返回 1305 限流，
# 不重试的话一遇高峰整个任务直接废掉。AI_RETRY_TIMES=0 可关掉。
AI_RETRY_TIMES = int((os.getenv("AI_RETRY_TIMES") or "2").strip() or 2)
RETRY_STATUS = (429, 500, 502, 503, 504)
MAX_RESULT_CHARS = 5000


class AIError(Exception):
    """任何可归因于配置/网络/上游的失败，都用它抛出，message 原样进 error_message。
    v3.38：带上上游 HTTP 状态码，调用方据此判断「换一家引擎再试」还是「直接判失败」。"""

    def __init__(self, message: str = "", status=None):
        super().__init__(message)
        self.status = status


SPECS = {
    # ---------------- 原有 8 家 ----------------
    "kimi": {
        "display": "Kimi",
        "kind": "openai",
        "base": "https://api.moonshot.cn/v1",
        "model": "kimi-k2.6",
        "key_env": "KIMI_API_KEY",
        "strengths": "长文本、技术文档、Coding",
    },
    "doubao": {
        "display": "豆包",
        "kind": "openai",
        "base": "https://ark.cn-beijing.volces.com/api/v3",
        # Ark 必须填自己的推理接入点 ID（ep-xxx）或用账号可用的模型 ID
        "model": "",
        "key_env": "DOUBAO_API_KEY",
        "needs_model": True,
        "model_hint": "DOUBAO_MODEL=ep-xxxxxxxx（Ark 控制台「推理接入点」ID）",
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
        "model": "gpt-5-mini",
        "key_env": "OPENAI_API_KEY",
        "strengths": "通用对话、文档",
    },
    "qwen": {
        "display": "通义千问",
        "kind": "openai",
        # 新版百炼按工作空间给地址：QWEN_BASE_URL=https://<workspace>.cn-beijing.maas.aliyuncs.com/compatible-mode/v1
        "base": "https://dashscope.aliyuncs.com/compatible-mode/v1",
        "model": "qwen-turbo",
        "key_env": "QWEN_API_KEY",
        "strengths": "中文理解、分析",
    },
    "wenxin": {
        "display": "文心一言",
        # 旧的 access_token 流程已废弃，改走千帆 v2 的 OpenAI 兼容接口（Bearer API Key）
        "kind": "openai",
        "base": "https://qianfan.baidubce.com/v2",
        "model": "ernie-speed-128k",
        "key_env": "WENXIN_API_KEY",
        "strengths": "中文理解、知识问答",
    },
    "claude": {
        "display": "Claude",
        "kind": "claude",
        "base": "https://api.anthropic.com/v1",
        "model": "claude-haiku-5-5",
        "key_env": "CLAUDE_API_KEY",
        "strengths": "代码审查、长文推理",
    },
    "gemini": {
        "display": "Gemini",
        # 走 OpenAI 兼容层，避免原生 generateContent 对 Gemini 3 的额外参数要求
        "kind": "openai",
        "base": "https://generativelanguage.googleapis.com/v1beta/openai",
        "model": "gemini-3.5-flash-lite",
        "key_env": "GEMINI_API_KEY",
        "strengths": "多模态、快速问答",
    },
    # ---------------- v3.4 新增：国内 ----------------
    "glm": {
        "display": "智谱 GLM",
        "kind": "openai",
        "base": "https://open.bigmodel.cn/api/paas/v4",
        "model": "glm-4.7-flash",          # 免费档；要更强可 GLM_MODEL=glm-5.3-flash
        "key_env": "GLM_API_KEY",
        "strengths": "中文写作、工具调用",
    },
    "hunyuan": {
        "display": "腾讯混元",
        # 原 api.hunyuan.cloud.tencent.com 已迁 TokenHub，新账号只能走这里
        "kind": "openai",
        "base": "https://tokenhub.tencentmaas.com/v1",
        "model": "hy4-flash",
        "key_env": "HUNYUAN_API_KEY",
        "strengths": "中文理解、内容生成",
    },
    "spark": {
        "display": "讯飞星火",
        "kind": "openai",
        "base": "https://spark-api-open.xf-yun.com/agent/v1",
        "model": "spark-x",
        "key_env": "SPARK_API_KEY",
        "strengths": "中文问答、教育场景",
    },
    "minimax": {
        "display": "MiniMax",
        "kind": "openai",
        "base": "https://api.minimax.cn/v1",
        "model": "MiniMax-M3",
        "key_env": "MINIMAX_API_KEY",
        "strengths": "超长上下文、角色扮演",
    },
    "siliconflow": {
        "display": "硅基流动",
        "kind": "openai",
        "base": "https://api.siliconflow.cn/v1",
        "model": "deepseek-ai/DeepSeek-V4-Flash",
        "key_env": "SILICONFLOW_API_KEY",
        "strengths": "一个 key 用多种开源模型",
    },
    # ---------------- v3.4 新增：海外 ----------------
    "groq": {
        "display": "Groq",
        "kind": "openai",
        "base": "https://api.groq.com/openai/v1",
        "model": "openai/gpt-oss-120b",
        "key_env": "GROQ_API_KEY",
        "strengths": "极高速推理、批量任务",
    },
    "mistral": {
        "display": "Mistral",
        "kind": "openai",
        "base": "https://api.mistral.ai/v1",
        "model": "mistral-small-latest",
        "key_env": "MISTRAL_API_KEY",
        "strengths": "轻量、代码与摘要",
    },
    "xai": {
        "display": "Grok (xAI)",
        "kind": "openai",
        "base": "https://api.x.ai/v1",
        "model": "grok-4.7",
        "key_env": "XAI_API_KEY",
        "strengths": "推理、实时信息",
    },
    # ---------------- v3.4 新增：自建/任意兼容端点 ----------------
    # 不写死厂商：填 CUSTOM_BASE_URL + CUSTOM_API_KEY + CUSTOM_MODEL 就能把任何
    # OpenAI 兼容服务（自建网关、公司内网、Ollama、代理）接进来，不用改代码。
    "custom": {
        "display": "自建/兼容 OpenAI",
        "kind": "openai",
        "base": "",
        "model": "",
        "key_env": "CUSTOM_API_KEY",
        "strengths": "任意 OpenAI 兼容端点（自建网关 / 内网 / 本地 Ollama / 代理）",
        "custom": True,
        "needs_model": True,
        "model_hint": "CUSTOM_MODEL=模型名",
    },
}
# 已下线/停服的引擎不上架：零一万物开放平台 2026-09-03 起停止 API 调用，故未收录。
# 回退顺序：指定引擎没配密钥时，按这个顺序找第一个能用的，绝不静默换人（会记流水）
FALLBACK_ORDER = ["deepseek", "kimi", "doubao", "qwen", "openai", "claude", "gemini", "wenxin",
                  # v3.4 新增的排后面：不影响现有「配了谁先用谁」的既有行为
                  "glm", "hunyuan", "siliconflow", "spark", "minimax",
                  "groq", "mistral", "xai", "custom"]

ROLE_DEFAULT_PROVIDER = {
    "product_manager": "kimi",
    "architect": "deepseek",
    "developer": "deepseek",
    "executor": "doubao",        # v3.54：执行员改绑豆包 —— GLM 免费档 429 太频繁
    "tester": "doubao",
    "finance": "doubao",
}


# v3.47：运行时注册的引擎（平台自己接进来的，不走环境变量）。
# 平台跑在容器里，代码文件重启即丢，所以「接入新引擎」不生成 .py、不写文件，
# 而是注册一条 spec + 一份密钥到内存，全局生效（密钥加密存在库里，见 main.py）。
RUNTIME_KEYS: dict = {}
DYNAMIC_ENGINES: set = set()

# v3.55：「停用但保留密钥」。停用是路由级开关 —— 密钥原样留着（环境变量里的、库里存的都不动），
# 只是不再选它、不再回退到它。用途：手上有个过期/要停用的旧 Key，又不想把变量删掉改来改去。
MUTED: dict = {}          # name -> 停用说明


def mute(name: str, reason: str = "") -> None:
    name = (name or "").strip().lower()
    if name not in SPECS:
        raise AIError(f"没有这个引擎：{name}")
    MUTED[name] = (reason or "手动停用").strip()[:200]


def unmute(name: str) -> None:
    MUTED.pop((name or "").strip().lower(), None)


def is_muted(name: str) -> bool:
    return (name or "").strip().lower() in MUTED


def unmute_all() -> int:
    n = len(MUTED)
    MUTED.clear()
    return n


def register_dynamic(name: str, spec_dict: dict, key: str = "") -> dict:
    """把一家 OpenAI 兼容服务注册成引擎。重名内置引擎直接拒，不静默覆盖。"""
    name = (name or "").strip().lower()
    if not re.fullmatch(r"[a-z][a-z0-9_]{1,29}", name):
        raise AIError("引擎名只能是小写字母开头、字母数字下划线，2-30 位（如 cursor）")
    if name in SPECS and name not in DYNAMIC_ENGINES:
        raise AIError(f"「{name}」和内置引擎重名，换一个名字")
    base = (spec_dict.get("base") or "").strip().rstrip("/")
    if not base.startswith("http"):
        raise AIError("接口地址必须是 http(s) 开头（OpenAI 兼容的 /v1 地址）")
    model = (spec_dict.get("model") or "").strip()
    if not model:
        raise AIError("模型名不能为空")
    SPECS[name] = {
        "display": (spec_dict.get("display") or name)[:60],
        "kind": "openai",
        "base": base,
        "model": model,
        "key_env": "",                 # 平台内登记的引擎不吃环境变量
        "strengths": (spec_dict.get("strengths") or "平台自主接入")[:120],
        "dynamic": True,
    }
    DYNAMIC_ENGINES.add(name)
    if key:
        RUNTIME_KEYS[name] = key
    if name not in FALLBACK_ORDER:
        FALLBACK_ORDER.append(name)   # 排在所有内置之后：不影响现有主备顺序
    return SPECS[name]


def bind_key(name: str, key: str) -> None:
    """v3.51：只给某家绑运行时密钥，不动它的地址和模型 —— 内置引擎也能用这招在平台内填 Key。"""
    name = (name or "").strip().lower()
    if name not in SPECS:
        raise AIError(f"没有这个引擎：{name}")
    key = (key or "").strip()
    if not key:
        raise AIError("密钥不能为空")
    RUNTIME_KEYS[name] = key


def unregister_dynamic(name: str) -> None:
    name = (name or "").strip().lower()
    if name in DYNAMIC_ENGINES:
        DYNAMIC_ENGINES.discard(name)
        RUNTIME_KEYS.pop(name, None)
        SPECS.pop(name, None)
        while name in FALLBACK_ORDER:
            FALLBACK_ORDER.remove(name)


def spec(name: str) -> dict:
    s = SPECS.get((name or "").lower())
    if not s:
        raise AIError(f"未知的 AI 引擎「{name}」")
    return s


def base_url(name: str) -> str:
    s = spec(name)
    per_provider = (os.getenv(f"{(name or '').upper()}_BASE_URL") or "").strip()
    override = (os.getenv("AI_BASE_URL_OVERRIDE") or "").strip()
    base = (per_provider or override or s["base"]).strip()
    if not base:
        raise AIError(f"{s['display']} 未配置 {name.upper()}_BASE_URL（自建端点必须自己填地址）")
    return base.rstrip("/")


def model_name(name: str) -> str:
    s = spec(name)
    env_model = (os.getenv(f"{(name or '').upper()}_MODEL") or "").strip()
    model = env_model or (s["model"] or "").strip()
    if not model:
        raise AIError(f"{s['display']} 未配置 {name.upper()}_MODEL（自建端点必须自己填模型名）")
    return model


def api_key(name: str) -> str:
    s = spec(name)
    env_name = s.get("key_env") or ""
    env_val = (os.getenv(env_name) or "").strip() if env_name else ""
    return env_val or RUNTIME_KEYS.get(name, "")


def configured(name: str) -> bool:
    """「配好」= 密钥在、地址有效、该填模型名的填了。半配不算配。
    v3.55：被停用（MUTED）的一律算「不可用」——密钥还在，但平台不选它、不回退到它。"""
    if is_muted(name):
        return False
    try:
        if not api_key(name):
            return False
        s = spec(name)
        if s.get("custom"):
            return base_url(name).startswith("http") and bool(model_name(name))
        if s.get("needs_model"):
            return bool(model_name(name))
        return True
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


def fallback_candidates(failed: str) -> list:
    """v3.38：某家被限流/5xx/超时后，后面还有哪些家可以接着试（已配密钥、且不是刚失败那家）。"""
    out = []
    for cand in FALLBACK_ORDER:
        if cand == failed or cand in out:
            continue
        if configured(cand):
            out.append(cand)
    return out


def any_configured() -> list:
    return [n for n in SPECS if configured(n)]


def status_of(name: str) -> dict:
    """给管理页用：不泄露密钥，只报有没有、多长。"""
    s = spec(name)
    key = api_key(name)
    try:
        model, base = model_name(name), base_url(name)
    except AIError as e:                  # 自建槽位没填地址/模型时，页面要照常能打开
        model, base = "-", f"（{e}）"
    dyn = bool(s.get("dynamic"))
    rt = bool(RUNTIME_KEYS.get(name))          # v3.51：内置引擎也可能在平台内填了 Key
    env_filled = bool(s.get("key_env") and (os.getenv(s.get("key_env")) or "").strip())
    return {
        "name": name,
        "display": s["display"],
        "configured": bool(key) and base.startswith("http"),
        "key_env": ("平台内登记" if dyn else ("平台内填写（环境变量为空时才生效）" if rt else s.get("key_env", ""))),
        "key_hint": (f"已登记（{len(key)} 字符，加密存库）" if (dyn or rt) and key else
                     ("平台内未登记密钥" if dyn else
                      (f"已配置（{len(key)} 字符）" if key else "未配置"))),
        "rt_key": rt, "env_key": env_filled,
        "model": model,
        "base": base,
        "strengths": s["strengths"],
        "custom": bool(s.get("custom")),
        "dynamic": dyn,
        "model_hint": s.get("model_hint", ""),
        "muted": is_muted(name),                      # v3.55：停用但密钥保留
        "muted_reason": MUTED.get(name, ""),
        "has_key": bool(key),
    }


def _clip(text: str) -> str:
    text = (text or "").strip()
    if len(text) > MAX_RESULT_CHARS:
        return text[:MAX_RESULT_CHARS] + "\n…（已截断）"
    return text


def estimate_tokens(text: str) -> int:
    """没有 usage 时的兜底估算：中文约 1 字 ≈ 1 token，英文约 4 字符 ≈ 1 token。
    这里取偏保守的 len/2 + 1，宁可高估也不能低估（低估会让预算失控）。"""
    return max(1, int(len(text or "") / 2) + 1)


def _fill_usage(out: dict, data: dict, kind: str, prompt: str, answer: str) -> None:
    """把各家返回里的 token 用量统一填成 prompt/completion/total。
    拿不到就按字符估算 —— 记账可以粗，但不能没有。"""
    p = c = None
    try:
        if kind == "openai":
            u = data.get("usage") or {}
            p, c = u.get("prompt_tokens"), u.get("completion_tokens")
        elif kind == "claude":
            u = data.get("usage") or {}
            p, c = u.get("input_tokens"), u.get("output_tokens")
        elif kind == "gemini":
            u = data.get("usageMetadata") or {}
            p, c = u.get("promptTokenCount"), u.get("candidateTokenCount")
        elif kind == "wenxin":
            u = data.get("usage") or {}
            p, c = u.get("prompt_tokens"), u.get("completion_tokens")
    except Exception:
        p = c = None
    if not isinstance(p, int) or not isinstance(c, int):
        p, c = estimate_tokens(prompt), estimate_tokens(answer)
    out["prompt_tokens"] = int(p)
    out["completion_tokens"] = int(c)
    out["total_tokens"] = int(p) + int(c)
    out["estimated"] = False if (data.get("usage") or data.get("usageMetadata")) else True


async def chat(name: str, prompt: str, system: str = "你是一个严谨的软件工程助手。",
               usage_out: dict | None = None) -> str:
    """统一入口：返回纯文本，失败抛 AIError（消息可直接展示给人）。

    usage_out：v3.11 新增。传一个 dict 进来，成功时会被填上 prompt/completion/total tokens，
    用于预算记账（Phase 3.1）。不传则行为与旧版完全一致 —— 老调用方一行都不用改。
    """
    s = spec(name)
    key = api_key(name)
    if not key:
        raise AIError(f"未配置 {s['key_env']}，无法调用 {s['display']}")
    kind = s["kind"]
    base, model = base_url(name), model_name(name)
    try:
        async with httpx.AsyncClient(timeout=AI_TIMEOUT) as client:
            if kind == "openai":
                payload = {"model": model, "messages": [
                    {"role": "system", "content": system},
                    {"role": "user", "content": prompt},
                ]}
                if name == "glm" and not GLM_THINKING:
                    payload["thinking"] = {"type": "disabled"}
                r = await _post_retry(client, f"{base}/chat/completions",
                                      headers={"Authorization": f"Bearer {key}"}, json=payload)
                if r.status_code == 400 and "thinking" in (r.text or "").lower() and "thinking" in payload:
                    # 万一某个 GLM 型号不认这个参数，去掉再发一次，别因为省时间反而报错
                    payload.pop("thinking", None)
                    r = await _post_retry(client, f"{base}/chat/completions",
                                          headers={"Authorization": f"Bearer {key}"}, json=payload)
                data = _json_or_error(r, name)
                try:
                    _m = data["choices"][0]["message"]
                    answer = _m.get("content") or ""
                    # 混合思考模型（如 GLM-4.7-Flash）先吐 reasoning，max_tokens 小的时候
                    # content 会是空的。宁可用推理过程兜底，也别交一份空产出上去。
                    if not answer.strip() and _m.get("reasoning_content"):
                        answer = _m["reasoning_content"]
                except (KeyError, IndexError, TypeError):
                    raise AIError(f"{s['display']} 返回格式异常：{str(data)[:180]}")
                if usage_out is not None:
                    _fill_usage(usage_out, data, kind, prompt, answer)
                return _clip(answer)

            if kind == "claude":
                r = await _post_retry(
                    client, f"{base}/messages",
                    headers={"x-api-key": key,
                             "anthropic-version": (os.getenv("CLAUDE_API_VERSION") or "2023-06-01").strip()},
                    json={"model": model, "max_tokens": 4096, "system": system,
                          "messages": [{"role": "user", "content": prompt}]},
                )
                data = _json_or_error(r, name)
                try:
                    answer = data["content"][0]["text"]
                except (KeyError, IndexError, TypeError):
                    raise AIError(f"{s['display']} 返回格式异常：{str(data)[:180]}")
                if usage_out is not None:
                    _fill_usage(usage_out, data, kind, prompt, answer)
                return _clip(answer)

            if kind == "gemini":
                r = await client.post(
                    f"{base}/models/{model}:generateContent?key={key}",
                    json={"contents": [{"parts": [{"text": f"{system}\n\n{prompt}"}]}]},
                )
                data = _json_or_error(r, name)
                try:
                    answer = data["candidates"][0]["content"]["parts"][0]["text"]
                except (KeyError, IndexError, TypeError):
                    raise AIError(f"{s['display']} 返回格式异常：{str(data)[:180]}")
                if usage_out is not None:
                    _fill_usage(usage_out, data, kind, prompt, answer)
                return _clip(answer)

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
                if usage_out is not None:
                    _fill_usage(usage_out, data, kind, prompt, data["result"])
                return _clip(data["result"])

            raise AIError(f"{s['display']} 适配类型 {kind} 未实现")
    except httpx.TimeoutException:
        raise AIError(f"{s['display']} 调用超时（>{int(AI_TIMEOUT)}s）", status=408)
    except httpx.HTTPError as e:
        raise AIError(f"{s['display']} 网络错误：{type(e).__name__}", status=0)


async def _post_retry(client: "httpx.AsyncClient", url: str, **kw) -> httpx.Response:
    """带退避的重试：429（限流）/ 5xx 才重试，其它错误立刻返回交上层报错。"""
    r = None
    for i in range(max(0, AI_RETRY_TIMES) + 1):
        r = await client.post(url, **kw)
        if r.status_code not in RETRY_STATUS:
            return r
        if i < AI_RETRY_TIMES:
            await asyncio.sleep(1.5 * (2 ** i))
    return r


def _json_or_error(r: httpx.Response, name: str) -> dict:
    s = spec(name)
    if r.status_code == 429:
        body = (r.text or "").strip().replace("\n", " ")[:160]
        raise AIError(f"{s['display']} 被限流（429）：{body}。免费档模型高峰期会这样，"
                      f"已自动重试 {AI_RETRY_TIMES} 次仍不通，稍等再试或换付费模型。", status=429)
    if r.status_code >= 400:
        body = (r.text or "").strip().replace("\n", " ")[:200]
        raise AIError(f"{s['display']} 接口返回 {r.status_code}：{body}", status=r.status_code)
    try:
        return r.json()
    except ValueError:
        raise AIError(f"{s['display']} 返回不是 JSON：{(r.text or '')[:180]}")
