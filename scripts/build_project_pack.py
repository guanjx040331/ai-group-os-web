#!/usr/bin/env python3
"""
把「个人金融」这套本地系统打成 AI Group OS 能导入的项目包（JSON）。

怎么用：
    python scripts/build_project_pack.py /home/user/Doubao/chats/38462644801309186 > finance_pack.json

原则（别把库撑爆）：
- 文本类（md/txt）：正文入库，单篇截断 6000 字；
- csv：只取表头 + 前 40 行，并注明总行数（台账是数据，不是知识）；
- 代码（py）：只登记路径 + 行数 + 文件头注释，不收全文；
- 二进制（xlsx/png/db...）与行情数据目录：只登记元数据；
- 备份 / 归档 / 旧版本 / 截图：整目录跳过。
"""
import json
import os
import re
import sys

EXCERPT_LIMIT = 6000
CSV_PREVIEW_LINES = 40
SKIP_DIRS = {"backups", "归档", "versions", "shots", "etfdata", "db", "__pycache__",
             ".git", "node_modules", "preview", "assets", "icons", "charts",
             "_tmp", "tmpv", "logs", "备份"}
TEXT_EXT = {".md", ".txt"}
CODE_EXT = {".py"}
HTML_EXT = {".html", ".htm"}
TABLE_EXT = {".csv"}
BIN_EXT = {".xlsx", ".xls", ".png", ".jpg", ".jpeg", ".gif", ".webp", ".pdf", ".db",
           ".zip", ".pptx", ".docx", ".ico", ".woff", ".woff2", ".ttf"}

DISCIPLINE_KEYS = ("交易纪律", "MEMORY.md", "runbook", "handover")
LEDGER_KEYS = ("台账", "交易总结账本", "交易账单", "条件单", "影子")
REPORT_KEYS = ("复盘", "报告", "日报", "周报", "体检", "审计", "检查单", "结论")


def categorize(rel: str) -> str:
    name = os.path.basename(rel)
    low = rel.lower()
    if any(k in name for k in DISCIPLINE_KEYS):
        return "纪律"
    if any(k in name for k in LEDGER_KEYS) or "forward_" in low or "ledger" in low:
        return "台账"
    if any(k in name for k in REPORT_KEYS) or "/reports/" in low:
        return "报告"
    if rel.endswith(".py"):
        return "代码"
    if rel.endswith(".csv") or rel.endswith(".xlsx"):
        return "数据"
    return "文档"


def strip_html(raw: str) -> str:
    raw = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", raw, flags=re.S | re.I)
    text = re.sub(r"<[^>]+>", " ", raw)
    text = re.sub(r"&nbsp;", " ", text)
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n\s*\n+", "\n", text)
    return text.strip()


def make_doc(root: str, rel: str) -> dict:
    full = os.path.join(root, rel)
    ext = os.path.splitext(rel)[1].lower()
    size = os.path.getsize(full)
    title = os.path.basename(rel)
    excerpt = ""
    if ext in TEXT_EXT:
        with open(full, encoding="utf-8", errors="replace") as f:
            excerpt = f.read(EXCERPT_LIMIT * 2)[:EXCERPT_LIMIT]
        first = next((ln.lstrip("# ").strip() for ln in excerpt.splitlines() if ln.strip()), "")
        if first:
            title = first[:60]
    elif ext in HTML_EXT:
        with open(full, encoding="utf-8", errors="replace") as f:
            excerpt = strip_html(f.read(400_000))[:3000]
        m = re.search(r"<title>(.*?)</title>", open(full, encoding="utf-8", errors="replace").read(20000), re.I | re.S)
        if m:
            title = m.group(1).strip()[:60]
    elif ext in TABLE_EXT:
        rows = []
        with open(full, encoding="utf-8", errors="replace") as f:
            for i, line in enumerate(f):
                if i >= CSV_PREVIEW_LINES + 1:
                    break
                rows.append(line.rstrip("\n"))
        total = sum(1 for _ in open(full, encoding="utf-8", errors="replace"))
        excerpt = "\n".join(rows) + f"\n… 共 {total} 行（只截取前 {CSV_PREVIEW_LINES} 行）"
        title = f"{title}（{total} 行）"
    elif ext in CODE_EXT:
        with open(full, encoding="utf-8", errors="replace") as f:
            head = f.read(4000)
        lines = sum(1 for _ in open(full, encoding="utf-8", errors="replace"))
        excerpt = "\n".join(head.splitlines()[:12]) + f"\n…（共 {lines} 行，正文未收录）"
        title = f"{title}（{lines} 行）"
    return {"title": title, "category": categorize(rel), "path": rel, "ext": ext.lstrip("."),
            "size": size, "excerpt": excerpt}


def walk(root: str):
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in SKIP_DIRS and not d.startswith(".")]
        for fn in sorted(filenames):
            if fn.startswith(".") or fn.endswith(".pyc") or fn.endswith(".bak"):
                continue
            if ".bak." in fn:
                continue
            rel = os.path.relpath(os.path.join(dirpath, fn), root)
            yield rel


PROJECT = {
    "code": "finance",
    "name": "个人金融",
    "status": "active",
    "brief": (
        "用户的证券交易信号系统（长期主战场）。目标：2027-01-15 开始用 App，初始本金 2000 元，做到 3200 元；"
        "每轮盈利后把利润加回本金，动态调整下一轮本金；追求每月多轮高频，不介意单轮幅度。\n"
        "系统形态：飞书表格（《个人金融》）+ 本地 Python 脚本链 + 手机端 PWA。\n"
        "当前状态（asof 2026-12-29）：交易侧影子模式 mode=shadow、live_allowed=false，order=off、空仓、"
        "on=false、last_on=2026-11-26、累计 cur=-2.35%，8 档条件单均待挂单；发布侧 gate=8（页面旧于数据）、"
        "线上指纹 e6bf1a3ba7a2e75a / 本地指纹 0e5817ac7ee8a76e，未闭环、不 push。\n"
        "这套系统的一切结论都必须来自脚本输出，不允许凭印象填数字。"
    ),
    "rules": (
        "1) 收益口径：毛利必须扣掉 10 元/笔佣金后为正才算盈利，禁止用未扣佣的价差冒充毛利。\n"
        "2) 单笔门槛：order_check 第 4 门用参数化公式 手数=min(12, floor(现金×0.95÷一手))，"
        "单笔=一手×手数，需 ≥1667 且 ≤现金×0.95；1667 是唯一现行门槛，旧 700 口径作废。"
        "实现按可达边界判定（138.90 拦、139.00 过），不得硬写 138.91；券商免 5 谈成前不得放宽。\n"
        "3) flow_state 必须是 TRUE/FALSE/UNKNOWN 三态，证据缺失按拦计且不计入通过，不得把 UNKNOWN 折成 FALSE。\n"
        "4) 发布闭环：publish_gate=0 只是本地语义，验收必须线上 sha16 与本次构建产物 sha16 一致，并同时记字节数。\n"
        "5) 台账合规：先写台账再返回数据，写失败就拒绝返回；修订须显式留痕并回填 backfilled 日期，不得伪装成当日记录。\n"
        "6) 分母口径：候选集 = pool_adj(91) ∩ 数据长度≥21 ∩ 20 日均额≥20 万；名单 95 / 可扫 95 / 亮灯池 91 三套分母禁止混用。\n"
        "7) 每次实盘模拟（盘中模拟、影子单）和真实交易都要在《交易总结账本.md》一笔一条写总结：标注模拟/影子/实盘、"
        "写明取价源与 asof、净利=毛利-佣金、未成交（被门槛拦下）也记并写明拦在哪一门。\n"
        "8) 未命中触发条件时完全静默，不写表不发消息；失败只说明原因与出错步骤，不重试。\n"
        "9) state 文件（exec_mode.json、lamp.json 等）只由脚本写，严禁手改。"
    ),
    "source_path": "",
}


# 每日作业链（北京时间，周一到周五）。平台按点建单，脚本回填；平台不执行。
ROUTINES = [
    # v3.10：这两条不由外部脚本跑，平台自己抓、自己算（executor 非空即自算）
    {"code": "platform_fetch", "name": "09:32 平台抓日线", "at_time": "09:32", "grace_minutes": 30,
     "executor": "fetch_daily",
     "checklist": "平台自己从腾讯抓全部盯盘标的的前复权日线（800 根），写进平台行情库。不读本地文件。"},
    {"code": "platform_gate", "name": "09:33 平台算池闸门", "at_time": "09:33", "grace_minutes": 30,
     "executor": "gate_calc",
     "checklist": "平台自己算池等权 20 日滚动收益（口径：同日历步长两侧都有值、至少 20 只、窗口无缺口），"
                  "与 -5% 对比。这是影子校验值，与本地 gate_lamp 的结果应一致；不一致时以本地为准并排查差异。"},
    {"code": "pre_market_check", "name": "09:00 盘前全链路自检", "at_time": "09:00",
     "grace_minutes": 25,
     "checklist": "跑全链路自检并重建发布 App。休市只输出「今日休市，自检跳过」，不写表不推送。"
                  "条件单台账校验八档齐全、买1>买2>买3、止损价低于买3、止损1>止损2>止损3、止盈1高于买1，"
                  "结构性错误立即推送。ETF 全景新鲜度：手机超 30 小时未推送即 FAIL。结果必须含「分析」「改善」两段，"
                  "所有数字来自脚本输出。"},
    {"code": "pre_collect", "name": "09:26 盘前采集", "at_time": "09:26", "grace_minutes": 12,
     "checklist": "写 518880 盘前数据与隔夜外部信息、000216/000217 净值；只写数据，不重建不发布，全程静默。"
                  "先跑 universe_gate.py 只认退出码；task_state 幂等；写表失败重试不超一次。"},
    {"code": "open_refresh", "name": "09:31 开盘刷新", "at_time": "09:31", "grace_minutes": 12,
     "checklist": "跑 market_temp / zt_pool / theme_track / flow_direction，过七门闸门才输出下单参数（资金流是第 7 门）。"
                  "固定 app_id 不新建；推送 ≤14 行；所有飞书消息走 bot_push.py。"},
    {"code": "ledger_0931", "name": "09:31 台账刷新 + 发布", "at_time": "09:31", "grace_minutes": 20,
     "checklist": "台账全表刷新后重建发布手机端 App，固定 app_id。BUILD_FAIL 重试一次；DEPLOY_FAIL 或超时隔 30 秒重试一次。"
                  "成功只回一行摘要。"},
    {"code": "ledger_1135", "name": "11:35 台账刷新 + 发布", "at_time": "11:35", "grace_minutes": 20,
     "checklist": "同 09:31 轮：全表刷新、重建发布、回一行摘要。失败重试不超一次。"},
    {"code": "cond_eval_1140", "name": "11:40 条件单建议评估", "at_time": "11:40", "grace_minutes": 12,
     "checklist": "买入价/份数/止盈止损/状态一律现读条件单台账（旧固定数值作废，待挂单档视为未生效）。"
                  "命中先写信号收件箱再推送；未命中完全静默；同条件当天不重复推送。"},
    {"code": "ledger_1435", "name": "14:35 台账刷新 + 发布", "at_time": "14:35", "grace_minutes": 20,
     "checklist": "同 09:31 轮：全表刷新、重建发布、回一行摘要。失败重试不超一次。"},
    {"code": "cond_eval_1440", "name": "14:40 条件单建议评估", "at_time": "14:40", "grace_minutes": 12,
     "checklist": "现读台账再评估；命中先写收件箱再推送，未命中静默；不得代下单、不得改台账。"},
    {"code": "intraday_sim", "name": "14:56 盘中模拟", "at_time": "14:56", "grace_minutes": 10,
     "checklist": "intraday_daily.py --write 按 SA 规则回放：跌破当日 VWAP-0.4% 买入、回到 VWAP 卖出、止损 -0.4%、14:50 强平。"
                  "只记第一轮；禁止事后挑最赚标的或改历史行。完成后记账、刷新 App、推一行结果。"},
    {"code": "close_pipeline", "name": "15:05 收盘全流程", "at_time": "15:05", "grace_minutes": 35,
     "checklist": "按序完成行情、资金面、批量引擎、每日扫描、模拟跟单、App 发布。上游失败在摘要首行点名。"
                  "SAME_BATCH_FAIL / SCAN_STALE 是正常红，照实上报不得凑绿。推送 ≤16 行。"},
    {"code": "ledger_1535", "name": "15:35 台账刷新 + 池日线", "at_time": "15:35", "grace_minutes": 25,
     "checklist": "全表刷新 + 重建发布；≥15:30 额外跑 pool_refresh.py 只追加新 K 线、不改历史，退出码 0 为通过，"
                  "非 0 立即推「池日线刷新失败」。"},
    {"code": "after_close_review", "name": "15:50 休盘复盘", "at_time": "15:50", "grace_minutes": 15,
     "checklist": "etf_review.py 输出 25 列写复盘表，缺失写「-」，写完读回校验。聊天回复 3–5 句 ≤180 字，不得估算或硬编码旧价位。"},
    {"code": "daily_finish", "name": "16:15 每日收尾", "at_time": "16:15", "grace_minutes": 20,
     "checklist": "selfcheck_plus.py 自检（含凭据连续性）、daily_report.py 出每日结论、采集系统健康数据。"
                  "发布必须走指定脚本并回读 app_deploy_ledger.csv 的 result 与 executor，禁止手拼命令。"},
]


def main():
    if len(sys.argv) < 2:
        print(__doc__, file=sys.stderr)
        return 2
    root = os.path.abspath(sys.argv[1])
    project = dict(PROJECT)
    project["source_path"] = root
    docs = []
    for rel in walk(root):
        try:
            docs.append(make_doc(root, rel))
        except Exception as e:                      # 单文件失败不影响整体
            print(f"跳过 {rel}：{e}", file=sys.stderr)
    for r in ROUTINES:
        r.setdefault("weekdays", "1,2,3,4,5")
        r.setdefault("status", "active")
    # v3.10：盯盘清单 = 池里的标的（文件名就是腾讯格式 symbol）
    watch = []
    pool_dir = os.path.join(root, "etfdata", "pool_adj")
    if os.path.isdir(pool_dir):
        for fn in sorted(os.listdir(pool_dir)):
            if fn.endswith(".json"):
                sym = fn[:-5]
                if sym[:2] in ("sh", "sz") and sym[2:].isdigit():
                    watch.append({"symbol": sym, "name": ""})
    pack = {"project": project, "make_primary": True, "replace_docs": True,
            "docs": docs, "routines": ROUTINES, "watchlist": watch}
    out = json.dumps(pack, ensure_ascii=False, indent=1)
    sys.stdout.write(out)
    print(f"\n\n[打包完成] 文件 {len(docs)} 条，{len(out.encode()) / 1024:.0f} KB", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
