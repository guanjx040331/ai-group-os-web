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
    pack = {"project": project, "make_primary": True, "replace_docs": True, "docs": docs}
    out = json.dumps(pack, ensure_ascii=False, indent=1)
    sys.stdout.write(out)
    print(f"\n\n[打包完成] 文件 {len(docs)} 条，{len(out.encode()) / 1024:.0f} KB", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
