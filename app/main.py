"""
AI Group OS · v3.2

在 v3.1（登录态/幂等派发/状态机/交易式迁移/限流/会话版本/用户管理）之上，接入真实 AI：
派发后按 4 步流水线依次调用对应引擎，产出落 subtasks.result，失败原因落 error_message，
任务级结果由 build_task_result() 自动汇总。引擎密钥只从环境变量读，不入库、不落盘。

新列：agents.provider（引擎键），由启动幂等迁移补齐，旧库直接沿用。
"""
from fastapi import FastAPI, Request, Depends, HTTPException, UploadFile, File, Form
from fastapi.responses import HTMLResponse, RedirectResponse, JSONResponse, StreamingResponse
from sqlalchemy import (create_engine, Column, Integer, String, Text, DateTime, ForeignKey, text,
                        Boolean, Float, func, or_)
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session, relationship
from datetime import datetime, timedelta
from typing import Optional, List
from html import escape as esc
from contextlib import asynccontextmanager
import re
import asyncio
import csv
import io
import json
import os
import tempfile
import secrets
import time

# v3.22：服务器时区是 UTC，但页面直接 strftime 显示库里存的时间，
# 结果「今天 06:58 建的任务」显示成「2026-12-31 22:58」，用户按显示时间对不上任何东西。
# 统一把进程时区设成北京，存储与显示就一致了，不用去改几十个格式化点。
# now_bj() 用的是显式 +8 的时区对象，不受这里影响。
try:
    os.environ["TZ"] = "Asia/Shanghai"
    time.tzset()
except Exception:
    pass
from zoneinfo import ZoneInfo
import sys
from urllib.parse import quote as url_quote

from jose import JWTError, jwt
from passlib.context import CryptContext
from pydantic import BaseModel
from fastapi import BackgroundTasks

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ai as ai_engine

# --------------------------------------------------------------------------- 配置
APP_VERSION = "v3.58"

# ---- 派发并发上限：防"点十下发四十次调用"把预算烧穿 ----
# 同时最多跑几个任务；多出来的排队等前面跑完（不是拒绝，也不是静默丢弃）
AI_MAX_CONCURRENT_TASKS = max(1, int(os.getenv("AI_MAX_CONCURRENT_TASKS", "2") or 2))
_pipeline_sem = None          # 懒创建，绑在当前事件循环上
PIPELINE_RUNNING: set = set() # 正在调 AI 的任务 id
PIPELINE_WAITING: set = set() # 已排队未开跑的任务 id


# v3.11：讨论模式会让同一任务内的多个岗位同时开口，单任务的串行保护在这里不适用，
# 所以要另有一道"进程内同时在飞的 AI 请求"闸门 —— 免费额度被 429 一次就是半小时白等。
try:
    AI_MAX_CONCURRENT_CALLS = max(1, int(os.getenv("AI_MAX_CONCURRENT_CALLS") or AI_MAX_CONCURRENT_TASKS))
except ValueError:
    AI_MAX_CONCURRENT_CALLS = max(1, AI_MAX_CONCURRENT_TASKS)
_call_sem = None


def call_semaphore():
    global _call_sem
    if _call_sem is None:
        _call_sem = asyncio.Semaphore(AI_MAX_CONCURRENT_CALLS)
    return _call_sem


def pipeline_semaphore():
    global _pipeline_sem
    if _pipeline_sem is None:
        _pipeline_sem = asyncio.Semaphore(AI_MAX_CONCURRENT_TASKS)
    return _pipeline_sem


def pipeline_busy(task_id: int) -> bool:
    return task_id in PIPELINE_RUNNING or task_id in PIPELINE_WAITING


# ---- 超时提醒（v3.7）：负数=关闭该项，0=即刻超时（排障用），正数=阈值分钟 ----
def _env_int(name: str, default: int) -> int:
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        print(f"⚠️  {name}={raw} 不是整数，按默认 {default} 处理", file=sys.stderr)
        return default


TIMEOUT_TASK_MIN = _env_int("TASK_TIMEOUT_MINUTES", 120)    # 已派发但一步没开始
TIMEOUT_SUB_MIN = _env_int("SUBTASK_TIMEOUT_MINUTES", 30)   # 执行中的步骤卡住
TIMEOUT_SWEEP_SEC = max(30, _env_int("TIMEOUT_SWEEP_SECONDS", 300))
# v3.9 例程：到点自动建单。北京时间为准；服务重启后最多补建 ROUTINE_MAX_LATE 分钟内的作业。
ROUTINE_TICK_SEC = max(10, _env_int("ROUTINE_TICK_SECONDS", 30))
ROUTINE_MAX_LATE_MIN = _env_int("ROUTINE_MAX_LATE_MINUTES", 240)

# ---- v3.11 预算与熔断（Phase 3）----
# 月度 token 硬顶：0 = 不限。超了直接拒绝新的派发/讨论，已跑完的照常收尾。
MONTHLY_TOKEN_BUDGET = max(0, _env_int("MONTHLY_TOKEN_BUDGET", 0))
# 财务岗单步上限：财务自己也不能无限花（一张成本表不该吃掉半本预算）
FINANCE_MAX_TOKENS = max(200, _env_int("FINANCE_MAX_TOKENS", 4000))
# 讨论协议：最多几轮"理解→争议→共识"，超过由平台主持人直接定稿
MAX_DISCUSS_ROUNDS = max(1, _env_int("MAX_DISCUSS_ROUNDS", 2))
# v3.25（Phase 4）：检查总结判不通过时最多自动打回几次。超过就把问题清单摆给用户，不再烧 token
MAX_REVIEW_ROUNDS = max(0, _env_int("MAX_REVIEW_ROUNDS", 2))
# 熔断：同一任务连续失败几次就停下等人（不烧钱硬跑）
TASK_FAIL_STREAK_LIMIT = max(1, _env_int("TASK_FAIL_STREAK_LIMIT", 3))


LEGACY_DEFAULT_SECRET = "your-secret-key-here-change-in-production"
DEFAULT_ADMIN_PASSWORD = os.getenv("ADMIN_PASSWORD", "admin123")

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./ai_group_os.db")
if DATABASE_URL.startswith("postgres://"):
    DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql://", 1)

IS_SQLITE = DATABASE_URL.startswith("sqlite")
# v3.19：AI 流水线在后台线程写库，前台请求也在写。SQLite 默认遇到锁直接报
# "database is locked"，表现就是派发失败、状态卡住。这里加 busy timeout，并在启动时开 WAL。
_connect_args = ({"check_same_thread": False, "timeout": 30} if IS_SQLITE else {})


def _sqlite_path() -> Optional[str]:
    if not IS_SQLITE:
        return None
    path = DATABASE_URL[len("sqlite:///"):]
    return path


SQLITE_PATH = _sqlite_path()


def _ensure_sqlite_dir() -> str:
    """库文件父目录不存在就先建。

    坑：变量改到 sqlite:////app/data/xxx.db 但卷还没挂上时，父目录不存在，
    SQLAlchemy 会在第一句 SQL 上抛 "unable to open database file"，整站 502。
    这里主动建目录，让"先改变量、后挂盘"的顺序也不会把站点搞挂。
    """
    if not (IS_SQLITE and SQLITE_PATH):
        return ""
    path = os.path.abspath(SQLITE_PATH)
    parent = os.path.dirname(path) or "."
    try:
        os.makedirs(parent, exist_ok=True)
        return ""
    except OSError as e:
        return f"无法创建数据库目录 {parent}：{e}"


SQLITE_DIR_ERROR = _ensure_sqlite_dir()


def _is_on_volume(path: str) -> bool:
    """库文件是否落在挂载卷上（Railway 的 Volume 会出现在 /proc/self/mountinfo）。

    比"路径是不是 /data 开头"可靠：挂到 /data 还是 /app/data 都能认出来，
    没挂卷时也不会骗自己说持久化生效了。
    """
    real = os.path.realpath(path or "")
    try:
        with open("/proc/self/mountinfo", "r") as f:
            for line in f:
                fields = line.split()
                if len(fields) < 5:
                    continue
                mount = fields[4]
                if not mount or mount == "/":
                    continue
                mount = mount.rstrip("/") or "/"
                if mount != "/" and (real == mount or real.startswith(mount + "/")):
                    return True
    except OSError:
        pass
    # 没有 mountinfo（非 Linux 环境）时退回旧的路径判断
    return real.startswith("/data/")


engine = create_engine(DATABASE_URL, connect_args=_connect_args, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 60 * 24
COOKIE_MAX_AGE = ACCESS_TOKEN_EXPIRE_MINUTES * 60


def _secret_dir() -> str:
    """密钥文件放在数据库同目录，跟着持久盘走。"""
    if SQLITE_PATH and SQLITE_PATH not in (":memory:",):
        d = os.path.dirname(os.path.abspath(SQLITE_PATH))
        if d:
            return d
    return os.getcwd()


def resolve_secret():
    """
    优先级：环境变量 JWT_SECRET > 落盘密钥文件 > 现场生成并落盘。
    旧版代码里的默认串一律不认（等于公开密钥，任何人都能签 token 冒充 admin）。
    """
    env = (os.getenv("JWT_SECRET") or "").strip()
    if env and env != LEGACY_DEFAULT_SECRET and len(env) >= 16:
        return env, "env"
    if env and env == LEGACY_DEFAULT_SECRET:
        print("⚠️  检测到 JWT_SECRET 仍是旧版默认串，已忽略并改用随机密钥。", file=sys.stderr)

    key_file = os.path.join(_secret_dir(), "jwt_secret.key")
    try:
        if os.path.exists(key_file):
            with open(key_file, "r", encoding="utf-8") as f:
                saved = f.read().strip()
            if len(saved) >= 32:
                return saved, f"file:{key_file}"
        new_secret = secrets.token_urlsafe(48)
        with open(key_file, "w", encoding="utf-8") as f:
            f.write(new_secret)
        try:
            os.chmod(key_file, 0o600)
        except OSError:
            pass
        return new_secret, f"generated:{key_file}"
    except OSError as e:
        # 只读文件系统：退化为进程内随机密钥（重启后登录态失效，但不留公开密钥）
        print(f"⚠️  无法写入密钥文件（{e}），改用进程内随机密钥；重启后需重新登录。", file=sys.stderr)
        return secrets.token_urlsafe(48), "memory"


SECRET_KEY, SECRET_SOURCE = resolve_secret()

# 子任务流水线：角色 -> (子任务标题, 说明)。顺序即执行顺序。
DISPATCH_PLAN = [
    ("product_manager", "需求分析", "分析任务需求，输出需求清单与验收标准"),
    ("architect", "方案设计", "给出技术方案与实现路径"),
    ("developer", "执行处理", "按方案落地实现"),
    # v3.29：执行员。开发出方案与代码，执行员负责"照着跑"：命令、参数、数据、例程，
    # 并如实交代跑了没有、结果是什么。第 3 步名字保持不变，历史任务的子任务标题才对得上。
    ("executor", "任务执行", "具体执行：跑命令、调工具、抓数据、跑例程，给出可复制的执行步骤与真实结果"),
    ("tester", "检查总结", "验证结果并输出检查总结"),
    # v3.3：财务岗（成本/预算/投产比/风险），排在最后做收口
    ("finance", "财务审核", "核算成本、评估预算、分析投入产出比与财务风险"),
]
SUBTASK_ORDER = [t for _, t, _ in DISPATCH_PLAN]

TASK_STATUS_TEXT = {"pending": "待处理", "dispatched": "已派发", "completed": "已完成"}
TASK_STATUS_COLOR = {"pending": "#f39c12", "dispatched": "#3498db", "completed": "#27ae60"}
SUBTASK_STATUS_TEXT = {"pending": "待处理", "in_progress": "进行中", "completed": "已完成", "failed": "失败"}
SUBTASK_STATUS_COLOR = {"pending": "#f39c12", "in_progress": "#3498db", "completed": "#27ae60", "failed": "#e74c3c"}

PAGE_SIZE = 10
# 仍在用默认口令的账号（启动时算一次，避免每页都跑 bcrypt 校验）
DEFAULT_PW_USERS: set = set()


# --------------------------------------------------------------------------- 模型
# v3.1：新增列一律走启动幂等迁移（REQUIRED_COLUMNS），不要求手工改库
class User(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True, index=True)
    username = Column(String, unique=True, index=True)
    hashed_password = Column(String)
    role = Column(String, default="user")
    created_at = Column(DateTime, default=datetime.now)
    # v3.1：会话版本号。改密/重置密码时 +1，旧 token 立即失效
    token_version = Column(Integer, default=0)
    # v3.5：上次把消息标为已读的时间（未读数 = created_at 晚于它的条数）；旧库由启动迁移补齐
    last_read_at = Column(DateTime, nullable=True)
    tasks = relationship("Task", back_populates="creator")


class Agent(Base):
    __tablename__ = "agents"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, index=True)
    role = Column(String, index=True)
    # v3.2：该员工用哪个 AI 引擎（kimi/deepseek/doubao/...），旧库由启动迁移补齐
    provider = Column(String, nullable=True)
    capability_profile = Column(Text)
    status = Column(String, default="active")
    # v3.37：自定义岗位。in_pipeline=1 时该岗位会作为额外一步插进流水线，插在哪由 step_after 决定
    in_pipeline = Column(Integer, default=0)
    step_after = Column(String, default="")
    step_title = Column(String, default="")
    created_at = Column(DateTime, default=datetime.now)
    subtasks = relationship("SubTask", back_populates="agent")


class Task(Base):
    __tablename__ = "tasks"
    id = Column(Integer, primary_key=True, index=True)
    title = Column(String, index=True)
    description = Column(Text)
    status = Column(String, default="pending")
    priority = Column(Integer, default=1)
    created_by = Column(Integer, ForeignKey("users.id"))
    created_at = Column(DateTime, default=datetime.now)
    # v3 新增：整任务的最终产出汇总 + 完成时间（旧库由启动迁移自动补齐）
    result = Column(Text, nullable=True)
    completed_at = Column(DateTime, nullable=True)
    # v3.24：平台自己写的一页纸总结（400 字），产出太长时不用通读
    summary = Column(Text, nullable=True)
    summary_at = Column(DateTime, nullable=True)
    # v3.27：总结失败的原因要留在页面上，否则卡片一片空白，用户不知道是没跑还是跑挂了
    summary_error = Column(Text, nullable=True)
    # v3.30：派发与自愈的关键节点（谁、什么时候、建了几个、失败在哪一步），页面直接显示
    dispatch_note = Column(Text, nullable=True)
    # v3.31：总结失败过几次。限流（429）多半是暂时的，允许后台再试，最多 3 次
    summary_tries = Column(Integer, default=0)
    # v3.24（P0-1）：讨论质量评分（0-100）与分项说明，纯规则算，不花 token
    disc_score = Column(Integer, nullable=True)
    disc_notes = Column(Text, nullable=True)
    # v3.25（Phase 4）：评审回环 —— 检查总结判不通过就自动打回重做
    review_round = Column(Integer, default=0)
    review_feedback = Column(Text, nullable=True)
    # v3.25：返工到上限仍判不通过 —— 任务跑完了，但方案没达标，页面要明说，别让"已完成"误导
    review_failed = Column(Integer, default=0)
    # v3.7：超时提醒时间戳，避免同一个任务被反复提醒
    timeout_notified_at = Column(DateTime, nullable=True)
    # v3.8：任务归属项目（旧库由启动迁移补齐；为空时按主项目处理）
    project_id = Column(Integer, ForeignKey("projects.id"), nullable=True)
    # v3.9：由哪条例程自动建成（为空=人建的）
    routine_id = Column(Integer, ForeignKey("routines.id"), nullable=True)
    run_date = Column(String, default="")
    # v3.11：走流水线还是走讨论（pipeline / discussion）；熔断用连续失败计数
    mode = Column(String, default="pipeline")
    fail_streak = Column(Integer, default=0)
    circuit_open_at = Column(DateTime, nullable=True)   # 非空=已熔断，等人手动放行
    # v3.23：只读分享令牌（为空=没开分享）。给「把产出整段复制出来」用，不用登录
    share_token = Column(String, nullable=True)
    creator = relationship("User", back_populates="tasks")
    subtasks = relationship("SubTask", back_populates="task", cascade="all, delete-orphan")


class SubTask(Base):
    __tablename__ = "subtasks"
    id = Column(Integer, primary_key=True, index=True)
    task_id = Column(Integer, ForeignKey("tasks.id"))
    title = Column(String)
    description = Column(Text)
    assigned_to = Column(Integer, ForeignKey("agents.id"), nullable=True)
    status = Column(String, default="pending")  # pending / in_progress / completed / failed
    result = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.now)
    # v3 新增：失败留痕与重试计数
    error_message = Column(Text, nullable=True)
    started_at = Column(DateTime, nullable=True)
    # v3.2：实际执行的引擎（可能因回退与员工默认引擎不同），便于事后核对
    provider = Column(String, nullable=True)
    # v3.24（P0-3）：失败原因分类，便于统计"到底是穷还是不会"
    error_type = Column(String, nullable=True)
    # v3.24（P0-2）：产出格式是否合格（1 合格 / 0 偏简）。只标注，不拦截
    format_ok = Column(Integer, nullable=True)
    retry_count = Column(Integer, default=0)
    completed_at = Column(DateTime, nullable=True)
    failed_at = Column(DateTime, nullable=True)
    # v3.7：超时提醒时间戳（步骤级），同样只提醒一次
    timeout_notified_at = Column(DateTime, nullable=True)
    # v3.43：返工前的上一版正文。返工时不清空它，重跑按「定点修订」而不是从零重写
    prev_result = Column(Text, nullable=True)
    task = relationship("Task", back_populates="subtasks")
    agent = relationship("Agent", back_populates="subtasks")


class Message(Base):
    __tablename__ = "messages"
    id = Column(Integer, primary_key=True, index=True)
    message_type = Column(String)
    content = Column(Text)
    sender_id = Column(Integer, ForeignKey("users.id"), nullable=True)
    receiver_id = Column(Integer, ForeignKey("agents.id"), nullable=True)
    task_id = Column(Integer, ForeignKey("tasks.id"), nullable=True)
    subtask_id = Column(Integer, ForeignKey("subtasks.id"), nullable=True)
    created_at = Column(DateTime, default=datetime.now)


class Project(Base):
    """v3.8：项目层。个人金融这类"长期主战场"要有个容器，任务挂在它下面，AI 才知道自己在给谁干活。"""
    __tablename__ = "projects"
    id = Column(Integer, primary_key=True, index=True)
    code = Column(String, unique=True, index=True)   # 短代号，如 finance
    name = Column(String)
    brief = Column(Text, default="")      # 项目背景与目标（会注入 AI 提示）
    rules = Column(Text, default="")      # 纪律/约束条目（同样注入）
    status = Column(String, default="active")   # active / archived
    is_primary = Column(Boolean, default=False)  # 主项目：未指定项目的任务默认用它
    source_path = Column(String, default="")     # 原始资料所在位置（仅供参考，平台不读它）
    webhook_token = Column(String, default="")   # 外部脚本回填作业结果用的令牌
    created_at = Column(DateTime, default=datetime.now)
    updated_at = Column(DateTime, default=datetime.now)


class ProjectDoc(Base):
    """v3.8：项目资料索引。文本类存正文（有上限），二进制/大数据只登记元数据。"""
    __tablename__ = "project_docs"
    id = Column(Integer, primary_key=True, index=True)
    project_id = Column(Integer, ForeignKey("projects.id"), index=True)
    title = Column(String)
    category = Column(String, default="文档")   # 文档 / 纪律 / 台账 / 代码 / 数据 / 报告
    path = Column(String, default="")
    ext = Column(String, default="")
    size = Column(Integer, default=0)
    excerpt = Column(Text, default="")          # 正文或摘要
    created_at = Column(DateTime, default=datetime.now)


class AIProvider(Base):
    """v3.47：平台自主接入的引擎。
    密钥在这里是**密文**（Fernet，密钥由 JWT_SECRET 派生），页面只显示末 4 位、不回显明文。
    为什么破例入库：环境变量只能事先在 Railway 手工配，做不到「平台自己接一家」。
    """
    __tablename__ = "ai_providers"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, unique=True, index=True)      # engine key，如 cursor
    display = Column(String, default="")
    base_url = Column(String, default="")
    model = Column(String, default="")
    key_enc = Column(Text, default="")
    key_tail = Column(String, default="")
    strengths = Column(String, default="")
    enabled = Column(Boolean, default=True)
    source = Column(String, default="radar")            # radar / manual
    notes = Column(Text, default="")
    created_at = Column(DateTime, default=datetime.now)
    verified_at = Column(DateTime, nullable=True)
    last_error = Column(Text, default="")


class AIEngineMute(Base):
    """v3.55：把某家引擎「停用但保留密钥」。
    为什么不删 Key：旧 Key 可能还要留档/以后复用；env 里的 Key 删掉要回 Railway 改变量、等重启。
    停用只挡路由（不选它、不回退到它），密钥一个字都不动，随时可以再启用。
    """
    __tablename__ = "ai_engine_mutes"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, unique=True, index=True)
    reason = Column(String, default="")
    created_at = Column(DateTime, default=datetime.now)


class AIDiscovery(Base):
    """v3.47：AI 雷达里的候选。状态机：待评估 → 已评估 → 已接入 / 已拒绝。"""
    __tablename__ = "ai_discovery"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, default="")
    vendor = Column(String, default="")
    doc_url = Column(String, default="")
    doc_title = Column(String, default="")
    parsed = Column(Text, default="")                   # 文档解析出来的 JSON
    status = Column(String, default="待评估")
    notes = Column(Text, default="")
    provider_name = Column(String, default="")
    created_at = Column(DateTime, default=datetime.now)
    updated_at = Column(DateTime, default=datetime.now)


class AIIntegrationLog(Base):
    """v3.47：接入每一步都留痕，失败原因不许丢。"""
    __tablename__ = "ai_integration_logs"
    id = Column(Integer, primary_key=True, index=True)
    discovery_id = Column(Integer, index=True)
    step = Column(String, default="")
    status = Column(String, default="")
    detail = Column(Text, default="")
    created_at = Column(DateTime, default=datetime.now)


class Routine(Base):
    """v3.9：例程。把"每天几点该干什么"写进库，到点自动建单，脚本跑完回填结果。
    平台接管的是调度与账目；真正跑脚本的仍是外面那套环境。"""
    __tablename__ = "routines"
    id = Column(Integer, primary_key=True, index=True)
    project_id = Column(Integer, ForeignKey("projects.id"), index=True)
    code = Column(String, unique=True, index=True)     # 如 pre_market_check
    name = Column(String)                              # 如 09:00 盘前自检
    at_time = Column(String, default="09:00")          # 北京时间 HH:MM
    weekdays = Column(String, default="1,2,3,4,5")     # 1=周一 … 7=周日
    checklist = Column(Text, default="")               # 这一步到底要做什么（写进任务描述）
    grace_minutes = Column(Integer, default=15)        # 建单后多久没回填算超时
    status = Column(String, default="active")          # active / paused
    # v3.10：谁来干。空串=外部脚本回填；fetch_daily/gate_calc=平台自己算完直接回填
    executor = Column(String, default="")
    last_run_date = Column(String, default="")         # 最近一次建单日期 YYYY-MM-DD
    last_status = Column(String, default="")           # ok / fail / timeout
    last_report = Column(Text, default="")
    last_report_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=datetime.now)


class Quote(Base):
    """v3.10：平台自己的行情库。日线一根一行，来源腾讯（前复权）。"""
    __tablename__ = "quotes"
    id = Column(Integer, primary_key=True, index=True)
    symbol = Column(String, index=True)     # sh518880
    date = Column(String, index=True)       # YYYY-MM-DD
    open = Column(Float)
    close = Column(Float)
    high = Column(Float)
    low = Column(Float)
    vol = Column(Float)


class WatchItem(Base):
    """v3.10：盯盘清单。哪些标的进池，是项目包带来的，不由代码写死。"""
    __tablename__ = "watchlist"
    id = Column(Integer, primary_key=True, index=True)
    project_id = Column(Integer, ForeignKey("projects.id"), index=True)
    symbol = Column(String, index=True)
    name = Column(String, default="")
    enabled = Column(Boolean, default=True)


class Discussion(Base):
    """v3.11：共享黑板。多岗位讨论时每条发言落一行，AI 与人都读它，不再靠"前序产出"串成一串。
    visibility 是岗位频道隔离：public 大家可见；role:xxx 只有该岗位与主持人可见。"""
    __tablename__ = "discussions"
    id = Column(Integer, primary_key=True, index=True)
    project_id = Column(Integer, ForeignKey("projects.id"), nullable=True, index=True)
    task_id = Column(Integer, ForeignKey("tasks.id"), nullable=True, index=True)
    round_no = Column(Integer, default=1)          # 第几轮
    stage = Column(String, default="understand")   # understand / debate / consensus / final
    speaker = Column(String, default="")           # 岗位 role，或 platform（主持人）
    content = Column(Text, default="")
    visibility = Column(String, default="public")  # public / role:developer ...
    decided_by = Column(String, default="")        # final 段：platform=平台裁决，否则 AI
    created_at = Column(DateTime, default=datetime.now)


class TokenUsage(Base):
    """v3.11：token 流水。每次 AI 调用一行，预算按它算，不给"大致花了多少"留口子。"""
    __tablename__ = "token_usage"
    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=True)
    task_id = Column(Integer, ForeignKey("tasks.id"), nullable=True, index=True)
    engine = Column(String, default="")
    step = Column(String, default="")
    prompt_tokens = Column(Integer, default=0)
    completion_tokens = Column(Integer, default=0)
    total_tokens = Column(Integer, default=0)
    estimated = Column(Boolean, default=False)     # 接口没给 usage 时按字符估算，标记出来
    created_at = Column(DateTime, default=datetime.now, index=True)


class EngineProfile(Base):
    """v3.41：引擎画像。每次调用后增量更新，用来算「这个岗位该用哪家、备胎是谁」。
    全部数字都是从真实调用统计出来的，不写死任何「谁更强」的结论。"""
    __tablename__ = "engine_profiles"
    id = Column(Integer, primary_key=True, index=True)
    engine_name = Column(String, index=True, unique=True)
    total_calls = Column(Integer, default=0)
    failed_calls = Column(Integer, default=0)
    avg_seconds = Column(Float, default=0.0)
    avg_tokens = Column(Integer, default=0)
    avg_quality = Column(Float, default=0.0)
    errors = Column(Text, default="")          # JSON：{"限流": 3, "超时": 1}
    last_updated = Column(DateTime, default=datetime.now)


class AgentProfile(Base):
    """v3.41：员工档案。一个岗位一行，记录表现与推荐的主备引擎及理由。"""
    __tablename__ = "agent_profiles"
    id = Column(Integer, primary_key=True, index=True)
    agent_id = Column(Integer, index=True)
    role = Column(String, index=True)
    total_steps = Column(Integer, default=0)
    done_steps = Column(Integer, default=0)
    avg_quality = Column(Float, default=0.0)
    recent = Column(Text, default="")           # 最近 3 次产出摘要
    primary_engine = Column(String, default="")
    primary_reason = Column(Text, default="")
    backup_engines = Column(Text, default="")   # JSON 列表
    backup_reasons = Column(Text, default="")   # JSON 字典
    switch_conditions = Column(Text, default="")
    last_updated = Column(DateTime, default=datetime.now)


class RoleMatchLog(Base):
    """v3.41：岗位匹配记录。建任务时给了什么推荐、用户有没有采纳，都留痕。"""
    __tablename__ = "role_match_logs"
    id = Column(Integer, primary_key=True, index=True)
    task_id = Column(Integer, index=True)
    recommended_role = Column(String, default="")
    recommended_engine = Column(String, default="")
    match_score = Column(Float, default=0.0)
    match_reason = Column(Text, default="")
    accepted = Column(Boolean, default=False)
    created_at = Column(DateTime, default=datetime.now)


class Knowledge(Base):
    """v3.13：记忆库。分两种口径存，别混着用 ——
    scope=project 记「这个项目踩过什么坑」，scope=role 记「这个岗位擅长什么」。
    source 是防污染的关键：mock 端点跑出来的东西不许当真经验，推荐时默认不推。"""
    __tablename__ = "knowledge"
    id = Column(Integer, primary_key=True, index=True)
    scope = Column(String, default="project", index=True)     # project / role
    project_id = Column(Integer, ForeignKey("projects.id"), nullable=True, index=True)
    role = Column(String, default="", index=True)             # scope=role 时用
    title = Column(String, default="")
    content = Column(Text, default="")
    tags = Column(String, default="", index=True)             # 逗号分隔，供关键词匹配
    source = Column(String, default="manual", index=True)     # real 真AI / mock 假端点 / manual 人写
    confidence = Column(Integer, default=50)                  # 0-100，人工写的默认 80
    hits = Column(Integer, default=0)                         # 被推荐过几次
    created_at = Column(DateTime, default=datetime.now)
    updated_at = Column(DateTime, default=datetime.now)


class ProjectTemplate(Base):
    """v3.13：项目模板。「开发 App」「写报告」「做调研」各自该有哪些例程、什么口径的 brief，
    存成模板后一键生成，不用每次从空白开始想。"""
    __tablename__ = "project_templates"
    id = Column(Integer, primary_key=True, index=True)
    code = Column(String, unique=True, index=True)
    name = Column(String)
    desc = Column(Text, default="")
    brief = Column(Text, default="")        # 项目背景模板
    rules = Column(Text, default="")        # 纪律模板
    routines = Column(Text, default="[]")   # JSON：[{code,name,at_time,weekdays,checklist,grace_minutes}]
    created_at = Column(DateTime, default=datetime.now)


class Tool(Base):
    """v3.12：工具。平台能做的事不该只藏在代码里 —— 注册成工具后，手机上点一下就能调，
    谁可用、一天能调几次、调了几次都留痕。kind=builtin 走平台内置实现，kind=http 走外部端点。"""
    __tablename__ = "tools"
    id = Column(Integer, primary_key=True, index=True)
    code = Column(String, unique=True, index=True)      # 短代号，如 pool_gate
    name = Column(String)
    kind = Column(String, default="builtin")            # builtin / http
    builtin = Column(String, default="")                # 内置实现名（等于 code 时省略）
    endpoint = Column(String, default="")               # http 类工具的地址
    method = Column(String, default="POST")
    desc = Column(Text, default="")
    config = Column(Text, default="{}")                 # JSON：默认参数、请求头等
    enabled = Column(Boolean, default=True)
    min_role = Column(String, default="user")           # admin / user
    max_calls_per_day = Column(Integer, default=0)      # 0 = 不限
    owner_project_id = Column(Integer, ForeignKey("projects.id"), nullable=True)
    version = Column(String, default="1")
    created_at = Column(DateTime, default=datetime.now)


class ToolRun(Base):
    """v3.12：工具调用流水。调了几次、成没成、花了多久，一行一条，不给"大概调过"留口子。"""
    __tablename__ = "tool_runs"
    id = Column(Integer, primary_key=True, index=True)
    tool_id = Column(Integer, ForeignKey("tools.id"), index=True)
    tool_code = Column(String, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=True)
    user_name = Column(String, default="")
    args = Column(Text, default="{}")
    ok = Column(Boolean, default=False)
    output = Column(Text, default="")
    error = Column(Text, default="")
    ms = Column(Integer, default=0)
    created_at = Column(DateTime, default=datetime.now, index=True)


class AuditLog(Base):
    """v3.5：操作日志。谁在什么时候对什么做了什么，独立于消息流水（消息面向业务、审计面向追责）。"""
    __tablename__ = "audit_logs"
    id = Column(Integer, primary_key=True, index=True)
    actor_id = Column(Integer, nullable=True)
    actor_name = Column(String, default="")
    action = Column(String, index=True)       # 登录 / 创建任务 / 删除任务 / 派发 / 导出 ...
    target_type = Column(String, default="")  # task / user / agent / export
    target_id = Column(Integer, nullable=True)
    detail = Column(Text, default="")
    ip = Column(String, default="")
    created_at = Column(DateTime, default=datetime.now)


class TaskCreate(BaseModel):
    title: str
    description: str
    priority: int = 1


# --------------------------------------------------------------------------- 工具
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def verify_password(plain, hashed) -> bool:
    try:
        return pwd_context.verify(plain, hashed)
    except Exception:
        return False


def get_password_hash(password: str) -> str:
    return pwd_context.hash(password)


def create_access_token(user: "User") -> str:
    payload = {
        "sub": user.username,
        "ver": int(user.token_version or 0),
        "exp": datetime.now() + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES),
    }
    return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)


def get_current_user(request: Request, db: Session):
    token = request.cookies.get("token")
    if not token:
        raise HTTPException(status_code=401, detail="未登录")
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        username = payload.get("sub")
        if not username:
            raise HTTPException(status_code=401, detail="登录凭证无效")
    except JWTError:
        raise HTTPException(status_code=401, detail="登录凭证已过期")
    user = db.query(User).filter(User.username == username).first()
    if user is None:
        raise HTTPException(status_code=401, detail="账号不存在")
    # 会话版本比对：改密/被重置后，旧 token 立刻作废（不只是清 cookie）
    token_ver = payload.get("ver", 0)
    if int(token_ver or 0) != int(user.token_version or 0):
        raise HTTPException(status_code=401, detail="登录凭证已失效，请重新登录")
    return user


def get_user_optional(request: Request, db: Session):
    try:
        return get_current_user(request, db)
    except HTTPException:
        return None


def is_https(request: Request) -> bool:
    """Railway 在边缘终结 TLS，用 x-forwarded-proto 判断真实协议。"""
    proto = (request.headers.get("x-forwarded-proto") or "").split(",")[0].strip().lower()
    if proto:
        return proto == "https"
    return request.url.scheme == "https"


def set_auth_cookie(response, token: str, secure: bool = False):
    response.set_cookie(
        key="token", value=token, max_age=COOKIE_MAX_AGE,
        path="/", httponly=True, samesite="lax", secure=secure,
    )
    return response


# ---- 登录限流：内存滑动窗口。公网 + 默认口令，不设限等于开着门让人穷举 ----
# 账号维度 5 次即锁；IP 维度阈值放宽到 30 次，只拦扫号撞库，避免共享出口 IP 被误伤。
LOGIN_FAILS: dict = {}          # key -> [timestamp, ...]
LOGIN_WINDOW_SEC = 600          # 统计窗口 10 分钟
LOGIN_MAX_FAILS_USER = 5
LOGIN_MAX_FAILS_IP = 30
LOGIN_LOCK_SEC = 600            # 锁 10 分钟


def _hits(key: str, now: float) -> list:
    hits = [t for t in LOGIN_FAILS.get(key, []) if now - t < LOGIN_WINDOW_SEC]
    LOGIN_FAILS[key] = hits
    return hits


def login_locked(username: str, ip: str) -> int:
    """返回还需等待的秒数，0 表示未锁定。"""
    now = datetime.now().timestamp()
    worst = 0
    for key, limit in (("u:" + username.lower(), LOGIN_MAX_FAILS_USER),
                       ("ip:" + ip, LOGIN_MAX_FAILS_IP)):
        hits = _hits(key, now)
        if len(hits) >= limit:
            wait = int(LOGIN_WINDOW_SEC - (now - hits[len(hits) - limit])) + 1
            worst = max(worst, min(wait, LOGIN_LOCK_SEC))
    return worst


def record_login_fail(username: str, ip: str) -> None:
    now = datetime.now().timestamp()
    LOGIN_FAILS.setdefault("u:" + username.lower(), []).append(now)
    LOGIN_FAILS.setdefault("ip:" + ip, []).append(now)


def remaining_tries(username: str) -> int:
    hits = _hits("u:" + username.lower(), datetime.now().timestamp())
    return max(0, LOGIN_MAX_FAILS_USER - len(hits))


def clear_login_fails(username: str) -> None:
    """登录成功只清账号计数；IP 计数保留，避免换个密码就重置爆破计数。"""
    LOGIN_FAILS.pop("u:" + username.lower(), None)


def is_admin(user: User) -> bool:
    return bool(user) and user.role == "admin"


def can_access(user: User, task: Task) -> bool:
    return is_admin(user) or task.created_by == user.id


def log_message(db: Session, mtype: str, content: str, user: Optional[User] = None,
                task_id: Optional[int] = None, subtask_id: Optional[int] = None):
    """所有动作都往消息表追加一条，形成只增不改的审计流水。"""
    db.add(Message(message_type=mtype, content=content, sender_id=user.id if user else None,
                   task_id=task_id, subtask_id=subtask_id))


# ---- v3.5 操作日志：只增不改，不提供任何删除入口 ----
def audit(db: Session, actor: Optional[User], action: str, target_type: str = "",
          target_id: Optional[int] = None, detail: str = "", request: Optional[Request] = None):
    """记一条操作日志。调用方负责 commit；这里只 add，避免与业务事务互相干扰。"""
    ip = ""
    if request is not None:
        ip = (request.headers.get("x-forwarded-for") or "").split(",")[0].strip() \
             or (request.client.host if request.client else "")
    db.add(AuditLog(actor_id=actor.id if actor else None,
                    actor_name=actor.username if actor else "(未登录)",
                    action=action, target_type=target_type, target_id=target_id,
                    detail=(detail or "")[:1000], ip=ip[:60]))


# ---- v3.5 消息分组：把 19 种 message_type 归成 5 组，避免页面上堆一长串按钮 ----
MSG_GROUPS = [
    ("", "全部", ()),
    ("ai", "AI 执行", ("AI 呼叫", "AI 产出", "AI 失败", "AI 待配置", "AI 补跑", "AI 测试")),
    ("task", "任务", ("任务创建", "任务派发", "任务完成", "任务重置", "任务删除", "任务状态")),
    ("step", "步骤", ("子任务开始", "子任务完成", "子任务失败", "子任务重试")),
    ("secure", "账号与安全", ("账号注册", "安全", "安全告警", "引擎绑定")),
    ("alert", "提醒", ("超时提醒",)),
]
MSG_GROUP_MAP = {key: types for key, _label, types in MSG_GROUPS if key}


def visible_messages_query(db: Session, user: User):
    """当前用户有权看到的全部消息（管理员看全部，成员看自己的 + 自己任务下的）。"""
    q = db.query(Message)
    if not is_admin(user):
        q = q.filter((Message.sender_id == user.id) | (Message.task_id.in_(
            db.query(Task.id).filter(Task.created_by == user.id)
        )))
    return q


def unread_count(db: Session, user: Optional[User]) -> int:
    """未读数 = 可见消息里 created_at 晚于 last_read_at 的条数。"""
    if not user:
        return 0
    q = visible_messages_query(db, user)
    if user.last_read_at:
        q = q.filter(Message.created_at > user.last_read_at)
    return q.count()


def goto_login() -> RedirectResponse:
    return RedirectResponse(url="/login", status_code=303)


def notice_from(request: Request) -> str:
    """用 query 参数传一次性提示，不引 flash 依赖。"""
    ok = request.query_params.get("ok")
    err = request.query_params.get("err")
    if ok:
        return f'<div class="flash ok">{esc(ok)}</div>'
    if err:
        return f'<div class="flash err">{esc(err)}</div>'
    return ""


# --------------------------------------------------------------------------- 页面骨架
BASE_CSS = """
    * { margin: 0; padding: 0; box-sizing: border-box; }
    body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: #f5f7fa; color: #333; }
    a { text-decoration: none; }
    .header { background: #fff; padding: 18px 20px; box-shadow: 0 2px 10px rgba(0,0,0,.08); display: flex; justify-content: space-between; align-items: center; gap: 12px; flex-wrap: wrap; }
    .header h1 { color: #2c3e50; font-size: 1.5em; }
    .header .who { color: #667eea; font-size: .9em; }
    .header .who a { color: #667eea; margin-left: 10px; }
    .nav { background: #2c3e50; padding: 12px 20px; display: flex; gap: 18px; flex-wrap: wrap; }
    .nav a { color: #fff; font-weight: 500; padding: 4px 2px; }
    .nav a:hover, .nav a.active { color: #3498db; }
    .nav-dot { display: inline-block; margin-left: 5px; min-width: 17px; padding: 0 5px; height: 17px; line-height: 17px; text-align: center; background: #e74c3c; color: #fff; border-radius: 9px; font-size: 11px; font-weight: 700; vertical-align: top; }
    .container { max-width: 820px; margin: 26px auto 60px; padding: 0 18px; }
    .card { background: #fff; border-radius: 15px; padding: 26px; margin-bottom: 18px; box-shadow: 0 2px 10px rgba(0,0,0,.08); }
    .card h2, .card h3 { color: #2c3e50; margin-bottom: 14px; }
    .muted { color: #888; font-size: .92em; line-height: 1.7; }
    .btn { display: inline-block; background: linear-gradient(135deg,#667eea,#764ba2); color: #fff; padding: 12px 26px; border-radius: 24px; font-weight: 700; margin: 6px 8px 6px 0; border: none; cursor: pointer; font-size: 15px; }
    .btn:hover { opacity: .92; }
    .btn-ghost { background: #eceef4; color: #4b4f63; }
    .btn-green { background: linear-gradient(135deg,#27ae60,#2ecc71); }
    .btn-red { background: #e74c3c; }
    .btn-blue { background: #3498db; }
    .btn-sm { padding: 8px 18px; font-size: 13px; border-radius: 18px; }
    .btn:disabled { opacity: .55; cursor: not-allowed; }
    .badge { display: inline-block; padding: 4px 13px; border-radius: 15px; color: #fff; font-size: .82em; }
    .row { display: flex; justify-content: space-between; align-items: center; gap: 10px; flex-wrap: wrap; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 12px; margin: 16px 0; }
    .stat { background: #f8f9fa; border-left: 4px solid #667eea; border-radius: 10px; padding: 14px; }
    .stat b { display: block; font-size: 1.6em; color: #2c3e50; }
    .stat span { color: #888; font-size: .85em; }
    .list-item { background: #fff; border-radius: 15px; padding: 22px; margin-bottom: 16px; box-shadow: 0 2px 10px rgba(0,0,0,.08); }
    .list-item h3 { color: #2c3e50; font-size: 1.15em; margin-bottom: 10px; }
    .list-item.unread { border-left: 4px solid #e74c3c; }
    .audit-row { border-bottom: 1px solid #eef1f6; padding: 12px 0; font-size: .95em; }
    .audit-row:last-child { border-bottom: none; }
    .audit-row .who { color: #667eea; font-weight: 600; }
    .audit-row .act { color: #2c3e50; font-weight: 600; }
    .audit-row .when { color: #aaa; font-size: .85em; }
    .meta { color: #999; font-size: .88em; display: flex; gap: 16px; flex-wrap: wrap; margin: 10px 0; }
    .subtask { background: #f8f9fa; border-left: 4px solid #667eea; border-radius: 0 10px 10px 0; padding: 18px; margin-bottom: 14px; }
    .subtask h4 { color: #2c3e50; margin-bottom: 8px; }
    .subtask .result { background: #fff; border: 1px dashed #cfd6e4; border-radius: 8px; padding: 12px; margin-top: 10px; white-space: pre-wrap; color: #444; line-height: 1.7; }
    .progress { height: 10px; background: #e6e9f0; border-radius: 6px; overflow: hidden; margin: 10px 0 4px; }
    .progress i { display: block; height: 100%; background: linear-gradient(90deg,#667eea,#2ecc71); }
    input, textarea, select { width: 100%; padding: 13px; border: 2px solid #e0e0e0; border-radius: 10px; font-size: 16px; font-family: inherit; }
    input:focus, textarea:focus, select:focus { outline: none; border-color: #667eea; }
    textarea { min-height: 110px; resize: vertical; }
    label { display: block; color: #333; margin-bottom: 8px; font-weight: 500; }
    .form-group { margin-bottom: 18px; }
    .flash { border-radius: 10px; padding: 13px 16px; margin-bottom: 16px; font-size: .95em; }
    .flash.ok { background: #e8f7ee; color: #1b6b3a; border-left: 4px solid #27ae60; }
    .flash.err { background: #fdecea; color: #a12b20; border-left: 4px solid #e74c3c; }
    .warn { background: #fff8e1; color: #8a6100; border-left: 4px solid #f39c12; border-radius: 10px; padding: 13px 16px; margin-bottom: 16px; font-size: .95em; }
    .empty { text-align: center; color: #999; padding: 50px 20px; background: #fff; border-radius: 15px; }
    .pager { display: flex; gap: 10px; justify-content: center; margin-top: 18px; }
    @media (max-width: 520px) { .header h1 { font-size: 1.25em; } .container { padding: 0 12px; } }
    /* ---- v3.6 看板 ---- */
    .board { display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 14px; align-items: start; }
    .board-col { background: #eef1f6; border-radius: 14px; padding: 12px; }
    .board-col h3 { font-size: 1em; color: #2c3e50; margin-bottom: 10px; display: flex; justify-content: space-between; align-items: center; }
    .board-col h3 span { color: #8592a6; font-weight: 500; font-size: .9em; }
    .board-card { background: #fff; border-radius: 11px; padding: 13px; margin-bottom: 10px; box-shadow: 0 1px 4px rgba(0,0,0,.06); }
    .board-card a.t { color: #2c3e50; font-weight: 600; display: block; margin-bottom: 7px; line-height: 1.45; }
    .board-card .tiny { color: #93a0b4; font-size: .82em; }
    /* ---- v3.6 统计 ---- */
    .bar-row { display: flex; align-items: center; gap: 10px; margin-bottom: 8px; font-size: .92em; }
    .bar-row .lbl { width: 96px; color: #667085; flex: none; }
    .bar-row .track { flex: 1; height: 12px; background: #eef1f6; border-radius: 6px; overflow: hidden; }
    /* v3.28：长文正文块。以前这块颜色硬编码在 inline style 里，深色模式下没跟着翻，
       手机上就是深底深字，几乎看不见 */
    .doc-text { color: #1f2328; }
    .doc-text strong { color: #10151b; font-weight: 700; }
    /* v3.33：任务级产出块统一底色。以前每块自己写死浅色底（#fffaf3、#f7fbf8 之类）
       又不写 color，深色模式下就是「浅底 + 浅字」，返工反馈根本读不出来 */
    .result { background: #f7f9fc; border: 1px solid #e2e8f0; border-radius: 8px; padding: 12px;
              margin: 10px 0; white-space: pre-wrap; color: #2c3e50; line-height: 1.7; }
    .bar-row .track i { display: block; height: 100%; background: linear-gradient(90deg,#667eea,#2ecc71); }
    .bar-row .num { width: 62px; text-align: right; color: #2c3e50; flex: none; }
    table.simple { width: 100%; border-collapse: collapse; font-size: .93em; }
    table.simple th, table.simple td { padding: 9px 6px; border-bottom: 1px solid #eef1f6; text-align: left; }
    table.simple th { color: #8592a6; font-weight: 600; }
    /* ---- v3.6 深色模式：跟随系统，不改任何既有配色变量 ---- */
    @media (prefers-color-scheme: dark) {
      body { background: #12151b; color: #dde2ec; }
      .header { background: #1a1e27; box-shadow: 0 2px 10px rgba(0,0,0,.4); }
      .header h1, .card h2, .card h3, .list-item h3, .subtask h4, .stat b, .board-col h3,
      table.simple td, .bar-row .num { color: #e6eaf2; }
      .nav { background: #0d1015; }
      .card, .list-item, .empty, .board-card { background: #1a1f28; box-shadow: 0 2px 10px rgba(0,0,0,.35); }
      .subtask, .stat, .board-col { background: #232a35; }
      .subtask .result { background: #12151b; border-color: #36404f; color: #c7cede; }
      .progress { background: #2b3341; }
      .muted, .meta, .board-card .tiny, .audit-row .when, table.simple th, .bar-row .lbl { color: #97a1b4; }
      .board-card a.t { color: #dbe2ee; }
      input, textarea, select { background: #232a35; color: #e6eaf2; border-color: #36404f; }
      .btn-ghost { background: #262e3a; color: #cfd7e6; }
      .audit-row { border-bottom-color: #2a323e; }
      .flash.ok { background: #16301f; color: #8fe0ab; }
      .flash.err { background: #33191a; color: #f5a9a2; }
      .warn { background: #2f2712; color: #ecc878; }
      .bar-row .track { background: #2b3341; }
      table.simple th, table.simple td { border-bottom-color: #2a323e; }
      .doc-text { color: #e3e8f2; }
      .doc-text strong { color: #ffffff; }
      .result { background: #12151b; border-color: #36404f; color: #e3e8f2; }
    }
"""

PAGE_SHELL = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>__TITLE__ - AI Group OS</title>
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<style>__CSS__</style>
</head>
<body>
<div class="header">
  <h1>🤖 AI Group OS</h1>
  <div class="who">__WHO__</div>
</div>
<div class="nav">__NAV__</div>
<div class="container">
__NOTICE__
__BODY__
</div>
<script>
/* v3.36：全站通用的一键复制。按钮写 data-copy="块 id"，
   复制成功后 15 秒内不再自动刷新（配合各页面的刷新闸门）。 */
async function copyEl(btn) {
  var id = btn.getAttribute('data-copy');
  var el = document.getElementById(id);
  if (!el) return;
  var txt = el.innerText || el.textContent || '';
  if (!txt.trim()) { alert('这块还没有内容可复制'); return; }
  var ok = false;
  try { await navigator.clipboard.writeText(txt); ok = true; } catch (e) { ok = false; }
  if (!ok) {
    var ta = document.createElement('textarea');
    ta.value = txt; ta.style.position = 'fixed'; ta.style.top = '-1000px';
    document.body.appendChild(ta); ta.focus(); ta.select();
    try { ok = document.execCommand('copy'); } catch (e) { ok = false; }
    document.body.removeChild(ta);
    if (!ok) { alert('复制没成功：长按选中文字后手动复制'); return; }
  }
  window.__copyHoldUntil = Date.now() + 15000;
  if (btn.__oldText === undefined) btn.__oldText = btn.textContent;
  btn.textContent = '✅ 已复制';
  setTimeout(function () { btn.textContent = btn.__oldText; }, 1800);
}
document.addEventListener('click', function (e) {
  var b = e.target.closest ? e.target.closest('[data-copy]') : null;
  if (b) { e.preventDefault(); copyEl(b); }
});
</script>
</body>
</html>"""

NAV_ITEMS = [("/", "首页"), ("/projects", "项目"), ("/routines", "例程"), ("/tools", "工具"), ("/knowledge", "记忆"), ("/staff", "工作台"), ("/agents", "AI 员工"), ("/tasks", "任务"),
             ("/board", "看板"), ("/stats", "统计"), ("/usage", "用量"), ("/messages", "消息")]


def render(title: str, body: str, user: Optional[User] = None, notice: str = "", active: str = "",
           unread: int = 0) -> str:
    if user:
        who = (
            f'👤 {esc(user.username)}'
            f'（{"管理员" if is_admin(user) else "成员"}）'
            '<a href="/account/password">修改密码</a><a href="/logout">退出</a>'
        )
        items = list(NAV_ITEMS)
        if is_admin(user):
            items.append(("/admin/providers", "引擎密钥"))
            items.append(("/admin/engines", "引擎画像"))
            items.append(("/admin/ai-radar", "AI 雷达"))
            items.append(("/admin/users", "用户"))
            items.append(("/admin/audit", "操作日志"))
        nav = ""
        for href, text in items:
            badge = ""
            # 未读数只挂在「消息」上，0 时不显示，避免满屏红点
            if href == "/messages" and unread > 0:
                badge = f'<span class="nav-dot">{unread if unread < 100 else "99+"}</span>'
            nav += f'<a href="{href}"{" class=active" if href == active else ""}>{text}{badge}</a>'
    else:
        who = '<a href="/login">登录</a><a href="/register">注册</a>'
        nav = f'<a href="/"{"" if active == "/" else ""}>首页</a>'
    return (
        PAGE_SHELL.replace("__TITLE__", esc(title))
        .replace("__CSS__", BASE_CSS)
        .replace("__WHO__", who)
        .replace("__NAV__", nav)
        .replace("__NOTICE__", notice)
        .replace("__BODY__", body)
    )


# --------------------------------------------------------------------------- 初始化
# v3 新增列。旧库（线上那份）不会有这些列，必须在线补齐，否则 ORM 一查就 no such column。
REQUIRED_COLUMNS = {
    "users": [("token_version", "INTEGER DEFAULT 0"), ("last_read_at", "DATETIME")],
    "agents": [("provider", "TEXT"), ("in_pipeline", "INTEGER DEFAULT 0"),
               ("step_after", "TEXT"), ("step_title", "TEXT")],
    "projects": [("webhook_token", "TEXT")],
    "routines": [("executor", "TEXT")],
    "tasks": [("result", "TEXT"), ("completed_at", "DATETIME"), ("timeout_notified_at", "DATETIME"),
              ("project_id", "INTEGER"), ("routine_id", "INTEGER"), ("run_date", "TEXT"),
              ("mode", "TEXT DEFAULT 'pipeline'"), ("fail_streak", "INTEGER DEFAULT 0"),
              ("circuit_open_at", "DATETIME"), ("share_token", "TEXT"),
              ("summary", "TEXT"), ("summary_at", "DATETIME"), ("summary_error", "TEXT"),
              ("dispatch_note", "TEXT"), ("summary_tries", "INTEGER"),
              ("disc_score", "INTEGER"), ("disc_notes", "TEXT"),
              ("review_round", "INTEGER DEFAULT 0"), ("review_feedback", "TEXT"),
              ("review_failed", "INTEGER DEFAULT 0")],
    "subtasks": [
        ("error_message", "TEXT"),
        ("started_at", "DATETIME"),
        ("provider", "TEXT"), ("error_type", "TEXT"), ("format_ok", "INTEGER"),
        ("retry_count", "INTEGER DEFAULT 0"),
        ("completed_at", "DATETIME"),
        ("failed_at", "DATETIME"),
        ("timeout_notified_at", "DATETIME"),
        ("prev_result", "TEXT"),
    ],
    "messages": [("subtask_id", "INTEGER")],
}
MIGRATION_LOG: list = []


def _table_columns(db: Session, table: str) -> set:
    try:
        if IS_SQLITE:
            rows = db.execute(text(f"PRAGMA table_info({table})")).fetchall()
            return {r[1] for r in rows}
        rows = db.execute(
            text("SELECT column_name FROM information_schema.columns WHERE table_name = :t"),
            {"t": table},
        ).fetchall()
        return {r[0] for r in rows}
    except Exception as e:  # 表还不存在等
        print(f"⚠️  读取 {table} 列信息失败：{e}", file=sys.stderr)
        return set()


def migrate_schema(db: Session) -> None:
    """幂等迁移：缺列就 ALTER TABLE ADD COLUMN，已有数据一行不动。"""
    MIGRATION_LOG.clear()
    for table, cols in REQUIRED_COLUMNS.items():
        existing = _table_columns(db, table)
        if not existing:
            continue
        for name, ddl in cols:
            if name in existing:
                continue
            db.execute(text(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}"))
            MIGRATION_LOG.append(f"{table}.{name}")
    if MIGRATION_LOG:
        db.commit()
        print(f"🔧 已补齐缺失字段 {len(MIGRATION_LOG)} 个：{', '.join(MIGRATION_LOG)}")


def init_db():
    Base.metadata.create_all(bind=engine)
    db = SessionLocal()
    try:
        if IS_SQLITE:
            # v3.19：WAL 让读写不互相堵，后台跑 AI 时前台页面不会被锁住
            try:
                db.execute(text("PRAGMA journal_mode=WAL"))
                db.execute(text("PRAGMA synchronous=NORMAL"))
                db.commit()
            except Exception as e:
                print(f"⚠️  未能开启 SQLite WAL：{type(e).__name__}")
        migrate_schema(db)
        admin = db.query(User).filter(User.username == "admin").first()
        if not admin:
            admin = User(username="admin", hashed_password=get_password_hash(DEFAULT_ADMIN_PASSWORD), role="admin")
            db.add(admin)
            db.commit()
            # 安全：口令绝不打印。Railway 的部署日志是公网可查的，一旦明文落进去等于公开。
            if os.getenv("ADMIN_PASSWORD"):
                print("✅ 已创建默认管理员：admin（初始口令取自环境变量 ADMIN_PASSWORD，此处不打印）")
            else:
                print("⚠️ 已创建默认管理员：admin，当前用的是内置默认口令 —— 请登录后立即到「修改密码」更换，或在平台上设置 ADMIN_PASSWORD 后重建")

        seed_tools(db)          # v3.12：内置工具幂等注册
        seed_templates(db)      # v3.13：内置项目模板幂等注册

        agents = [
            {"name": "产品经理", "role": "product_manager", "capability_profile": "需求分析、用户调研、PRD撰写"},
            {"name": "架构师", "role": "architect", "capability_profile": "系统设计、技术选型、架构评审"},
            {"name": "开发工程师", "role": "developer", "capability_profile": "代码实现、单元测试、Bug修复"},
            {"name": "执行员", "role": "executor", "capability_profile": "任务执行、工具调用、数据处理、定时例程"},
            {"name": "测试工程师", "role": "tester", "capability_profile": "测试用例、集成测试、质量报告"},
            {"name": "财务专员", "role": "finance", "capability_profile": "成本核算、预算管理、投入产出比、财务风险提示"},
        ]
        for data in agents:
            row = db.query(Agent).filter(Agent.role == data["role"]).first()
            if not row:
                data = dict(data, provider=ai_engine.ROLE_DEFAULT_PROVIDER.get(data["role"]))
                db.add(Agent(**data))
                db.commit()
            elif not row.provider:
                # 老库里已存在的员工：补上引擎绑定，不动别的字段
                row.provider = ai_engine.ROLE_DEFAULT_PROVIDER.get(row.role)
                db.commit()

        # 启动时算一次"谁还在用默认口令"
        DEFAULT_PW_USERS.clear()
        for u in db.query(User).all():
            if DEFAULT_ADMIN_PASSWORD and verify_password(DEFAULT_ADMIN_PASSWORD, u.hashed_password):
                DEFAULT_PW_USERS.add(u.id)

        tasks = db.query(Task).count()
        subtasks = db.query(SubTask).count()
        failed = db.query(SubTask).filter(SubTask.status == "failed").count()
        print("—— 启动自检 ——")
        print(f"   数据库      : {DATABASE_URL}")
        if IS_SQLITE:
            print(f"   库文件      : {os.path.abspath(SQLITE_PATH) if SQLITE_PATH else '(memory)'}")
        print(f"   密钥来源    : {SECRET_SOURCE}")
        print(f"   任务/子任务 : {tasks} / {subtasks}（失败 {failed}）")
        if SECRET_SOURCE != "env":
            print("⚠️  建议在平台上设置环境变量 JWT_SECRET（随机 32 位以上），否则每次重新部署都会让登录态失效。")
        if DEFAULT_PW_USERS:
            print("⚠️  仍有账号在使用默认口令，登录后请到「修改密码」立即更换。")
        if IS_SQLITE and SQLITE_PATH:
            if _is_on_volume(os.path.dirname(os.path.abspath(SQLITE_PATH))):
                print("✅ 库文件在挂载卷上，重新部署不丢数据")
            else:
                print("⚠️  SQLite 文件不在挂载卷上：容器重新部署会丢数据。"
                      "两步都要做——(1) Volume 挂载路径与 DATABASE_URL 的目录一致；"
                      "(2) DATABASE_URL=sqlite:////<挂载路径>/ai_group_os.db（四个斜杠）")
        if SQLITE_DIR_ERROR:
            print(f"❌ {SQLITE_DIR_ERROR}")
    finally:
        db.close()


# --------------------------------------------------------------------------- 超时提醒（v3.7）
def sweep_timeouts(sub_minutes=None, task_minutes=None, limit: int = 50) -> int:
    """扫一遍卡住的步骤/任务，写一条「超时提醒」进消息表。

    阈值语义：负数=跳过该项，0=即刻算超时（排障用），正数=分钟阈值。
    防重复：靠 tasks/subtasks.timeout_notified_at，同一条只提醒一次。
    独立 session + 短事务 + 按主键更新，不持有 ORM 对象跨请求。
    """
    sub_min = TIMEOUT_SUB_MIN if sub_minutes is None else int(sub_minutes)
    task_min = TIMEOUT_TASK_MIN if task_minutes is None else int(task_minutes)
    if sub_min < 0 and task_min < 0:
        return 0

    db = SessionLocal()
    hits = 0
    try:
        now = datetime.now()

        # 1) 正在执行的步骤卡住不动
        if sub_min >= 0:
            deadline = now - timedelta(minutes=sub_min)
            rows = db.query(SubTask).filter(
                SubTask.status == "in_progress",
                SubTask.started_at.isnot(None),
                SubTask.started_at < deadline,
                SubTask.timeout_notified_at.is_(None),
            ).order_by(SubTask.id).limit(limit).all()
            for s in rows:
                task = db.query(Task).filter(Task.id == s.task_id).first()
                if not task:
                    continue
                mins = int((now - s.started_at).total_seconds() // 60)
                s.timeout_notified_at = now
                db.add(Message(message_type="超时提醒",
                               content=(f"任务「{task.title}」第「{s.title}」步已执行 {mins} 分钟仍未结束，"
                                        f"多半是引擎没响应或卡住了。到详情页可以点「失败」写下原因再重试。"),
                               task_id=task.id, subtask_id=s.id))
                hits += 1
            if rows:
                db.commit()

        # 2) 已派发但一步都没开始
        if task_min >= 0:
            deadline = now - timedelta(minutes=task_min)
            rows = db.query(Task).filter(
                Task.status == "dispatched",
                Task.created_at < deadline,
                Task.timeout_notified_at.is_(None),
            ).order_by(Task.id).limit(limit).all()
            for t in rows:
                subs = db.query(SubTask).filter(SubTask.task_id == t.id).all()
                if not subs or any(s.status != "pending" for s in subs):
                    continue      # 已经在动，不算卡住
                mins = int((now - t.created_at).total_seconds() // 60)
                t.timeout_notified_at = now
                db.add(Message(message_type="超时提醒",
                               content=(f"任务「{t.title}」派发 {mins} 分钟，{len(subs)} 个步骤一个都没开始。"
                                        f"常见原因：没配 AI 密钥（去「AI 引擎」页看哪家未配置）或队列已满。"
                                        f"处理好后到详情页点「继续 AI 执行」。"),
                               task_id=t.id))
                hits += 1
            if rows:
                db.commit()

        return hits
    except Exception as e:
        print(f"⚠️  超时扫描出错：{e}", file=sys.stderr)
        return hits
    finally:
        db.close()


# --------------------------------------------------------------------------- v3.9 例程（调度接管）
BJ = ZoneInfo("Asia/Shanghai")


def now_bj() -> datetime:
    """北京时间（naive），用于例程到点判断。服务器在 UTC，不能直接用 utcnow。"""
    return datetime.now(BJ).replace(tzinfo=None)


def _sys_user_id(db: Session) -> Optional[int]:
    u = db.query(User).filter(User.role == "admin").order_by(User.id).first()
    return u.id if u else None


def _ensure_project_token(db: Session, p: Project) -> str:
    """项目回填令牌：外部脚本靠它证明"我是这个项目的作业"。没有就发一个。"""
    if not (p.webhook_token or "").strip():
        p.webhook_token = secrets.token_hex(16)
        db.commit()
    return p.webhook_token


def _grace(r: Routine) -> int:
    """宽限分钟。0 是合法值（=建单就开始算超时），不能用 or 15 吞掉。"""
    return 15 if r.grace_minutes is None else max(0, int(r.grace_minutes))


def _minutes_late(hhmm: str, now: datetime) -> float:
    try:
        h, m = int(hhmm[:2]), int(hhmm[3:5])
    except (ValueError, IndexError):
        return 10 ** 6
    target = now.replace(hour=h, minute=m, second=0, microsecond=0)
    return (now - target).total_seconds() / 60.0


def _due_routines(db: Session, now: Optional[datetime] = None):
    """此刻该建的例程：启用中、今天还没建过、星期命中、已过点。"""
    now = now or now_bj()
    today = now.strftime("%Y-%m-%d")
    hhmm = now.strftime("%H:%M")
    wd = str(now.isoweekday())
    out = []
    for r in db.query(Routine).filter(Routine.status == "active").all():
        if (r.last_run_date or "") == today:
            continue
        days = [x.strip() for x in (r.weekdays or "").split(",") if x.strip()]
        if days and wd not in days:
            continue
        if (r.at_time or "00:00") > hhmm:
            continue
        out.append(r)
    return out


def create_task_for_routine(db: Session, r: Routine, now: Optional[datetime] = None):
    """把一条例程变成今天的任务。标题就是例程名，描述里写清要做什么、怎么回填。"""
    now = now or now_bj()
    today = now.strftime("%Y-%m-%d")
    desc = (f"【例程 {r.code}｜{r.at_time}】\n\n"
            f"{r.checklist or '按既定规程执行。'}\n\n"
            f"跑完回填：POST /api/routines/{r.code}/report\n"
            f"请求头 X-Project-Token: 项目回填令牌，正文 {{status, summary, asof}}\n"
            f"超过 {_grace(r)} 分钟没有回填会自动提醒。")
    t = Task(title=r.name[:80], description=desc, priority=2, created_by=_sys_user_id(db),
             status="pending", project_id=r.project_id, routine_id=r.id, run_date=today)
    db.add(t)
    db.flush()
    r.last_run_date = today
    r.last_status = "pending"
    db.commit()
    log_message(db, "例程建单", f"{r.at_time}「{r.name}」今天该跑了，已建单等回填。", None, t.id)
    db.commit()
    return t


def apply_routine_report(db: Session, r: Routine, status: str, summary: str, asof: str = ""):
    """脚本回填：记状态、把今天那张单收掉。"""
    today = now_bj().strftime("%Y-%m-%d")
    st = "ok" if str(status).lower() in ("ok", "pass", "success", "true", "1") else "fail"
    r.last_status = st
    r.last_report = (summary or "")[:4000]
    r.last_report_at = datetime.now()
    task = (db.query(Task)
            .filter(Task.routine_id == r.id, Task.run_date == today)
            .order_by(Task.id.desc()).first())
    if task and task.status != "completed":
        task.result = (f"【回填 {asof or today}】{summary}")[:8000]
        task.status = "completed"
        task.completed_at = datetime.now()
    log_message(db, "作业回填", f"{r.name}：{'OK' if st == 'ok' else 'FAIL'}｜{(summary or '')[:160]}",
                None, task.id if task else None)
    db.commit()
    if task and _settle_task_to_project(db, task):
        log_message(db, "任务沉淀", f"例程「{r.name}」的回填已沉淀到项目资料（task:{task.id}）。", None, task.id)
        db.commit()
    return task


# --------------------------------------------------------------------------- v3.10 自算内核
# 这一步是"接管"的关键：平台自己去抓行情、自己算闸门，不再等外面那套脚本回填。
KLINE_URL = ("https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
             "?param={symbol},day,,,{n},qfq")
KLINE_UA = {"User-Agent": "Mozilla/5.0 (compatible; ai-group-os/3.10)"}
GATE_THR = float(os.getenv("GATE_THRESHOLD", "-0.05"))          # 池 20 日跌幅阈值
GATE_MIN_SYMBOLS = int(os.getenv("GATE_MIN_SYMBOLS", "20"))     # 当日至少多少只有数据才算数


def fetch_daily_bars(symbol: str, n: int = 800) -> list:
    """抓腾讯前复权日线。返回 [[date, open, close, high, low, vol], ...]"""
    import httpx
    r = httpx.get(KLINE_URL.format(symbol=symbol, n=n), timeout=30, headers=KLINE_UA)
    payload = r.json().get("data") or {}
    d = payload.get(symbol) or {}
    rows = d.get("qfqday") or d.get("day") or []
    out = []
    for x in rows:
        try:
            out.append([str(x[0])[:10], float(x[1]), float(x[2]), float(x[3]),
                        float(x[4]), float(x[5] or 0)])
        except (TypeError, ValueError, IndexError):
            continue
    return out


def upsert_quotes(db: Session, symbol: str, rows: list) -> int:
    if not rows:
        return 0
    payload = [{"symbol": symbol, "date": r[0], "open": r[1], "close": r[2],
                "high": r[3], "low": r[4], "vol": r[5]} for r in rows]
    if IS_SQLITE:
        db.execute(text(
            "INSERT OR REPLACE INTO quotes (symbol, date, open, close, high, low, vol) "
            "VALUES (:symbol, :date, :open, :close, :high, :low, :vol)"), payload)
        db.commit()
    else:
        for q in payload:
            db.merge(Quote(**q))
        db.commit()
    return len(payload)


def compute_pool_gate(db: Session, project_id: int) -> dict:
    """池等权 20 日滚动收益（口径对齐 gate_lamp：同日历步长两侧都有值、≥20 只、窗口无缺口）。"""
    syms = [w.symbol for w in db.query(WatchItem).filter(
        WatchItem.project_id == project_id, WatchItem.enabled == True).all()]   # noqa: E712
    if not syms:
        return {"ok": False, "msg": "盯盘清单是空的：项目包里没有 watchlist"}
    ser: dict = {}
    for sym, d, c in db.query(Quote.symbol, Quote.date, Quote.close) \
            .filter(Quote.symbol.in_(syms)).all():
        if c and c > 0:
            ser.setdefault(sym, {})[d] = c
    dates = sorted({d for m in ser.values() for d in m})
    n = len(dates)
    if n < 21:
        return {"ok": False, "msg": f"行情只有 {n} 个交易日，至少要 21 个；先跑一次 fetch_daily"}
    pm = [None] * n
    for i in range(1, n):
        d0, d1 = dates[i - 1], dates[i]
        rs = []
        for m in ser.values():
            a, b = m.get(d0), m.get(d1)
            if a and b and a > 0 and b > 0:
                rs.append(b / a - 1)
        if len(rs) >= GATE_MIN_SYMBOLS:
            pm[i] = sum(rs) / len(rs)
    m20 = {}
    for i in range(19, n):
        win = pm[i - 19:i + 1]
        if all(x is not None for x in win):
            p = 1.0
            for x in win:
                p *= (1 + x)
            m20[dates[i]] = p - 1
    if not m20:
        return {"ok": False, "msg": f"{n} 个交易日里没有一天满足『窗口内无缺口且≥{GATE_MIN_SYMBOLS}只有数据』"}
    idx = [d for d in dates if d in m20]
    last = idx[-1]
    cur = m20[last]
    on_days = [d for d in idx if m20[d] < GATE_THR]
    return {"ok": True, "date": last, "m20": round(cur * 100, 3), "on": cur < GATE_THR,
            "last_on": on_days[-1] if on_days else "", "symbols": len(ser),
            "days": n, "on_days": len(on_days), "threshold": round(GATE_THR * 100, 2)}


# v3.56：出网探针 —— 线上容器到底能不能访问行情源，用 /healthz 直接看，不用登录、不猜。
EGRESS_STATE: dict = {"ok": None, "http": 0, "ms": 0, "host": "", "rows": 0, "err": "", "at": ""}
EGRESS_EVERY_SEC = int(os.getenv("EGRESS_PROBE_SECONDS", "900"))     # 15 分钟探一次；0=只在启动时探一次


def probe_egress(timeout: float = 8.0) -> dict:
    """真打一次行情源，只取 5 根K线。返回能不能通、用了几毫秒、错误原文。
    只做只读一次请求，不写库；失败不抛，全部记在返回值里。"""
    import httpx
    import time as _t
    from urllib.parse import urlparse
    url = KLINE_URL.format(symbol="sh510050", n=5)
    host = urlparse(url).netloc
    t0 = _t.time()
    out = {"ok": False, "http": 0, "ms": 0, "host": host, "rows": 0, "err": "",
           "at": now_bj().strftime("%Y-%m-%d %H:%M:%S")}
    try:
        r = httpx.get(url, timeout=timeout, headers=KLINE_UA)
        out["http"] = r.status_code
        d = ((r.json() or {}).get("data") or {}).get("sh510050") or {}
        rows = d.get("qfqday") or d.get("day") or []
        out["rows"] = len(rows)
        out["ok"] = r.status_code == 200 and len(rows) > 0
        if not out["ok"]:
            out["err"] = f"HTTP {r.status_code}，返回里没有K线（{r.text[:120]}）"
    except Exception as e:
        out["err"] = f"{type(e).__name__}: {str(e)[:160]}"
    out["ms"] = int((_t.time() - t0) * 1000)
    EGRESS_STATE.update(out)
    return out


async def egress_loop():
    """启动先探一次，之后每 EGRESS_EVERY_SEC 秒探一次；0 表示只探一次。"""
    await asyncio.to_thread(probe_egress)
    if EGRESS_EVERY_SEC <= 0:
        return
    while True:
        await asyncio.sleep(EGRESS_EVERY_SEC)
        try:
            await asyncio.to_thread(probe_egress)
        except Exception as e:
            print(f"⚠️  出网探针异常：{e}", file=sys.stderr)


def _prev_trade_day(ref) -> "date":
    """上一交易日（只按周末退，不含法定节假日表 —— 平台没有节假日日历，别假装有）。"""
    d = ref - timedelta(days=1)
    while d.isoweekday() > 5:
        d = d - timedelta(days=1)
    return d


def quote_freshness(db: Session, project_id: int) -> dict:
    """行情新鲜度自检：每个标的库里最后一根K线的日期 vs 上一交易日。
    这是「盘前自检」里唯一能由平台自己判的那部分：行情到没到今天。"""
    today = now_bj().date()
    want = _prev_trade_day(today) if today.isoweekday() <= 5 else _prev_trade_day(today + timedelta(days=1))
    items = db.query(WatchItem).filter(WatchItem.project_id == project_id,
                                       WatchItem.enabled == True).all()      # noqa: E712
    if not items:
        return {"ok": False, "msg": "盯盘清单为空，没东西可自检"}
    syms = [i.symbol for i in items]
    last: dict = {}
    for sym, d in db.query(Quote.symbol, Quote.date).filter(Quote.symbol.in_(syms)).all():
        if not last.get(sym) or d > last[sym]:
            last[sym] = d
    stale, missing = [], []
    per = []
    for i in items:
        d = last.get(i.symbol)
        per.append(f"{i.symbol} {d or '无'}")
        if not d:
            missing.append(i.symbol)
        elif d < want.strftime("%Y-%m-%d"):
            stale.append(f"{i.symbol}({d})")
    weekend = today.isoweekday() > 5
    return {"ok": True, "want": want.strftime("%Y-%m-%d"), "stale": stale, "missing": missing,
            "per": per, "weekend": weekend, "n": len(items),
            "today_is_trade_day": not weekend}


# v3.56：例程「平台能不能自己干」的判定 —— 只认平台真有代码的那几类，其余明说为什么不能。
SELFCOMPUTE_RULES = [
    ("fetch_daily", ("抓日线", "日线", "行情采集", "采集行情", "下载行情"),
     "平台自己去行情源抓前复权日线并写库"),
    ("gate_calc", ("闸门", "过闸", "池20日", "池等权", "20日滚动"),
     "平台按 gate_lamp 口径算池等权 20 日闸门"),
    ("quote_fresh", ("盘前自检", "行情新鲜", "数据自检", "休市", "新鲜度", "自检", "交易日", "行情最新"),
     "平台比对库里最后一根K线日期与上一交易日，判行情有没有更新"),
]
SELFCOMPUTE_NO = [
    # True = 整条都不能由平台代（按钮不出现）；False = 只是复合提示（可代一环，但必须警告）
    (("全链路", "全流程", "发布", "重建", "部署"),
     "含重建/发布 App 等生产链动作 —— 平台内不做（会动 Railway 部署）", True),
    (("刷新",), "还有刷新动作（多半是刷台账或刷 App）", False),
    (("复盘", "写入飞书表", "飞书表", "台账", "记账"),
     "要写飞书表/台账文件 —— 那些文件在你手机里，平台读不到也写不进", True),
    (("飞书", "私聊", "推送", "提醒"),
     "要发飞书/推送 —— 平台没有你的推送凭据（走你本机的 bot_push.py）", True),
    (("下单", "条件单", "成交", "买卖", "挂单"),
     "涉及下单/条件单 —— 按纪律必须你本人确认，平台不代替下单", True),
    (("模拟记账", "影子", "盘中模拟", "取价"),
     "依赖你本机 5 分钟线取价与记账脚本，平台没有同源数据", True),
]


def suggest_selfcompute(r) -> "tuple":
    """按例程的名字+清单文本猜「平台能不能自己干」。返回 (executor, reason)。
    executor 为空表示不能/猜不出，reason 写清为什么 —— 不假装 13 条全都能改。"""
    text = ((r.name or "") + " " + (r.checklist or "")).lower()
    for ex, keys, why in SELFCOMPUTE_RULES:
        if any(k.lower() in text for k in keys):
            return ex, why
    for keys, why, _hard in SELFCOMPUTE_NO:
        if any(k.lower() in text for k in keys):
            return "", why
    return "", "看不出这条要干什么；平台没有对应能力，保持等外部回填"


def coverage_info(r) -> "tuple":
    """这条例程里还有哪些环节是平台做不了的 —— 用来警告「改自算 ≠ 整条完成」。
    v3.58 起因：09:00 盘前全链路自检、09:31 开盘刷新这类复合动作，
    平台只代其中一环就把例程标成「完成」，会让你误以为整条都做了。"""
    text = ((r.name or "") + " " + (r.checklist or "")).lower()
    blocks, notes = [], []
    for keys, why, hard in SELFCOMPUTE_NO:
        if any(k.lower() in text for k in keys):
            (blocks if hard else notes).append(why)
    return blocks, notes


def run_routine_job(db: Session, r: "Routine"):
    """平台自己干这一步，返回 (status, report)。"""
    import time as _t
    if r.executor == "fetch_daily":
        items = db.query(WatchItem).filter(WatchItem.project_id == r.project_id,
                                           WatchItem.enabled == True).all()      # noqa: E712
        if not items:
            return "fail", "盯盘清单为空，没东西可抓（项目包要带 watchlist）"
        ok, bars, bad = 0, 0, []
        t0 = _t.time()
        for it in items:
            try:
                rows = fetch_daily_bars(it.symbol)
                if not rows:
                    raise ValueError("返回空")
                bars += upsert_quotes(db, it.symbol, rows)
                ok += 1
            except Exception as e:
                bad.append(f"{it.symbol}:{type(e).__name__}")
        secs = round(_t.time() - t0, 1)
        msg = f"抓取 {ok}/{len(items)} 只，写入 {bars} 根K线，耗时 {secs}s"
        if bad:
            msg += f"；失败 {len(bad)}：" + "，".join(bad[:6])
        return ("ok" if ok else "fail"), msg
    if r.executor == "quote_fresh":
        f = quote_freshness(db, r.project_id)
        if not f.get("ok"):
            return "fail", f.get("msg", "自检失败")
        if f["weekend"] or not f["today_is_trade_day"]:
            # 休市不等于数据齐全：从来没抓过的标的照样要点名，否则「自检跳过」会盖住真问题
            msg = (f"今天{_WEEKDAY_CN.get(str(now_bj().isoweekday()), '')}休市，自检跳过；"
                   f"库里最新应到 {f['want']}")
            if f["missing"]:
                msg += (f"；但 {len(f['missing'])} 只从没抓过行情：" + "，".join(f["missing"][:6]))
            if f.get("per"):
                msg += "；库里最新：" + " / ".join(f["per"][:6])
            return "ok", msg
        if f["missing"]:
            return "fail", (f"有 {len(f['missing'])} 只从没抓过行情："
                            + "，".join(f["missing"][:6]) + "；先跑一次抓日线")
        if f["stale"]:
            return "fail", (f"{len(f['stale'])}/{f['n']} 只行情没到 {f['want']}（也可能是法定节假日休市——"
                            f"平台没有节假日日历，只按周末退）："
                            + "，".join(f["stale"][:6]) + "；先补抓一次日线")
        return "ok", f"{f['n']} 只行情都已到 {f['want']}"
    if r.executor == "gate_calc":
        g = compute_pool_gate(db, r.project_id)
        if not g["ok"]:
            return "fail", g["msg"]
        msg = (f"{g['date']} 池20日 {g['m20']:+.2f}%（阈值 {g['threshold']:.0f}%）→ "
               f"{'亮灯' if g['on'] else '不亮'}；样本 {g['days']} 个交易日 / {g['symbols']} 只"
               f"；历史亮灯 {g['on_days']} 天" + (f"，最近 {g['last_on']}" if g["last_on"] else ""))
        return "ok", msg
    return "fail", f"未知执行器：{r.executor}"


def execute_routine_sync(rid: int) -> str:
    """后台线程里跑。跑完自己回填，和前端的回填接口共用一条收单逻辑。"""
    db = SessionLocal()
    try:
        r = db.query(Routine).filter(Routine.id == rid).first()
        if not r or not r.executor:
            return ""
        try:
            st, rep = run_routine_job(db, r)
        except Exception as e:
            st, rep = "fail", f"{type(e).__name__}: {e}"
        apply_routine_report(db, r, st, f"[平台自算] {rep}")
        return st
    finally:
        db.close()


async def _exec_routine_async(rid: int):
    try:
        st = await asyncio.to_thread(execute_routine_sync, rid)
        if st:
            print(f"⚙️  例程 #{rid} 平台自执行：{st}")
    except asyncio.CancelledError:
        raise
    except Exception as e:
        print(f"⚠️  例程 #{rid} 自执行异常：{e}", file=sys.stderr)


def sweep_routines(db: Session) -> int:
    """到点建了单、过了宽限还没回填 → 写一条提醒（同一条只提醒一次）。"""
    now = now_bj()
    today = now.strftime("%Y-%m-%d")
    n = 0
    for r in db.query(Routine).filter(Routine.status == "active").all():
        if (r.last_run_date or "") != today or r.last_status in ("ok", "fail", "skipped"):
            continue
        task = (db.query(Task).filter(Task.routine_id == r.id, Task.run_date == today)
                .order_by(Task.id.desc()).first())
        if not task or task.timeout_notified_at:
            continue
        if _minutes_late(r.at_time, now) < _grace(r):
            continue
        task.timeout_notified_at = datetime.now()
        log_message(db, "超时提醒",
                    f"「{r.name}」过了宽限（{_grace(r)} 分钟）仍没回填，今天这步可能没跑成。",
                    None, task.id)
        r.last_status = "timeout"
        n += 1
    db.commit()
    return n


def _daily_profiles() -> bool:
    db = SessionLocal()
    try:
        return maybe_recompute_daily(db)
    except Exception:
        return False
    finally:
        db.close()


def routine_tick():
    """后台每 ROUTINE_TICK_SEC 秒跑一次：补建到点的单 + 挑出平台自己该算的 + 查未回填。
    返回 (建单数, 需要自执行执行的例程 id 列表)。"""
    db = SessionLocal()
    created = 0
    exec_ids = []
    try:
        now = now_bj()
        for r in _due_routines(db, now):
            if _minutes_late(r.at_time, now) > ROUTINE_MAX_LATE_MIN:
                # 服务停了大半天，别把早上的单一次性全补出来，只记一笔跳过
                r.last_run_date = now.strftime("%Y-%m-%d")
                r.last_status = "skipped"
                db.commit()
                continue
            create_task_for_routine(db, r, now)
            created += 1
            if (r.executor or "").strip():
                exec_ids.append(r.id)
        sweep_routines(db)
        return created, exec_ids
    except Exception as e:
        print(f"⚠️  例程扫描异常：{type(e).__name__}: {e}", file=sys.stderr)
        return created, exec_ids
    finally:
        db.close()


async def routine_loop():
    while True:
        try:
            _healed = await asyncio.to_thread(_heal_once)     # v3.30：顺手补建半截任务
            for _tid in (_healed or []):
                asyncio.create_task(run_ai_pipeline(_tid))
            n, exec_ids = await asyncio.to_thread(routine_tick)
            if n:
                print(f"🗓️  例程：本次建单 {n} 条")
            for rid in exec_ids:                 # v3.10：平台自己算的那些，建单后立刻开跑
                asyncio.create_task(_exec_routine_async(rid))
            if await asyncio.to_thread(_daily_profiles):   # v3.41：每天 3 点后重算一次主备引擎
                print("🧭  画像：已按最新调用数据重算各岗位主备引擎")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"⚠️  例程循环异常：{e}", file=sys.stderr)
        await asyncio.sleep(ROUTINE_TICK_SEC)


SUMMARY_BACKFILL_ENABLED = (os.getenv("SUMMARY_BACKFILL") or "1").strip() == "1"
SUMMARY_MAX_TRIES = int(os.getenv("SUMMARY_MAX_TRIES") or "3")   # 总结失败最多自动再试几次（限流多为暂时的）


async def _backfill_one_summary():
    """找一条「已完成但还没有总结」的任务补写，最多试 SUMMARY_MAX_TRIES 次。
    v3.31：以前失败一次就打死不再试，可 GLM 免费档高峰期会 429（访问量过大），
    那多半过几分钟就好 —— 现在失败记次数，后台还会再试；次数用完就停，留痕等人处理。
    一次只补一条：这类任务可能有十几条，一口气补完会烧掉一堆 token。"""
    db = SessionLocal()
    try:
        row = (db.query(Task.id)
               .filter(Task.status == "completed")
               .filter((Task.summary.is_(None)) | (Task.summary == ""))
               .filter(func.coalesce(Task.summary_tries, 0) < SUMMARY_MAX_TRIES)
               .order_by(Task.completed_at.asc()).first())
        tid = row[0] if row else None
    finally:
        db.close()
    if tid is None:
        return 0
    r = await write_task_summary(tid)
    if r.get("ok"):
        print(f"📝 已为任务 {tid} 补写一页纸总结（{r.get('chars')} 字）")
    return 1


async def summary_backfill_loop():
    """v3.27：历史上跑完却没总结的任务（尤其讨论模式定稿的），后台慢慢补齐。
    失败一次就会记 summary_error，不再自动重试，等用户自己点「生成总结」。"""
    await asyncio.sleep(15)
    while True:
        try:
            if SUMMARY_BACKFILL_ENABLED:
                await _backfill_one_summary()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"⚠️  总结补齐异常：{e}", file=sys.stderr)
        await asyncio.sleep(60)


async def timeout_loop():
    """后台循环。所有异常都在里面吞掉，绝不让它把服务带崩。"""
    while True:
        try:
            n = await asyncio.to_thread(sweep_timeouts)
            if n:
                print(f"⏱️  超时提醒：本次新增 {n} 条")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"⚠️  超时循环异常：{e}", file=sys.stderr)
        await asyncio.sleep(TIMEOUT_SWEEP_SEC)


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    _load_dynamic_engines()   # v3.47：把平台内登记的引擎装回内存（重启后仍然可用）
    _load_engine_mutes()      # v3.55：把「停用但保留密钥」的名单装回内存
    asyncio.create_task(egress_loop())   # v3.56：探一次行情源能不能通，结果进 /healthz
    _heal_once()          # v3.26：重启后先把上次留下的半截任务收干净
    sweeper = None
    if TIMEOUT_TASK_MIN >= 0 or TIMEOUT_SUB_MIN >= 0:
        sweeper = asyncio.create_task(timeout_loop())
        print(f"⏱️  超时提醒已启用：步骤阈值 {TIMEOUT_SUB_MIN} 分钟 / 任务阈值 {TIMEOUT_TASK_MIN} 分钟，"
              f"每 {TIMEOUT_SWEEP_SEC} 秒扫一次（负数=关闭该项）")
    else:
        print("⏱️  超时提醒已关闭（两个阈值都是负数）")
    scheduler = asyncio.create_task(routine_loop())
    backfiller = asyncio.create_task(summary_backfill_loop())
    print("📝 总结补齐已启动：每 60 秒补一条「已完成但没总结」的任务（关：SUMMARY_BACKFILL=0）")
    print(f"🗓️  例程调度已启动：每 {ROUTINE_TICK_SEC} 秒扫一次，按北京时间建单；"
          f"迟到超过 {ROUTINE_MAX_LATE_MIN} 分钟只记跳过")
    try:
        yield
    finally:
        for task in (sweeper, scheduler, backfiller):
            if task is not None:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass


app = FastAPI(title="AI Group OS", lifespan=lifespan)


# --------------------------------------------------------------------------- 注册 / 登录 / 账户
@app.get("/", response_class=HTMLResponse)
async def home(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        body = """
        <div class="card">
          <h2>让多个 AI 像员工一样协同干活</h2>
          <p class="muted">任务进来后自动拆成 4 个子任务：需求分析 → 方案设计 → 执行处理 → 检查总结，分给 4 个专业 AI 角色。</p>
          <div class="grid">
            <div class="stat"><b>4</b><span>AI 员工角色</span></div>
            <div class="stat"><b>4</b><span>子任务流水线</span></div>
            <div class="stat"><b>1</b><span>任务一个入口</span></div>
          </div>
          <a href="/login" class="btn">立即登录</a>
          <a href="/register" class="btn btn-ghost">注册新账号</a>
        </div>
        """
        return render("首页", body, None, notice_from(request), "/")

    q = db.query(Task) if is_admin(user) else db.query(Task).filter(Task.created_by == user.id)
    total = q.count()
    pending = q.filter(Task.status == "pending").count()
    dispatched = q.filter(Task.status == "dispatched").count()
    completed = q.filter(Task.status == "completed").count()
    todo_sub = (
        db.query(SubTask).join(Task, SubTask.task_id == Task.id)
        .filter(SubTask.status != "completed")
        .filter(True if is_admin(user) else Task.created_by == user.id)
        .count()
    )
    body = f"""
    <div class="card">
      <h2>👋 欢迎回来，{esc(user.username)}</h2>
      <p class="muted">这是你的工作台。当前一共有 {total} 个任务，其中还有 {todo_sub} 个子任务没有完成。</p>
      <div class="grid">
        <div class="stat"><b>{total}</b><span>全部任务</span></div>
        <div class="stat"><b>{pending}</b><span>待派发</span></div>
        <div class="stat"><b>{dispatched}</b><span>执行中</span></div>
        <div class="stat"><b>{completed}</b><span>已完成</span></div>
      </div>
      <a href="/tasks" class="btn">进入任务管理</a>
      <a href="/tasks/create" class="btn btn-ghost">新建任务</a>
    </div>
    """
    warn = ""
    if user.id in DEFAULT_PW_USERS:
        warn = '<div class="warn">⚠️ 你正在使用默认口令，任何人试一下就能进你的系统。请立刻 <a href="/account/password">修改密码</a>。</div>'
    pp = _primary_project(db)
    project_block = ""
    if pp:
        d_n, t_n = _project_stats(db, pp.id)
        project_block = (
            f'<div class="card" style="border-left:4px solid #6366f1">'
            f'<h3 style="margin-top:0">主项目 · <a href="/projects/{pp.id}">{esc(pp.name)}</a></h3>'
            f'<p class="muted" style="margin:4px 0 0">资料 {d_n} 篇 · 任务 {t_n} 条 · '
            f'新任务默认挂这里，AI 每一步都会读到它的背景与纪律</p></div>'
        )
    return render("首页", warn + project_block + body, user, notice_from(request), "/", unread=unread_count(db, user))


@app.get("/healthz")
async def healthz(db: Session = Depends(get_db)):
    """部署自检入口：不用登录就能看清"密钥/持久盘/版本"三件事到底生效没有。"""
    db_path = os.path.abspath(SQLITE_PATH) if (IS_SQLITE and SQLITE_PATH) else ""
    return {
        "ok": True,
        "version": APP_VERSION,
        "time": datetime.now().isoformat(),
        "db": "sqlite" if IS_SQLITE else "external",
        "db_path": db_path or ("memory" if IS_SQLITE else "(external)"),
        "persistent": bool(db_path) and _is_on_volume(os.path.dirname(db_path)),
        "db_dir_error": SQLITE_DIR_ERROR,
        "secret_source": "env" if SECRET_SOURCE == "env" else "generated",
        "users": db.query(User).count(),
        "tasks": db.query(Task).count(),
        "subtasks": db.query(SubTask).count(),
        "projects": db.query(Project).count(),
        "watchlist": db.query(WatchItem).count(),
        "quotes": db.query(Quote).count(),
        "routines": db.query(Routine).count(),
        "discussions": db.query(Discussion).count(),
        "tools": db.query(Tool).count(),
        "knowledge": db.query(Knowledge).count(),
        "project_templates": db.query(ProjectTemplate).count(),
        "tool_runs": db.query(ToolRun).count(),
        "token_usage": db.query(TokenUsage).count(),
        "month_tokens": month_usage_total(db),
        "month_budget": MONTHLY_TOKEN_BUDGET,
        "project_docs": db.query(ProjectDoc).count(),
        "primary_project": (_primary_project(db).name if _primary_project(db) else ""),
        "ai_engines": len(ai_engine.SPECS),
        "ai_configured": ai_engine.any_configured(),
        "ai_muted": sorted(ai_engine.MUTED.keys()),      # v3.55：停用但保留密钥的（名字而已，不含密钥）
        "egress": dict(EGRESS_STATE),                    # v3.56：上线容器能不能访问行情源（不含任何凭据）
    }


LOGIN_BODY = """
<div class="card" style="max-width:420px;margin:0 auto;">
  <h2>登录</h2>
  <form method="post" action="/login">
    <div class="form-group"><label>用户名</label><input name="username" required autocomplete="username"></div>
    <div class="form-group"><label>密码</label><input name="password" type="password" required autocomplete="current-password"></div>
    <button class="btn" style="width:100%" type="submit">登 录</button>
  </form>
  <p class="muted" style="margin-top:16px">还没有账号？<a href="/register" style="color:#667eea">注册一个</a></p>
</div>
"""

REGISTER_BODY = """
<div class="card" style="max-width:420px;margin:0 auto;">
  <h2>注册</h2>
  <form method="post" action="/register">
    <div class="form-group"><label>用户名（3–20 位）</label><input name="username" required minlength="3" maxlength="20" autocomplete="username"></div>
    <div class="form-group"><label>密码（至少 6 位）</label><input name="password" type="password" required minlength="6" autocomplete="new-password"></div>
    <div class="form-group"><label>确认密码</label><input name="password2" type="password" required minlength="6" autocomplete="new-password"></div>
    <button class="btn" style="width:100%" type="submit">创建账号</button>
  </form>
  <p class="muted" style="margin-top:16px">已有账号？<a href="/login" style="color:#667eea">去登录</a></p>
</div>
"""


@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request, db: Session = Depends(get_db)):
    if get_user_optional(request, db):
        return RedirectResponse(url="/", status_code=303)
    return render("登录", LOGIN_BODY, None, notice_from(request))


@app.post("/login")
async def login(request: Request, db: Session = Depends(get_db)):
    form = await request.form()
    username = (form.get("username") or "").strip()
    password = form.get("password") or ""
    ip = (request.headers.get("x-forwarded-for") or "").split(",")[0].strip() or (
        request.client.host if request.client else "unknown")

    wait = login_locked(username, ip)
    if wait:
        return RedirectResponse(url=f"/login?err=尝试次数过多，请 {wait // 60 + 1} 分钟后再试", status_code=303)

    user = db.query(User).filter(User.username == username).first()
    if not user or not verify_password(password, user.hashed_password):
        record_login_fail(username, ip)
        remain = remaining_tries(username)
        if remain:
            tip = f"用户名或密码错误，还可尝试 {remain} 次"
        else:
            tip = "用户名或密码错误，该账号已临时锁定 10 分钟"
            log_message(db, "安全告警", f"账号「{username or '(空)'}」连续登录失败达上限，已临时锁定。来源 IP：{ip}")
            db.commit()
        return RedirectResponse(url=f"/login?err={tip}", status_code=303)

    clear_login_fails(username)
    audit(db, user, "登录", "user", user.id, f"来自 {ip}", request)
    db.commit()
    response = RedirectResponse(url="/tasks", status_code=303)
    return set_auth_cookie(response, create_access_token(user), secure=is_https(request))


@app.get("/register", response_class=HTMLResponse)
async def register_page(request: Request, db: Session = Depends(get_db)):
    if get_user_optional(request, db):
        return RedirectResponse(url="/", status_code=303)
    return render("注册", REGISTER_BODY, None, notice_from(request))


@app.post("/register")
async def register(request: Request, db: Session = Depends(get_db)):
    form = await request.form()
    username = (form.get("username") or "").strip()
    password = form.get("password") or ""
    password2 = form.get("password2") or ""
    if not (3 <= len(username) <= 20):
        return RedirectResponse(url="/register?err=用户名需 3–20 位", status_code=303)
    if len(password) < 6:
        return RedirectResponse(url="/register?err=密码至少 6 位", status_code=303)
    if password != password2:
        return RedirectResponse(url="/register?err=两次密码不一致", status_code=303)
    if db.query(User).filter(User.username == username).first():
        return RedirectResponse(url="/register?err=该用户名已被占用", status_code=303)
    user = User(username=username, hashed_password=get_password_hash(password), role="user")
    db.add(user)
    db.commit()
    db.refresh(user)
    log_message(db, "账号注册", f"新成员「{username}」注册成功。", user)
    audit(db, user, "注册", "user", user.id, "自助注册", request)
    db.commit()
    response = RedirectResponse(url="/tasks?ok=注册成功，已为你登录", status_code=303)
    return set_auth_cookie(response, create_access_token(user), secure=is_https(request))


PASSWORD_BODY = """
<div class="card" style="max-width:420px;margin:0 auto;">
  <h2>修改密码</h2>
  <form method="post" action="/account/password">
    <div class="form-group"><label>当前密码</label><input name="old_password" type="password" required autocomplete="current-password"></div>
    <div class="form-group"><label>新密码（至少 6 位）</label><input name="new_password" type="password" required minlength="6" autocomplete="new-password"></div>
    <button class="btn" style="width:100%" type="submit">保存</button>
  </form>
</div>
"""


@app.get("/account/password", response_class=HTMLResponse)
async def password_page(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    return render("修改密码", PASSWORD_BODY, user, notice_from(request))


@app.post("/account/password")
async def change_password(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    form = await request.form()
    old = form.get("old_password") or ""
    new = form.get("new_password") or ""
    if not verify_password(old, user.hashed_password):
        return RedirectResponse(url="/account/password?err=当前密码不正确", status_code=303)
    if len(new) < 6:
        return RedirectResponse(url="/account/password?err=新密码至少 6 位", status_code=303)
    user.hashed_password = get_password_hash(new)
    user.token_version = int(user.token_version or 0) + 1   # 其他设备上的旧 token 立即作废
    DEFAULT_PW_USERS.discard(user.id)
    log_message(db, "安全", f"「{user.username}」修改了登录密码，其他设备上的登录已失效。", user)
    audit(db, user, "修改密码", "user", user.id, "会话版本 +1，其他设备失效", request)
    db.commit()
    response = RedirectResponse(url="/?ok=密码已更新，其他设备已退出", status_code=303)
    return set_auth_cookie(response, create_access_token(user), secure=is_https(request))


@app.get("/logout")
async def logout():
    response = RedirectResponse(url="/", status_code=303)
    response.delete_cookie("token", path="/")
    return response


# --------------------------------------------------------------------------- AI 员工
INPUT_CSS = 'width:100%;padding:10px;border:1px solid #ccd;border-radius:8px;font-size:15px'
LABEL_CSS = 'display:block;margin:10px 0 4px;font-weight:600'


def _engine_options(cur: str) -> str:
    out = [f'<option value=""{" selected" if not cur else ""}>未绑定</option>']
    for k, v in ai_engine.SPECS.items():
        out.append(f'<option value="{esc(k)}"{" selected" if cur == k else ""}>{esc(v["display"])}</option>')
    return "".join(out)


def _step_after_options(cur: str) -> str:
    """自定义岗位插在哪一步之后。财务审核放最后，所以「末尾」就是所有步骤之后。"""
    out = []
    for r, t, _ in DISPATCH_PLAN:
        out.append(f'<option value="{esc(r)}"{" selected" if cur == r else ""}>「{esc(t)}」之后</option>')
    return "".join(out)


@app.get("/agents", response_class=HTMLResponse)
async def agents_page(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    admin = is_admin(user)
    base_roles = {r: t for r, t, _ in DISPATCH_PLAN}
    cards = ""
    for a in db.query(Agent).order_by(Agent.id).all():
        done = db.query(SubTask).filter(SubTask.assigned_to == a.id, SubTask.status == "completed").count()
        live = db.query(SubTask).filter(SubTask.assigned_to == a.id, SubTask.status == "in_progress").count()
        color = "#27ae60" if a.status == "active" else "#e74c3c"
        is_base = (a.role or "") in base_roles
        if is_base:
            pos = f'流水线固定步骤：{esc(base_roles[a.role])}'
        elif a.in_pipeline:
            after = dict((r, t) for r, t, _ in DISPATCH_PLAN).get(a.step_after or "", "")
            pos = f'自定义 · 参加流水线：插在{("「" + esc(after) + "」之后") if after else "末尾"}，步骤名「{esc(a.step_title or a.name)}」'
        else:
            pos = '自定义 · 不参加流水线（只在讨论模式上黑板）'
        _pf = db.query(AgentProfile).filter(AgentProfile.agent_id == a.id).first()
        if _pf and _pf.primary_engine:
            _bd = _jload(_pf.backup_engines, [])
            _br = _jload(_pf.backup_reasons, {})
            _bc = _jload(_pf.switch_conditions, {})
            _bhtml = "".join(
                f'<div style="color:#666;font-size:14px">· {esc(ai_engine.SPECS.get(b, {}).get("display", b))}'
                f'　条件：{esc(_bc.get(b, "主选不可用时自动切换"))}</div>' for b in _bd) or \
                '<div style="color:#999;font-size:14px">· 当前没有可用的备选（只配了一家引擎）</div>'
            profile_line = (
                f'<div style="background:#f7fbff;border-left:3px solid #3498db;padding:8px 10px;margin:6px 0">'
                f'<div><strong>主选：</strong>{esc(ai_engine.SPECS.get(_pf.primary_engine, {}).get("display", _pf.primary_engine))}'
                f'<span style="color:#666;font-size:14px">　{esc(_pf.primary_reason or "")}</span></div>'
                f'{_bhtml}'
                f'<div style="color:#666;font-size:14px;margin-top:4px">历史：{_pf.done_steps}/{_pf.total_steps} 步完成'
                f'{"，平均质量 %.0f 分" % _pf.avg_quality if _pf.done_steps else ""}</div></div>')
        else:
            profile_line = ('<div style="color:#999;font-size:14px">还没有画像数据（跑过任务或点右上角'
                            '「重算主备」后出现）</div>')
        edit = ""
        if admin:
            role_input = (f'<p class="muted">角色 <code>{esc(a.role)}</code>（固定岗位，键名不可改，否则历史子任务对不上）</p>'
                          if is_base else
                          f'<label style="{LABEL_CSS}">角色键名</label>'
                          f'<input name="role" value="{esc(a.role)}" style="{INPUT_CSS}">')
            pipe = ""
            if not is_base:
                pipe = (f'<label style="{LABEL_CSS}">是否参加流水线</label>'
                        f'<select name="in_pipeline" style="{INPUT_CSS}">'
                        f'<option value="0"{" selected" if not a.in_pipeline else ""}>不参加（只上讨论黑板）</option>'
                        f'<option value="1"{" selected" if a.in_pipeline else ""}>参加（多跑一步）</option></select>'
                        f'<label style="{LABEL_CSS}">插在哪一步之后</label>'
                        f'<select name="step_after" style="{INPUT_CSS}">{_step_after_options(a.step_after or "")}</select>'
                        f'<label style="{LABEL_CSS}">这一步在页面上叫什么</label>'
                        f'<input name="step_title" value="{esc(a.step_title or "")}" placeholder="留空就用岗位名" style="{INPUT_CSS}">')
            edit = f"""
            <details style="margin-top:10px">
              <summary style="cursor:pointer;color:#3498db;font-size:15px">✏️ 编辑这个岗位</summary>
              <form method="post" action="/agents/{a.id}/update" style="margin-top:8px">
                <label style="{LABEL_CSS}">岗位名称</label>
                <input name="name" value="{esc(a.name)}" required style="{INPUT_CSS}">
                {role_input}
                <label style="{LABEL_CSS}">职责（会作为这一步的写作要求）</label>
                <textarea name="capability_profile" rows="3" style="{INPUT_CSS}">{esc(a.capability_profile or "")}</textarea>
                <label style="{LABEL_CSS}">用哪个引擎</label>
                <select name="provider" style="{INPUT_CSS}">{_engine_options(a.provider or "")}</select>
                {pipe}
                <div style="display:flex;gap:8px;margin-top:12px">
                  <button class="btn btn-green" style="flex:1">保存</button>
                </div>
              </form>
              <form method="post" action="/agents/{a.id}/toggle" style="margin-top:8px">
                <button class="btn btn-sm" style="width:100%;background:{'#e67e22' if a.status == 'active' else '#27ae60'}">
                  {'停用这个岗位' if a.status == 'active' else '启用这个岗位'}</button>
              </form>
            </details>"""
        cards += f"""
        <div class="list-item">
          <div class="row"><h3>{esc(a.name)}</h3><span class="badge" style="background:{color}">{esc(a.status)}</span></div>
          <p class="muted"><strong>角色：</strong>{esc(a.role)}</p>
          <p class="muted"><strong>引擎：</strong>{esc(ai_engine.SPECS.get(a.provider or '', {}).get('display', '未绑定'))}
            {'' if ai_engine.configured(a.provider or '') else '（密钥未配置）'}</p>
          <p class="muted"><strong>能力：</strong>{esc(a.capability_profile or '')}</p>
          <p class="muted">{pos}</p>
          {profile_line}
          <div class="meta"><span>已完成 {done}</span><span>进行中 {live}</span></div>
          {edit}
        </div>
        """
    add_form = ""
    if admin:
        add_form = f"""
        <div class="card" style="margin-bottom:18px">
          <h3 style="margin-bottom:6px">+ 新增岗位</h3>
          <p class="muted">加进来之后：勾选「参加流水线」就会在派发时多跑一步；不勾选则只在讨论模式上黑板发言。</p>
          <form method="post" action="/agents/new">
            <label style="{LABEL_CSS}">岗位名称（中文，页面上显示的就是它）</label>
            <input name="name" required placeholder="例如：合规审核" style="{INPUT_CSS}">
            <label style="{LABEL_CSS}">角色键名（英文，用于内部识别，建好后不建议再改）</label>
            <input name="role" required placeholder="例如：compliance" style="{INPUT_CSS}">
            <label style="{LABEL_CSS}">职责（这一步要做到什么，会直接作为写作要求发给 AI）</label>
            <textarea name="capability_profile" rows="3" placeholder="例如：核对方案是否触碰监管红线，列出具体条款与整改建议" style="{INPUT_CSS}"></textarea>
            <label style="{LABEL_CSS}">用哪个引擎</label>
            <select name="provider" style="{INPUT_CSS}">{_engine_options('')}</select>
            <label style="{LABEL_CSS}">是否参加流水线</label>
            <select name="in_pipeline" style="{INPUT_CSS}">
              <option value="0" selected>不参加（只上讨论黑板）</option>
              <option value="1">参加（多跑一步）</option>
            </select>
            <label style="{LABEL_CSS}">插在哪一步之后</label>
            <select name="step_after" style="{INPUT_CSS}">{_step_after_options('tester')}</select>
            <label style="{LABEL_CSS}">这一步在页面上叫什么（留空用岗位名）</label>
            <input name="step_title" placeholder="例如：合规复核" style="{INPUT_CSS}">
            <button class="btn btn-green" style="width:100%;margin-top:14px">创建岗位</button>
          </form>
        </div>
        """
    recalc = (""
              if not admin else
              '<form method="post" action="/agents/recompute" style="margin-bottom:14px">'
              '<button class="btn btn-ghost" style="width:100%">🔄 重算主备引擎与理由（按真实调用数据）</button>'
              '<p class="muted" style="font-size:13px;margin-top:6px">每天凌晨 3 点后自动算一次；'
              '手工绑定的引擎优先于自动推荐。</p></form>')
    body = (f'<h2 style="margin-bottom:16px;color:#2c3e50">AI 员工（{db.query(Agent).count()}）</h2>'
            f'{recalc}{add_form}{cards}')
    return render("AI 员工", body, user, notice_from(request), "/agents")


@app.post("/agents/recompute")
async def agents_recompute(request: Request, db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    n = recompute_profiles(db)
    audit(db, me, "重算主备引擎", "agent", 0, f"{n} 个岗位", request)
    db.commit()
    return RedirectResponse(f"/agents?ok=已重算 {n} 个岗位的主选与备选引擎", status_code=303)


@app.get("/admin/engines", response_class=HTMLResponse)
async def engines_page(request: Request, db: Session = Depends(get_db)):
    """v3.41：引擎画像页。所有数字来自真实调用记录，没跑过就明说没跑过，不留假数据位。"""
    user = get_user_optional(request, db)
    if not is_admin(user):
        return goto_login()
    rows = engine_scores(db)
    rows.sort(key=lambda r: (-r["success"], r["seconds"]))
    trs = ""
    for r in rows:
        calls, fails = r["calls"], r["fails"]
        disp = ai_engine.SPECS.get(r["engine"], {}).get("display", r["engine"])
        errs = "、".join(f"{k}×{v}" for k, v in (r["errors"] or {}).items()) or "—"
        if not calls:
            stat = '<span style="color:#999">还没有调用记录</span>'
        else:
            stat = f'成功率 {r["success"]:.0%}（{calls - fails}/{calls}）'
        trs += (f'<tr><td><b>{esc(disp)}</b><div style="color:#999;font-size:12px">{esc(r["engine"])}</div></td>'
                f'<td>{stat}</td>'
                f'<td>{"%.0f 分" % (r["quality"] * 100) if calls else "—"}</td>'
                f'<td>{"%.0f 秒" % r["seconds"] if calls else "—"}</td>'
                f'<td>{r["tokens"] or "—"}</td>'
                f'<td style="font-size:13px">{esc(errs)}</td></tr>')
    recent = (db.query(TokenUsage).order_by(TokenUsage.id.desc()).limit(10).all())
    rec_html = "".join(
        f'<div style="padding:6px 0;border-top:1px solid #eee;font-size:14px">'
        f'{t.created_at.strftime("%m-%d %H:%M")}　'
        f'{esc(ai_engine.SPECS.get(t.engine or "", {}).get("display", t.engine or ""))}　'
        f'{esc(t.step or "")}　{t.total_tokens} tokens'
        f'{"（估算）" if t.estimated else ""}</div>' for t in recent) or '<p class="muted">还没有调用记录。</p>'
    body = f"""
    <h2 style="margin-bottom:12px;color:#2c3e50">AI 引擎画像</h2>
    <p class="muted">数字全部来自本机真实调用流水（token_usage）与每次成功/失败记录，不是预设排名。
      没跑过的引擎显示「还没有调用记录」，按中性分参与排队但不冒充有数据。</p>
    <div class="card" style="overflow-x:auto">
      <table style="width:100%;border-collapse:collapse;font-size:14px">
        <tr style="text-align:left;color:#666">
          <th style="padding:6px">引擎</th><th style="padding:6px">成功率</th><th style="padding:6px">质量分</th>
          <th style="padding:6px">平均耗时</th><th style="padding:6px">均耗 tokens</th><th style="padding:6px">常见失败</th>
        </tr>
        {trs}
      </table>
    </div>
    <div class="card"><h3 style="margin-bottom:6px">最近 10 次调用</h3>{rec_html}</div>
    <form method="post" action="/agents/recompute"><button class="btn btn-ghost" style="width:100%">🔄 按当前画像重算各岗位主备引擎</button></form>
    """
    return render("AI 引擎画像", body, user, notice_from(request), "/admin/engines")


@app.post("/agents/new")
async def agent_create(request: Request, db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    form = await request.form()
    name = (form.get("name") or "").strip()
    role = (form.get("role") or "").strip().lower().replace(" ", "_")[:40]
    if not name or not role:
        return RedirectResponse("/agents?err=岗位名称和角色键名都要填", status_code=303)
    if db.query(Agent).filter(Agent.role == role).first():
        return RedirectResponse(f"/agents?err=角色键名「{role}」已存在，换一个", status_code=303)
    a = Agent(name=name[:40], role=role, capability_profile=(form.get("capability_profile") or "").strip(),
              provider=(form.get("provider") or "").strip() or None, status="active",
              in_pipeline=1 if (form.get("in_pipeline") or "0") == "1" else 0,
              step_after=(form.get("step_after") or "").strip()[:40],
              step_title=(form.get("step_title") or "").strip()[:40])
    db.add(a)
    db.commit()
    audit(db, me, "新增岗位", "agent", a.id, f"{a.name}（{a.role}）", request)
    db.commit()
    recompute_profiles(db)
    return RedirectResponse(f"/agents?ok=已新增岗位「{a.name}」", status_code=303)


@app.post("/agents/{agent_id}/update")
async def agent_update(agent_id: int, request: Request, db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    a = db.query(Agent).filter(Agent.id == agent_id).first()
    if not a:
        raise HTTPException(status_code=404, detail="岗位不存在")
    form = await request.form()
    base_roles = {r for r, _, _ in DISPATCH_PLAN}
    new_role = (form.get("role") or "").strip().lower().replace(" ", "_")[:40]
    if a.role not in base_roles and new_role and new_role != a.role:
        if db.query(Agent).filter(Agent.role == new_role, Agent.id != a.id).first():
            return RedirectResponse(f"/agents?err=角色键名「{new_role}」已存在", status_code=303)
        a.role = new_role
    a.name = (form.get("name") or a.name).strip()[:40]
    a.capability_profile = (form.get("capability_profile") or "").strip()
    a.provider = (form.get("provider") or "").strip() or None
    if a.role not in base_roles:
        a.in_pipeline = 1 if (form.get("in_pipeline") or "0") == "1" else 0
        a.step_after = (form.get("step_after") or "").strip()[:40]
        a.step_title = (form.get("step_title") or "").strip()[:40]
    db.commit()
    audit(db, me, "修改岗位", "agent", a.id, f"{a.name}（{a.role}）", request)
    db.commit()
    return RedirectResponse(f"/agents?ok=岗位「{a.name}」已更新（只影响之后派发的任务）", status_code=303)


@app.post("/agents/{agent_id}/toggle")
async def agent_toggle(agent_id: int, request: Request, db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    a = db.query(Agent).filter(Agent.id == agent_id).first()
    if not a:
        raise HTTPException(status_code=404, detail="岗位不存在")
    if (a.role or "") in {r for r, _, _ in DISPATCH_PLAN}:
        return RedirectResponse("/agents?err=固定岗位不能停用，否则派发会缺角色；改职责或引擎即可", status_code=303)
    a.status = "inactive" if (a.status or "active") == "active" else "active"
    db.commit()
    audit(db, me, "启停岗位", "agent", a.id, f"{a.name} → {a.status}", request)
    db.commit()
    return RedirectResponse(f"/agents?ok=岗位「{a.name}」已{'停用' if a.status == 'inactive' else '启用'}", status_code=303)


# --------------------------------------------------------------------------- 任务列表
@app.get("/tasks", response_class=HTMLResponse)
async def tasks_page(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()

    status_filter = request.query_params.get("status") or ""
    try:
        page = max(1, int(request.query_params.get("page") or 1))
    except ValueError:
        page = 1

    q = db.query(Task) if is_admin(user) else db.query(Task).filter(Task.created_by == user.id)
    if status_filter in TASK_STATUS_TEXT:
        q = q.filter(Task.status == status_filter)
    total = q.count()
    pages = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE)
    page = min(page, pages)
    tasks = q.order_by(Task.created_at.desc()).offset((page - 1) * PAGE_SIZE).limit(PAGE_SIZE).all()

    items = ""
    for t in tasks:
        subs = db.query(SubTask).filter(SubTask.task_id == t.id).all()
        finished = sum(1 for s in subs if s.status == "completed")
        failed_n = sum(1 for s in subs if s.status == "failed")
        pct = int(finished / len(subs) * 100) if subs else 0
        fail_chip = f'<span class="badge" style="background:#e74c3c">失败 {failed_n}</span>' if failed_n else ""
        items += f"""
        <div class="list-item">
          <div class="row">
            <h3>{esc(t.title)}</h3>
            <div>{fail_chip}<span class="badge" style="background:{TASK_STATUS_COLOR.get(t.status, '#95a5a6')}">{TASK_STATUS_TEXT.get(t.status, t.status)}</span></div>
          </div>
          <p class="muted">{esc((t.description or '')[:120])}</p>
          <div class="progress"><i style="width:{pct}%"></i></div>
          <div class="meta"><span>优先级 {'⭐' * (t.priority or 1)}</span><span>子任务 {finished}/{len(subs)}</span><span>{t.created_at.strftime('%Y-%m-%d %H:%M')}</span></div>
          <a href="/tasks/{t.id}" class="btn btn-blue btn-sm">查看详情</a>
        </div>
        """
    if not items:
        items = '<div class="empty">还没有任务，点右上角「新建任务」开始</div>'

    tabs = [("", "全部")]
    tabs += [(k, v) for k, v in TASK_STATUS_TEXT.items()]
    tab_html = "".join(
        f'<a class="btn btn-sm {"btn-blue" if status_filter == key else "btn-ghost"}" href="/tasks{"?status=" + key if key else ""}">{label}</a>'
        for key, label in tabs
    )
    pager = ""
    if pages > 1:
        prev_link = f'/tasks?page={page - 1}' + (f'&status={status_filter}' if status_filter else '')
        next_link = f'/tasks?page={page + 1}' + (f'&status={status_filter}' if status_filter else '')
        pager = '<div class="pager">'
        if page > 1:
            pager += f'<a class="btn btn-ghost btn-sm" href="{prev_link}">上一页</a>'
        pager += f'<span class="muted" style="align-self:center">第 {page}/{pages} 页</span>'
        if page < pages:
            pager += f'<a class="btn btn-ghost btn-sm" href="{next_link}">下一页</a>'
        pager += "</div>"

    body = f"""
    <div class="row" style="margin-bottom:16px">
      <h2 style="color:#2c3e50">任务（{total}）</h2>
      <a href="/tasks/create" class="btn">+ 新建任务</a>
    </div>
    <div style="margin-bottom:10px">
      <a href="/export/tasks.csv" class="btn btn-ghost btn-sm">⬇ 导出 CSV</a>
      <a href="/export/tasks.json" class="btn btn-ghost btn-sm">⬇ 导出 JSON</a>
      <span class="muted" style="margin-left:6px">{"导出全部用户的任务" if is_admin(user) else "只导出你自己的任务"}</span>
    </div>
    <div style="margin-bottom:14px">{tab_html}</div>
    {items}
    {pager}
    """
    return render("任务", body, user, notice_from(request), "/tasks", unread=unread_count(db, user))


CREATE_BODY = """
<div class="card">
  <h2>新建任务</h2>
  __RECOMMEND__
  <form method="get" action="/tasks/create" style="margin-bottom:12px">
    <label style="display:block;font-size:14px;color:#666;margin-bottom:6px">不确定该走哪个岗位？先把任务描述贴进来，看系统推荐（不会创建任务）</label>
    <input name="probe" placeholder="例如：执行工具任务，抓取数据并核对结果" style="width:100%;padding:10px;border:1px solid #ddd;border-radius:8px">
    <button class="btn btn-ghost" type="submit" style="margin-top:8px">看推荐</button>
  </form>
  <form method="post" action="/tasks/create">
    <div class="form-group"><label>任务标题</label><input name="title" required maxlength="80" placeholder="一句话说清要做什么"></div>
    <div class="form-group"><label>任务描述</label><textarea name="description" required placeholder="背景、目标、验收标准…"></textarea></div>
    <div class="form-group"><label>优先级</label>
      <select name="priority"><option value="1">⭐ 低</option><option value="2">⭐⭐ 中</option><option value="3">⭐⭐⭐ 高</option></select>
    </div>
    <div class="form-group"><label>所属项目</label>__PROJECT_OPTIONS__</div>
    <button class="btn" type="submit">创建任务</button>
  </form>
</div>
"""


@app.get("/tasks/create", response_class=HTMLResponse)
async def create_task_page(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    rows = (db.query(Project).filter(Project.status == "active")
            .order_by(Project.is_primary.desc(), Project.name).all())
    opts = "".join(
        f'<option value="{p.id}"{" selected" if p.is_primary else ""}>'
        f'{esc(p.name)}{"（主项目）" if p.is_primary else ""}</option>' for p in rows
    ) or '<option value="">（还没有项目，按主项目处理）</option>'
    probe = (request.query_params.get("probe") or "").strip()
    rec_html = ""
    if probe:
        recs = role_recommendations(db, probe, 3)
        if recs:
            rows_html = ""
            for i, r in enumerate(recs):
                medal = ["🥇 首选", "🥈 备选", "🥉 参考"][i]
                eng = ai_engine.SPECS.get(r["engine"], {}).get("display", r["engine"]) or "未定"
                rows_html += (f'<div style="padding:10px 0;border-top:1px solid #eee">'
                              f'<b>{medal}：{esc(r["name"])}（{esc(r["role"])}）· {esc(eng)}'
                              f'　匹配度 {r["score"]:.0f}%</b>'
                              f'<div style="color:#666;font-size:14px;margin-top:4px">{esc(r["reason"])}</div></div>')
            rec_html = ('<div class="card" style="background:#f7fbff;border-left:4px solid #3498db">'
                        f'<b>系统推荐岗位</b>（按任务描述关键词 + 该岗位历史质量，不含人工偏好）{rows_html}'
                        '<div style="color:#999;font-size:13px;margin-top:6px">'
                        '派发时仍按固定 6 步 + 自定义岗位走，这份推荐只告诉你「这活最像谁的」。</div></div>')
        else:
            rec_html = '<div class="card"><b>系统推荐岗位</b><p style="color:#666">还没有可推荐的岗位（先到「AI 员工」页建岗位）。</p></div>'
    body = (CREATE_BODY.replace("__PROJECT_OPTIONS__", f'<select name="project_id">{opts}</select>')
            .replace("__RECOMMEND__", rec_html))
    return render("新建任务", body, user, notice_from(request), "/tasks")


@app.post("/tasks/create")
async def create_task(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    form = await request.form()
    title = (form.get("title") or "").strip()
    description = (form.get("description") or "").strip()
    if not title:
        return RedirectResponse(url="/tasks/create?err=标题不能为空", status_code=303)
    try:
        priority = min(3, max(1, int(form.get("priority") or 1)))
    except ValueError:
        priority = 1
    try:
        pid = int(form.get("project_id") or 0)
    except ValueError:
        pid = 0
    if not pid:                                   # 没选项目就挂主项目
        pr = _primary_project(db)
        pid = pr.id if pr else None
    task = Task(title=title[:80], description=description, priority=priority, created_by=user.id,
                status="pending", project_id=pid or None)
    db.add(task)
    db.commit()
    db.refresh(task)
    log_message(db, "任务创建", f"新任务「{task.title}」已创建，等待派发。", user, task.id)
    try:                                    # v3.41：建任务时把当时的岗位推荐留痕，事后能复盘推荐准不准
        for r in role_recommendations(db, f"{title} {description}", 1):
            db.add(RoleMatchLog(task_id=task.id, recommended_role=r["role"],
                                recommended_engine=r["engine"] or "", match_score=r["score"],
                                match_reason=r["reason"][:500]))
    except Exception:
        pass
    audit(db, user, "创建任务", "task", task.id, task.title[:60], request)
    db.commit()
    return RedirectResponse(url=f"/tasks/{task.id}?ok=任务已创建", status_code=303)


# --------------------------------------------------------------------------- 任务详情
def _subtask_sequence(db: Session, task_id: int):
    return db.query(SubTask).filter(SubTask.task_id == task_id).order_by(SubTask.id).all()


def _rich(text: str) -> str:
    """把 **粗体** 渲染成真粗体。先转义再替换：标签是我们自己加的，不会把内容里的 HTML 带进来。"""
    body = esc(text or "")
    return re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", body)


def _duration_text(task: Task) -> str:
    if not task.created_at:
        return "-"
    end = task.completed_at or datetime.now()
    secs = max(0, int((end - task.created_at).total_seconds()))
    if secs < 60:
        return f"{secs} 秒"
    if secs < 3600:
        return f"{secs // 60} 分 {secs % 60} 秒"
    return f"{secs // 3600} 小时 {(secs % 3600) // 60} 分"


def build_task_result(db: Session, task: Task) -> str:
    """把 4 个子任务的产出拼成一份任务级总结，落进 tasks.result。"""
    subs = _subtask_sequence(db, task.id)
    parts = []
    for i, s in enumerate(subs, start=1):
        tag = SUBTASK_STATUS_TEXT.get(s.status, s.status)
        body = (s.result or "").strip() or "（无产出）"
        if s.status == "failed" and s.error_message:
            body = f"失败原因：{s.error_message.strip()}"
        parts.append(f"【{i}. {s.title}】({tag})\n{body}")
    return "\n\n".join(parts)


TASK_OUT_CAT = "任务产出"          # v3.52：任务跑完自动沉淀到项目资料，给下个任务当真材料


def _settle_task_to_project(db: Session, task) -> bool:
    """v3.52（补 P0 衔接缺口）：任务完成把结论沉淀成项目资料。
    幂等：同一任务固定 path=task:<id>，重复调用只更新那一条，不会堆出一堆重复档。
    """
    if not task or not task.project_id:
        return False
    body = (task.result or "").strip()
    if not body:
        return False
    path = "task:%d" % task.id
    try:
        doc = (db.query(ProjectDoc)
               .filter(ProjectDoc.project_id == task.project_id, ProjectDoc.path == path).first())
        if not doc:
            doc = ProjectDoc(project_id=task.project_id, category=TASK_OUT_CAT, path=path)
            db.add(doc)
        doc.title = ("任务产出 · " + (task.title or ""))[:200]
        doc.ext = "md"
        doc.excerpt = body[:8000]
        doc.size = len(body)
        doc.created_at = datetime.now()
        db.flush()
        return True
    except Exception as e:                     # 沉淀失败不能影响任务本身，留痕即可
        db.rollback()
        log_message(db, "任务沉淀", f"任务「{(task.title or '')[:30]}」沉淀项目资料失败：{str(e)[:120]}",
                    None, task.id)
        db.commit()
        return False


def _maybe_complete_task(db: Session, task: Task, user: User):
    subs = _subtask_sequence(db, task.id)
    if not subs:
        return
    if all(s.status == "completed" for s in subs) and task.status != "completed":
        task.status = "completed"
        task.completed_at = datetime.now()
        task.result = build_task_result(db, task)
        log_message(db, "任务完成",
                    f"任务「{task.title}」的 {len(subs)} 个子任务全部完成，已自动汇总任务结果并归档。",
                    user, task.id)
        db.commit()
        if _settle_task_to_project(db, task):
            log_message(db, "任务沉淀", f"任务「{task.title}」的结论已沉淀到项目资料（task:{task.id}）。",
                        user, task.id)
            db.commit()


# --------------------------------------------------------------------------- v3.24 失败分类与格式校验
def classify_error(msg: str) -> str:
    """把失败原因归成 6 类，统计时不用一条条读。纯字符串判断，不调 AI。"""
    m = (msg or "").lower()
    if "未配置密钥" in m or "未配密钥" in m:
        return "密钥"
    if "超时" in m or "timeout" in m or "timed out" in m:
        return "超时"
    if "1305" in m or "429" in m or "访问量" in m or "限流" in m or "rate limit" in m:
        return "限流"
    if "connect" in m or "网络" in m or "dns" in m or "ssl" in m:
        return "网络"
    if "content" in m or "审核" in m or "违规" in m:
        return "内容"
    return "模型错误"


REVIEW_FAIL_WORDS = ("不通过", "未通过", "不合格", "未达标")
REVIEW_ISSUE_KEYS = ("发现的问题", "修复建议", "问题清单")


def _extract_issues(text: str) -> str:
    """把「发现的问题」「修复建议」小节抽出来，作为打回时写进提示词的修改要求。"""
    t = text or ""
    picked = []
    for key in REVIEW_ISSUE_KEYS:
        i = t.find(key)
        if i >= 0:
            picked.append(t[i:i + 600])
    return ("\n\n".join(picked) or t[:600]).strip()


def judge_review(text: str) -> tuple:
    """从「检查总结」的产出里读验收结论。
    保守原则：只有验收结论里明确写了不通过才打回，其余一律放行 ——
    宁可少返工一次，也不要因为读不懂格式就白烧一轮 token。"""
    t = text or ""
    seg = t
    for key in ("验收结论", "结论"):
        i = t.find(key)
        if i >= 0:
            seg = t[i:i + 400]
            break
    if any(w in seg for w in REVIEW_FAIL_WORDS):
        return False, _extract_issues(t)
    return True, ""


AC_RE = re.compile(r"AC[\s\-_]?(\d{1,2})")


def review_check(step1_text: str, summary: str, strict_first: bool = True) -> tuple:
    """v3.40：验收标准要能机械核对，不靠 AI 自己说「我通过了」。

    返回 (是否通过, 问题清单, 该打回哪一步)。
    规则：
      1. 第 1 步没给出编号 AC（且还是第一轮）→ 打回「需求分析」补验收标准；
      2. 检查总结漏了任何一条 AC 的逐条对照 → 打回「检查总结」补；
      3. 以上都齐了，再按原来的文字判定（明确写不通过才返工）。
    """
    acs = []
    for m in AC_RE.finditer(step1_text or ""):
        n = int(m.group(1))
        if 1 <= n <= 99 and n not in acs:
            acs.append(n)
    if not acs:
        if strict_first:
            return (False,
                    "- 归属：第 1 步「需求分析」 ｜ 问题：没有给出编号验收标准（AC-1、AC-2…）"
                    " ｜ 影响：第 5 步无法逐条核对。请先在需求分析里补齐编号 AC，再往下检查。", "需求分析")
        ok, issues = judge_review(summary)
        if ok:
            return True, "", ""
        # v3.44：有「归属」就打到那一步；没有归属先回「检查总结」自己重写一遍（最便宜）。
        # v3.45：第一轮还要验归属格式，写「某一步」这种含糊说法先打回重写，别让返工打偏。
        if strict_first:
            _fmt = owner_format_issue(summary)
            if _fmt:
                return (False,
                        "- 归属：第 5 步「检查总结」 ｜ 问题：问题清单的归属写法不合格 ｜ "
                        "影响：平台不知道这份清单该打回哪一步，返工会打偏。\n" + _fmt, "检查总结")
        return False, issues, (_owner_target(issues) or "检查总结")
    missing = []
    for n in acs:
        if not re.search(rf"AC[\s\-_]?{n}\b[^\n]{{0,40}}(通过|不通过)", summary or ""):
            missing.append(n)
    if missing:
        # v3.44：平台自己判出来的问题也按「归属」格式写，和第 5 步产出的问题清单同一口径
        return (False,
                "- 归属：第 5 步「检查总结」 ｜ 问题：缺少逐条核对 " + "、".join(f"AC-{n}" for n in missing) +
                " ｜ 影响：验收结论没有逐条对号，不可信。"
                "每条 AC 必须单独写一行「AC-n：通过/不通过 —— 证据：…」。", "检查总结")
    ok, issues = judge_review(summary)
    if ok:
        return True, "", ""
    if strict_first:
        _fmt = owner_format_issue(summary)
        if _fmt:
            return (False,
                    "- 归属：第 5 步「检查总结」 ｜ 问题：问题清单的归属写法不合格 ｜ "
                    "影响：平台不知道这份清单该打回哪一步，返工会打偏。\n" + _fmt, "检查总结")
    return False, issues, (_owner_target(issues) or "检查总结")


OWNER_LINE_RE = re.compile(r"归属[:：]\s*(?:第\s*\d+\s*步|整体)")
OWNER_VAGUE_RE = re.compile(r"归属[:：]\s*(某一步|相关环节|上游|前面几步|之前的步骤)")


def owner_format_issue(summary: str) -> str:
    """v3.45：检查第 5 步「2. 发现的问题」的归属写法合不合格。
    空串=合格；非空=整改要求（原样写进问题清单）。
    只在验收结论为「不通过」时校验 —— 通过了就没问题要归属，不能拿格式卡一个已通过的结论。
    """
    t = summary or ""
    if "发现的问题" not in t:
        return ""
    if ("不通过" not in t) and re.search(r"验收结论[^\n]{0,12}通过", t):
        return ""
    lines, _inside = [], False
    for ln in t.splitlines():                 # 按行扫，别用字符串切 —— 切开后残留的「3.」会被当成条目
        if "发现的问题" in ln:
            _inside = True
            continue
        if _inside and ("修复建议" in ln or "验收结论" in ln):
            break
        if _inside and re.match(r"^\s*(?:[-*·]|\d+[.、)])", ln):
            lines.append(ln.strip())
    if not lines:
        return ("「2. 发现的问题」下面没有条目：有问题的任务必须逐条写 "
                "`- 归属：第 N 步「步骤名」 ｜ 问题：… ｜ 影响：…`。")
    vague = [ln for ln in lines if OWNER_VAGUE_RE.search(ln)]
    bad = [ln for ln in lines if not OWNER_LINE_RE.search(ln)]
    parts = []
    if vague:
        parts.append("这些条目的归属写成「某一步 / 相关环节」这类含糊说法，等于没归属：\n"
                     + "\n".join("- " + v[:80] for v in vague[:4]))
    if bad:
        parts.append("这些条目没有按格式写归属：\n" + "\n".join("- " + b[:80] for b in bad[:4]))
    if not parts:
        return ""
    parts.append("每条都必须以 `- 归属：第 N 步「步骤名」 ｜ 问题：… ｜ 影响：…` 开头；"
                 "N 用真实步骤序号、步骤名照抄页面；不属于任何一步写 `归属：整体`。")
    return "\n".join(parts)


def _owner_target(issues: str) -> str:
    """v3.44：解析第 5 步按固定格式给出的「归属：第 N 步「步骤名」」，取最早的那一步。
    有归属就照它打回，不再靠关键词猜；没有归属返回空串，交给调用方决定。"""
    t = issues or ""
    seq = [x for _r, x, _i in DISPATCH_PLAN]
    own = []
    for m in re.finditer(r"归属[:：]\s*(?:第\s*)?([1-9])\s*步", t):
        i = int(m.group(1)) - 1
        if 0 <= i < len(seq):
            own.append(i)
    for name in seq:                                    # 「归属：任务执行」这种只写名字的
        if re.search(r"归属[:：][^\n]{0,12}" + re.escape(name), t):
            own.append(seq.index(name))
    return seq[min(own)] if own else ""


def _review_target(issues: str) -> str:
    """往回打给谁（v3.43：只回退必要的那一步，不再一律回第 1 步）。

    判据顺序：
    1) 问题清单**点了名**的步骤 → 回最早被点名的那一步（早修早好，后面的步骤反正要跟着重跑）；
       支持「第 N 步」写法。
    2) 明确说「验收标准本身写不出来 / 没编号」→ 回「需求分析」（这是设计缺陷，改下游没用）。
    3) 有 AC 但没兑现：按问题里的证据类型判断卡在哪一步 —— 说「未执行/环境不具备/没证据」回「任务执行」，
       说「代码/实现/跑不通」回「执行处理」，说「成本/预算/佣金」回「财务审核」。
    4) 都判不出来才回「方案设计」。
    """
    t = issues or ""
    seq = [t for _r, t, _i in DISPATCH_PLAN]
    own = _owner_target(t)
    if own:
        return own
    if any(w in t for w in ("AC 缺失", "没有给出编号", "没有编号验收标准", "验收标准无法核对", "不可核对")):
        return "需求分析"
    hits = [(t.find(name), name) for name in seq if name and name in t]
    m = re.search(r"第\s*([1-9])\s*步", t)
    if m and 1 <= int(m.group(1)) <= len(seq):
        hits.append((0, seq[int(m.group(1)) - 1]))
    if hits:
        return min(hits)[1]
    if any(w in t for w in ("未执行", "环境不具备", "没有证据", "无证据", "不能作为证据")):
        return "任务执行"
    if any(w in t for w in ("代码", "实现", "未实现", "函数", "片段", "跑不通")):
        return "执行处理"
    if any(w in t for w in ("财务", "成本", "预算", "佣金", "费用")):
        return "财务审核"
    return "方案设计"


def check_output_format(text: str) -> int:
    """产出格式是否合格：够长且带编号/小标题就算合格。只标注不拦截，
    免得为了格式把已经跑出来的内容判死。"""
    t = (text or "").strip()
    if len(t) < 300:
        return 0
    heads = ("1.", "1、", "一、", "## ", "### ", "# ", "**1")
    return 1 if any(h in t for h in heads) else 0


# --------------------------------------------------------------------------- v3.24 平台自动写总结
# 五个岗位的产出加起来几千字，委托人没法通读。这里让平台自己在任务跑完后
# 用一次 AI 调用压成一页纸（400 字），失败只留痕、绝不影响任务本身的结果。
SUMMARY_PER_STEP_CHARS = 1200   # 每步喂给总结者的原文上限，太长会把总结拖慢


def _summary_prompt(task: Task, material_rows) -> str:
    parts = []
    for i, (label, body) in enumerate(material_rows, 1):
        body = (body or "").strip()
        if not body:
            continue
        parts.append(f"【第{i}部分 {label}】\n{body[:SUMMARY_PER_STEP_CHARS]}")
    material = "\n\n".join(parts)
    return (
        f"任务标题：{task.title}\n"
        f"任务描述：{(task.description or '（无）')[:500]}\n\n"
        f"下面是这个任务的全部真实产出（过长部分已截断）：\n{material}\n\n"
        "请给委托人写一页纸总结，400 字以内，中文，严格按四段：\n"
        "1）一句话结论\n"
        "2）关键发现 3~5 条（有数字就写数字）\n"
        "3）能直接用的东西：直接列条目，没有就只写「无」两个字，别写「清单」这个标签\n"
        "4）缺口或风险（清单）\n"
        "不要复述过程，不要客套，不要评价写得怎么样。"
    )


async def _maybe_write_summary(task_id: int) -> dict:
    """任务已完成、但还没有总结时补一个。
    v3.27：调用点从流水线/讨论的 body 内部移到「运行标记已摘掉」之后 ——
    否则任务已完成却还占着执行位，用户点讨论/派发会被判「已经在跑」。"""
    db = SessionLocal()
    try:
        t = db.query(Task).filter(Task.id == task_id).first()
        need = bool(t and t.status == "completed" and not t.summary)
    finally:
        db.close()
    if not need:
        return {"ok": True, "skipped": True}
    return await write_task_summary(task_id)


async def write_task_summary(task_id: int) -> dict:
    """生成并保存总结。任何异常只返错，不抛给调用方。"""
    db = SessionLocal()

    def _fail(msg: str) -> dict:
        """失败统一走这里：原因落库 + 次数 +1。以前只有异常才留痕，
        像「没产出」「没密钥」这种提前返回不留痕，后台补齐会每 60 秒白跑一次。"""
        try:
            db.rollback()
            db.query(Task).filter(Task.id == task_id).update(
                {Task.summary_error: msg[:500],
                 Task.summary_tries: func.coalesce(Task.summary_tries, 0) + 1},
                synchronize_session=False)
            db.commit()
            log_message(db, "总结失败", f"任务 {task_id} 的一页纸总结生成失败：{msg}", None, task_id)
            db.commit()
        except Exception:
            pass
        return {"ok": False, "error": msg}

    try:
        task = db.query(Task).filter(Task.id == task_id).first()
        if not task:
            return {"ok": False, "error": "任务不存在"}
        subs = _subtask_sequence(db, task_id)
        rows = [(x.title, x.result) for x in subs if (x.result or "").strip()]
        if not rows and (task.result or "").strip():
            # v3.27：讨论模式定稿的任务没有子任务，产出就写在 task.result 里。
            # 以前这里只看子任务，于是讨论跑完的任务永远生成不出总结（卡片空白）。
            rows = [("平台定稿（讨论模式）", task.result)]
        if not rows:
            return _fail("这个任务还没有任何产出，没法总结")
        actual, _ = ai_engine.pick("glm")
        if not actual:
            return _fail("没有可用的 AI 引擎（未配置密钥）")
        # v3.38：总结以前写死 glm，glm 一 429 总结就红。现在换下一家已配密钥的接着写。
        text, usage = "", {}
        _cands = [actual] + ai_engine.fallback_candidates(actual)
        for _i, cand in enumerate(_cands):
            usage = {}
            try:
                text = await ai_engine.chat(cand, _summary_prompt(task, rows), usage_out=usage)
                actual = cand
                break
            except Exception as e:
                _switch = (isinstance(e, ai_engine.AIError)
                           and (e.status in ai_engine.RETRY_STATUS or e.status in (0, 408)))
                if _switch and _i < len(_cands) - 1:
                    continue
                raise
        text = (text or "").strip()
        if not text:
            return _fail("AI 返回了空内容")
        record_usage(db, task_id=task_id, user_id=task.created_by, engine=actual,
                     step="总结", usage=usage)
        bump_engine_stat(db, actual, True, tokens=int((usage or {}).get("total_tokens") or 0),
                         quality=quality_of_text(text, True))
        db.query(Task).filter(Task.id == task_id).update(
            {Task.summary: text[:4000], Task.summary_at: datetime.now(),
             Task.summary_error: None, Task.summary_tries: 0},
            synchronize_session=False)
        db.commit()
        return {"ok": True, "engine": actual, "chars": len(text)}
    except Exception as e:
        msg = (str(e) if isinstance(e, ai_engine.AIError) else f"{type(e).__name__}: {e}")[:300]
        print(f"⚠️  写总结失败（task={task_id}）：{msg}", file=sys.stderr)
        return _fail(msg)
    finally:
        db.close()


# --------------------------------------------------------------------------- v3.16 AI 员工工作台
def staff_snapshot(db: Session) -> dict:
    """谁在干什么：按岗位汇总今天的产出、正在做的事、最近一次结果。"""
    start = _bj_day_start_utc()
    agents = db.query(Agent).order_by(Agent.id).all()
    subs = db.query(SubTask).all()
    def _t(x):
        return x.started_at or x.created_at
    today = [x for x in subs if _t(x) and _t(x) >= start]
    tasks = {t.id: t for t in db.query(Task).all()}
    rows = []
    for a in agents:
        mine = [x for x in today if x.assigned_to == a.id]
        done = [x for x in mine if x.status == "completed"]
        failed = [x for x in mine if x.status == "failed"]
        doing = [x for x in subs if x.assigned_to == a.id and x.status == "in_progress"]
        durs = [int((x.completed_at - x.started_at).total_seconds())
                for x in done if x.started_at and x.completed_at]
        last = None
        if done:
            last = max(done, key=lambda x: x.completed_at or datetime.min)
        rows.append({
            "id": a.id, "name": a.name, "role": a.role,
            "engine": ai_engine.SPECS.get(a.provider or "", {}).get("display", a.provider or "未指定"),
            "doing": ({"subtask": doing[0].title,
                       "task": (tasks.get(doing[0].task_id).title if tasks.get(doing[0].task_id) else "?"),
                       "since": doing[0].started_at.strftime("%H:%M") if doing[0].started_at else ""}
                      if doing else None),
            "today_done": len(done), "today_failed": len(failed),
            "avg_seconds": (sum(durs) // len(durs)) if durs else 0,
            "last": ({"at": last.completed_at.strftime("%m-%d %H:%M") if last.completed_at else "",
                      "task": (tasks.get(last.task_id).title if tasks.get(last.task_id) else "?"),
                      "text": (last.result or "")[:160]} if last else None),
        })
    stuck = []
    for t in db.query(Task).filter(Task.status != "completed").all():
        mine = [x for x in subs if x.task_id == t.id]
        if not mine:
            stuck.append({"id": t.id, "title": t.title, "why": "已派发但没有子任务" if t.status == "dispatched" else "还没派发",
                          "circuit": bool(t.circuit_open_at)})
            continue
        open_steps = [x for x in mine if x.status != "completed"]
        if open_steps:
            nxt = open_steps[0]
            stuck.append({"id": t.id, "title": t.title,
                          "why": f"卡在「{nxt.title}」（{SUBTASK_STATUS_TEXT.get(nxt.status, nxt.status)}）",
                          "circuit": bool(t.circuit_open_at)})
    tok = db.query(func.sum(TokenUsage.total_tokens)).filter(TokenUsage.created_at >= start).scalar() or 0
    runs = db.query(TokenUsage).filter(TokenUsage.created_at >= start).count()
    return {
        "asof": now_bj().strftime("%Y-%m-%d %H:%M"),
        "today": {"done": sum(r["today_done"] for r in rows), "failed": sum(r["today_failed"] for r in rows),
                  "calls": runs, "tokens": int(tok), "doing": sum(1 for r in rows if r["doing"])},
        "agents": rows,
        "stuck": stuck,
    }


@app.get("/api/staff")
async def api_staff(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return JSONResponse({"error": "请先登录"}, status_code=401)
    return JSONResponse(staff_snapshot(db))


@app.get("/staff", response_class=HTMLResponse)
async def staff_page(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    d = staff_snapshot(db)
    t = d["today"]
    cards = (
        f'<div class="card"><h3>今日概况</h3><p class="muted">统计口径：北京时间 {d["asof"]} 为准的当天 0 点起</p>'
        f'<table><tr><th>正在处理</th><th>今天完成</th><th>今天失败</th><th>AI 调用</th><th>消耗 token</th></tr>'
        f'<tr><td><b>{t["doing"]}</b> 个岗位</td><td><b>{t["done"]}</b> 步</td><td><b>{t["failed"]}</b> 步</td>'
        f'<td>{t["calls"]} 次</td><td>{t["tokens"]}</td></tr></table></div>'
    )
    rows = ""
    for r in d["agents"]:
        if r["doing"]:
            st = (f'<span class="badge" style="background:#3498db">正在做</span> {esc(r["doing"]["subtask"])}'
                  f'<br><span class="muted">属于任务「{esc(r["doing"]["task"])}」，{esc(r["doing"]["since"])} 开始</span>')
        else:
            st = '<span class="badge" style="background:#95a5a6">空闲</span>'
        last = (f'<span class="muted">{esc(r["last"]["at"])} · 任务「{esc(r["last"]["task"])}」</span><br>'
                f'<span style="font-size:13px">{esc(r["last"]["text"])}…</span>') if r["last"] else '<span class="muted">今天还没有产出</span>'
        avg = f'{r["avg_seconds"]} 秒' if r["avg_seconds"] else "-"
        rows += (f'<div class="card"><h3>{esc(r["name"])} <span class="muted" style="font-size:13px">'
                 f'· {esc(r["engine"])}</span></h3>'
                 f'<p>{st}</p>'
                 f'<p class="muted">今天完成 {r["today_done"]} 步 · 失败 {r["today_failed"]} 步 · 平均耗时 {avg}</p>'
                 f'<p>{last}</p></div>')
    if not d["agents"]:
        rows = '<div class="empty">还没有 AI 员工</div>'
    stuck = ""
    if d["stuck"]:
        items = "".join(
            f'<li><a href="/tasks/{s["id"]}">{esc(s["title"])}</a> —— {esc(s["why"])}'
            f'{"　<span class=\"badge\" style=\"background:#e74c3c\">已熔断</span>" if s["circuit"] else ""}</li>'
            for s in d["stuck"])
        stuck = f'<div class="card"><h3>卡住的任务（{len(d["stuck"])}）</h3><ul>{items}</ul></div>'
    body = (f'<h2>工作台 · AI 员工在干什么</h2>'
            f'<p class="muted">这里看谁在做哪一步、今天出了多少活、哪里卡住了。数据每 10 秒自动刷新。</p>'
            f'{cards}{stuck}<h2>五个岗位</h2>{rows}')
    body += """<script>
(function(){
  var KEY='scroll:'+location.pathname;
  var y=sessionStorage.getItem(KEY);
  if(y!==null){window.scrollTo(0, parseInt(y,10));}
  window.addEventListener('scroll', function(){sessionStorage.setItem(KEY, String(window.scrollY));},{passive:true});
  setTimeout(function(){
    if(document.visibilityState==='visible') location.reload();
    else setTimeout(arguments.callee, 10000);
  }, 10000);
})();
</script>"""
    return render("工作台", body, user, active="/staff")


# --------------------------------------------------------------------------- 只读分享（v3.23）
# 产出太长，在手机上滑着看不方便，也没法整段复制出来给别人/给助手。
# 这里开一个带随机令牌的只读页：不登录可看，随时可撤销，只有这一个任务的内容。
SHARE_STATUS_TEXT = {"completed": "已完成", "failed": "失败", "in_progress": "进行中", "pending": "待处理"}


def _share_page_html(task, subs) -> str:
    stamp = task.completed_at.strftime("%Y-%m-%d %H:%M") if task.completed_at else ""
    blocks = []
    if task.summary:
        blocks.append('<h2>一页纸总结</h2><div class="blk final">' + esc(task.summary) + '</div>')
    if task.result:
        blocks.append(
            '<h2>任务最终产出' + (f'（{stamp} 汇总）' if stamp else '') + '</h2>'
            '<div class="blk final">' + esc(task.result) + '</div>'
        )
    for i, s in enumerate(subs, 1):
        body = (s.result or "").strip()
        if not body and not s.error_message:
            continue
        st = SHARE_STATUS_TEXT.get(s.status, s.status or "")
        head = f'<h3>{i}. {esc(s.title)}<span class="tag">{esc(st)}</span></h3>'
        inner = '<div class="blk">' + esc(body) + '</div>' if body else ''
        if s.error_message:
            inner += '<div class="blk err">失败原因：' + esc(s.error_message) + '</div>'
        blocks.append(head + inner)
    content = "\n".join(blocks) or '<p class="muted">这个任务暂时还没有产出。</p>'
    return f"""<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex,nofollow">
<meta name="color-scheme" content="only light">
<title>{esc(task.title)} · 只读产出</title>
<style>
body{{margin:0;padding:16px;background:#f6f7f9;color:#222;
font:16px/1.8 -apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif}}
.wrap{{max-width:820px;margin:0 auto}}
h1{{font-size:20px;margin:0 0 6px}}
h2{{font-size:17px;margin:22px 0 10px;color:#1a6b45;border-left:4px solid #27ae60;padding-left:8px}}
h3{{font-size:16px;margin:20px 0 8px;color:#2c3e50}}
.blk{{background:#fff;border:1px solid #e3e6ea;border-radius:10px;padding:14px;
white-space:pre-wrap;word-break:break-word}}
.blk.final{{border-color:#b7ddc7;background:#f7fbf8}}
.blk.err{{border-color:#f0a8a2;background:#fdecea;color:#a3281c;margin-top:8px}}
.tag{{font-size:12px;font-weight:400;color:#666;border:1px solid #ddd;border-radius:10px;
padding:1px 8px;margin-left:8px;vertical-align:2px}}
.muted{{color:#888}}
.bar{{display:flex;gap:10px;align-items:center;margin:10px 0 4px}}
button{{background:#27ae60;color:#fff;border:0;border-radius:8px;padding:9px 16px;font-size:15px}}
</style></head><body><div class="wrap">
<h1>{esc(task.title)}</h1>
<div class="muted">只读页面 · 合计 {len(subs)} 步 · 删链接即失效</div>
<div class="bar"><button onclick="cp(this)">📋 复制全文</button>
<span class="muted" id="hint"></span></div>
<div id="doc">{content}</div>
</div>
<script>
async function cp(btn){{
  var t=document.getElementById('doc').innerText;
  try{{ await navigator.clipboard.writeText(t); btn.textContent='✅ 已复制'; }}
  catch(e){{
    var r=document.createRange(); r.selectNodeContents(document.getElementById('doc'));
    var sel=window.getSelection(); sel.removeAllRanges(); sel.addRange(r);
    document.getElementById('hint').textContent='已选中，长按选「复制」';
  }}
  setTimeout(function(){{ btn.textContent='📋 复制全文'; }}, 2500);
}}
</script></body></html>"""


@app.post("/tasks/{task_id}/summarize")
async def task_summarize(task_id: int, request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return JSONResponse({"detail": "请先登录"}, status_code=401)
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    if not can_access(user, task):
        raise HTTPException(status_code=403, detail="无权操作该任务")
    return await write_task_summary(task_id)


@app.post("/tasks/{task_id}/share")
def task_share(task_id: int, request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return JSONResponse({"detail": "请先登录"}, status_code=401)
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    if not can_access(user, task):
        raise HTTPException(status_code=403, detail="无权操作该任务")
    if not task.share_token:
        task.share_token = secrets.token_urlsafe(16)
        db.commit()
        audit(db, user, "分享", "share", task.id, f"生成只读链接：{task.title}", request)
    return {"ok": True, "url": f"/share/{task.share_token}"}


@app.post("/tasks/{task_id}/share-revoke")
def task_share_revoke(task_id: int, request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return JSONResponse({"detail": "请先登录"}, status_code=401)
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    if not can_access(user, task):
        raise HTTPException(status_code=403, detail="无权操作该任务")
    task.share_token = None
    db.commit()
    audit(db, user, "分享", "share", task.id, f"撤销只读链接：{task.title}", request)
    return {"ok": True}


@app.get("/share/{token}", response_class=HTMLResponse)
def share_view(token: str, db: Session = Depends(get_db)):
    task = db.query(Task).filter(Task.share_token == token).first() if token else None
    if not task:
        return HTMLResponse(
            '<!DOCTYPE html><meta name="viewport" content="width=device-width,initial-scale=1">'
            '<body style="font:16px/1.8 -apple-system,sans-serif;padding:24px;color:#555">'
            '<h3>链接无效或已被撤销</h3><p>请找任务创建者重新生成。</p></body>',
            status_code=404,
        )
    return HTMLResponse(_share_page_html(task, _subtask_sequence(db, task.id)))


@app.post("/tasks/{task_id}/settle")
async def task_settle(task_id: int, request: Request, db: Session = Depends(get_db)):
    """v3.52：手动把已完成的结论沉淀进项目资料（幂等，重复点不会重复建）。"""
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    if not can_access(user, task):
        return RedirectResponse(url="/tasks?err=无权操作该任务", status_code=303)
    if not task.project_id:
        return RedirectResponse(url=f"/tasks/{task_id}?err=这个任务没挂项目，无处沉淀", status_code=303)
    if task.status != "completed":
        return RedirectResponse(url=f"/tasks/{task_id}?err=还没跑完，跑完再沉淀", status_code=303)
    if _settle_task_to_project(db, task):
        log_message(db, "任务沉淀", f"任务「{(task.title or '')[:40]}」已被 {user.username} 手动沉淀到项目资料。",
                    user, task.id)
        audit(db, user, "沉淀任务产出", "project_doc", task.project_id, f"task:{task.id}", request)
        db.commit()
        return RedirectResponse(url=f"/tasks/{task_id}?ok=已沉淀到项目资料", status_code=303)
    return RedirectResponse(url=f"/tasks/{task_id}?err=这条任务还没有结论正文，没有可沉淀的内容", status_code=303)


@app.get("/tasks/{task_id}", response_class=HTMLResponse)
async def task_detail(request: Request, task_id: int, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    if not can_access(user, task):
        return RedirectResponse(url="/tasks?err=无权查看该任务", status_code=303)

    subs = _subtask_sequence(db, task_id)
    finished = sum(1 for s in subs if s.status == "completed")
    pct = int(finished / len(subs) * 100) if subs else 0

    subs_html = ""
    seen_unfinished = False
    for idx, s in enumerate(subs, start=1):
        color = SUBTASK_STATUS_COLOR.get(s.status, "#95a5a6")
        text = SUBTASK_STATUS_TEXT.get(s.status, s.status)
        agent_name = s.agent.name if s.agent else "未分配"
        planned = (s.agent.provider if s.agent and s.agent.provider else "")
        actual = s.provider or planned
        if actual:
            agent_name += " · " + ai_engine.SPECS.get(actual, {}).get("display", actual)
            if planned and s.provider and s.provider != planned:
                agent_name += "（回退，原定 " + ai_engine.SPECS.get(planned, {}).get("display", planned) + "）"
        retry_txt = f'　·　已重试 {s.retry_count} 次' if s.retry_count else ""
        time_txt = ""
        if s.status == "completed" and s.completed_at:
            time_txt = f'　·　完成于 {s.completed_at.strftime("%m-%d %H:%M")}'
        elif s.status == "failed" and s.failed_at:
            time_txt = f'　·　失败于 {s.failed_at.strftime("%m-%d %H:%M")}'

        actions = ""
        if s.status == "pending":
            if seen_unfinished:
                actions = '<p class="muted">⏳ 需等上一步完成才能开始</p>'
            else:
                actions = f'<button class="btn btn-green btn-sm" onclick="act(\'/subtasks/{s.id}/start\')">开始执行</button>'
        elif s.status == "in_progress":
            actions = f"""
            <form method="post" action="/subtasks/{s.id}/complete" style="margin-top:12px">
              <label>填写产出（必填，完成时会存档到子任务 result）</label>
              <textarea name="result" required maxlength="5000" placeholder="结论、清单、代码说明、测试报告…">{esc(s.result or '')}</textarea>
              <button class="btn btn-green btn-sm" style="margin-top:10px" type="submit">标记完成</button>
            </form>
            <form method="post" action="/subtasks/{s.id}/fail" style="margin-top:10px">
              <label>或者：标记失败（原因必填，会记入失败台账）</label>
              <textarea name="error_message" required maxlength="1000" placeholder="例如：缺少上游接口文档 / 权限不足 / 超时…" style="min-height:70px"></textarea>
              <button class="btn btn-red btn-sm" style="margin-top:10px" type="submit">标记失败</button>
            </form>
            """
        elif s.status == "failed":
            actions = (
                f'<button class="btn btn-blue btn-sm" onclick="act(\'/subtasks/{s.id}/start\')">↻ 重试这一步</button>'
                f'<p class="muted">重试会把这步改回「进行中」，重试次数 +1；失败原因保留在上方，历史流水在「消息」里。</p>'
            )
        else:
            actions = ""

        _et = (f'　<span class="badge" style="background:#8e44ad">类型：{esc(s.error_type)}</span>'
               if (s.status == "failed" and s.error_type) else "")
        error_html = (f'<div class="result" style="border-color:#f1b0a8;background:#fdf3f2;color:#a12b20">'
                      f'失败原因：{esc(s.error_message)}{_et}</div>'
                      if (s.status == "failed" and s.error_message) else "")
        _fmt = ('<p class="muted" style="margin-top:6px">⚠ 格式偏简：没编号也没小标题，'
                '拿去用之前可能要自己理一遍。</p>'
                if (s.status == "completed" and s.format_ok == 0) else "")
        # v3.35：长产出加「复制这段」按钮。手机上长按选取 + 每 8 秒刷新，选中内容一半就没了
        _sid = f"copy-sub-{s.id}"
        result_html = ("" if not s.result else
                       f'<div class="result" id="{_sid}">{esc(s.result)}</div>'
                       f'<div style="margin-top:8px">'
                       f'<button class="btn btn-ghost btn-sm" data-copy="{_sid}">📋 复制这段</button>'
                       f'</div>{_fmt}')

        if s.status != "completed":
            seen_unfinished = True

        is_finance = (s.title == "财务审核")
        # v3.39：执行员这一步最容易把「计划」写成「真跑过」。卡片上先把边界说清楚。
        rev_note = ('<p class="muted" style="color:#8e44ad;margin:4px 0 0">🔁 本轮为返工修订：'
                    f'已带上一版 {len(s.prev_result or "")} 字，只按问题清单定点修改。</p>'
                    if (s.prev_result or "").strip() else '')
        exec_note = ('<p class="muted" style="color:#e67e22;margin:4px 0 0">'
                     '⚠️ 平台侧跑不到你本机（Termux / ~/fin）的文件与脚本。这一步的产出是命令清单 + 状态声明；'
                     '除非正文第一行写了「【执行状态：真跑】」，否则里面的输出都不是真实执行结果。'
                     '派发时已把项目资料清单、已登记的本机脚本、近几次真实产出、平台看不到的路径一起交给它，'
                     '正文里引用材料都会写明来源。</p>'
                     if s.title == "任务执行" else '')
        badge_fin = ' <span class="badge" style="background:#f39c12">💰 财务</span>' if is_finance else ''
        left_color = "#f39c12" if is_finance else color
        subs_html += f"""
        <div class="subtask" data-subtask-id="{s.id}" style="border-left-color:{left_color}">
          <div class="row"><h4>{idx}. {esc(s.title)}{badge_fin} <span class="badge" style="background:{color}">{text}</span></h4></div>
          <p class="muted">{esc(s.description or '')}　·　👤 {esc(agent_name)}{retry_txt}{time_txt}</p>
          {rev_note}
          {exec_note}
          {error_html}
          {result_html}
          {actions}
        </div>
        """

    if not subs_html:
        subs_html = '<div class="empty">还没有子任务，点下面「分发给 AI 执行」自动拆成 4 步</div>'

    if task.status == "pending":
        action_block = (
            '<button id="dispatchBtn" class="btn btn-green" style="width:100%" '
            'onclick="act(\'/tasks/' + str(task.id) + '/dispatch\')">🚀 分发给 AI 执行（流水线）</button>'
            '<button class="btn btn-ghost" style="width:100%;margin-top:8px" '
            'onclick="act(\'/tasks/' + str(task.id) + '/discuss\')">💬 开始讨论（各岗位上黑板，平台定稿）</button>'
            '<p class="muted" style="font-size:13px;margin-top:6px">两条路二选一：流水线是 6 步顺次产出；'
            '讨论是多岗位互相挑毛病，最后由平台按规则定稿。同一个任务不能两条都走。</p>'
        )
    elif task.status == "completed":
        action_block = '<div class="flash ok">✅ 任务已完成，子任务产出已汇总到任务结果</div>'
    else:
        failed_n = sum(1 for s in subs if s.status == "failed")
        hint = f'（其中 {failed_n} 步失败，见下方红框）' if failed_n else ""
        blockers = pipeline_blockers(db, task)
        if blockers:
            action_block = (
                f'<div class="flash" style="background:#fff7e6;border-color:#f5c26b;color:#8a5a00">'
                f'⚠️ 这些引擎还没配密钥：{esc("、".join(blockers))}。子任务已建好，配好环境变量后点下面的按钮补跑。</div>'
                f'<button class="btn btn-green" style="width:100%;margin-top:10px" '
                f'onclick="act(\'/tasks/{task.id}/ai-run\')">▶ 继续 AI 执行</button>'
            )
        elif failed_n or any(s.status != "completed" for s in subs):
            # v3.33：AI 正在自己跑的时候不再给「继续 AI 执行」按钮 —— 以前这句和下面的
            # 「AI 正在执行」会同时出现，用户以为卡住了就再点一次，白白多一轮并发。
            if task.id in PIPELINE_RUNNING or task.id in PIPELINE_WAITING:
                _queue = "（并发已满，正在排队）" if task.id in PIPELINE_WAITING else ""
                action_block = (f'<div class="flash ok">🤖 AI 正在自己跑{_queue}：已完成 {finished}/{len(subs)} 步，'
                                f'页面每 8 秒自动刷新，不用点任何按钮。</div>')
            else:
                action_block = (
                    f'<div class="flash ok">🚀 已派发{hint}。AI 这次没在跑（跑完了或被打断），'
                    f'点下面的按钮可以接着跑，已完成的步骤会跳过。</div>'
                    f'<button class="btn btn-green" style="width:100%;margin-top:10px" '
                    f'onclick="act(\'/tasks/{task.id}/ai-run\')">▶ 继续 AI 执行</button>'
                )
        elif subs:
            action_block = '<div class="flash ok">✅ 全部子任务已完成</div>'
        elif _is_discuss_mode(task):
            action_block = ('<div class="flash ok">💬 这个任务走的是讨论模式：各岗位上黑板 → 争议 → 共识 → 平台定稿。'
                            '讨论本来就没有子任务，0/0 是正常的，进度看下面的讨论黑板；'
                            '跑完会自动定稿并写一页纸总结。</div>')
        else:
            _dn = (task.dispatch_note or "").strip()
            _dn_html = (""
                        if not _dn else
                        '<div class="result" style="font-size:13px;line-height:1.7;margin-top:10px">🩺 派发诊断（平台自己记的）：\n'
                        + esc(_dn) + '</div>')
            action_block = ('<div class="flash err">⚠️ 这个任务状态是「已派发」，但一个子任务都没生成。'
                            '平台每 30 秒会自己补建一次，通常不用你动手；等不到就点下面按钮手动补。</div>'
                            + _dn_html +
                            f'<button class="btn btn-green" style="width:100%;margin-top:10px" '
                            f'onclick="act(\'/tasks/{task.id}/dispatch\')">🚀 重新派发</button>')

    reset_block = ""
    if subs and task.status != "completed":
        reset_block = (
            '<button class="btn btn-ghost btn-sm" onclick="resetTask()">↺ 重置派发（清空子任务）</button>'
        )

    # v3.32：「重建」—— 已完成/跑挂的任务不用删掉重建，平台另建一条同名任务并换一条路跑。
    # 老任务连同它的子任务产出、讨论记录原样保留，方便前后对比。
    rebuild_block = ""
    _rebuild_busy = (task.id in PIPELINE_RUNNING or task.id in PIPELINE_WAITING
                     or any(x.status == "in_progress" for x in subs))
    # 只给「已经跑完/跑挂」的任务显示：待处理的任务本来就有派发和讨论两个入口，不用再多两个按钮
    if task.status in ("completed", "failed") and not _rebuild_busy:
        _keep_tip = '原任务和它的产出原样保留，平台另建一条同名任务并立刻开跑。'
        rebuild_block = (
            f'<form method="post" action="/tasks/{task.id}/rebuild" style="display:inline" '
            f"onsubmit=\"return confirm('{_keep_tip}这次走 6 步流水线，确定？')\">"
            f'<input type="hidden" name="mode" value="pipeline">'
            f'<button class="btn btn-ghost btn-sm">🔁 重建为流水线（6 步）</button></form> '
            f'<form method="post" action="/tasks/{task.id}/rebuild" style="display:inline" '
            f"onsubmit=\"return confirm('{_keep_tip}这次走讨论，确定？')\">"
            f'<input type="hidden" name="mode" value="discussion">'
            f'<button class="btn btn-ghost btn-sm">💬 重建为讨论</button></form>'
        )

    review_html = ""
    if task.review_failed:
        review_html += f"""
        <div class="card" style="border-left:4px solid #c0392b">
          <h3>⛔ 返工 {MAX_REVIEW_ROUNDS} 轮仍未通过验收</h3>
          <p class="muted">六步都跑完了，但检查总结最后仍判不通过 —— 这不是"已经好了"，方案还得改。问题清单在下面。</p>
          <div id="copy-review" class="result" style="border-left:3px solid #c0392b">{esc(task.review_feedback or '')}</div>
          <div style="margin-top:8px"><button class="btn btn-ghost btn-sm" data-copy="copy-review">📋 复制问题清单</button></div>
        </div>
        """
    if task.review_round:
        review_html = f"""
        <div class="card" style="border-left:4px solid #e67e22">
          <h3>🔁 已自动返工 {task.review_round} 轮</h3>
          <p class="muted">检查总结判了不通过，平台把问题清单写回方案、重跑后面几步。最多返工 {MAX_REVIEW_ROUNDS} 轮，再不过就停下等人。</p>
          <div id="copy-review-round" class="result" style="border-left:3px solid #e67e22">{esc(task.review_feedback or '')}</div>
          <div style="margin-top:8px"><button class="btn btn-ghost btn-sm" data-copy="copy-review-round">📋 复制问题清单</button></div>
        </div>
        """

    summary_html = ""
    if task.summary:
        sstamp = task.summary_at.strftime("%m-%d %H:%M") if task.summary_at else ""
        summary_html = f"""
        <div class="card" style="border-left:4px solid #2980b9">
          <h3>📝 一页纸总结{f'（{sstamp} 生成）' if sstamp else ''}</h3>
          <div id="copy-summary" class="doc-text" style="white-space:pre-wrap;line-height:1.9">{_rich(task.summary)}</div>
          <div style="margin-top:12px">
            <button class="btn btn-ghost btn-sm" data-copy="copy-summary">📋 复制总结</button>
            <button class="btn btn-ghost btn-sm" onclick="genSummary()">🔄 重新生成</button>
          </div>
        </div>
        """
    elif task.status == "completed":
        _serr = (task.summary_error or "").strip()
        _serr_html = ""
        if _serr:
            _serr_html = ('<div class="flash err" style="white-space:pre-wrap;margin-bottom:10px">⚠️ 上次生成失败：'
                          + esc(_serr) + '</div>')
        summary_html = (
            '<div class="card" style="border-left:4px solid #95a5a6">'
            '<h3>📝 一页纸总结</h3>'
            + _serr_html +
            '<p class="muted">产出太长不用通读，让平台压成 400 字：结论、关键发现、能直接用的、缺口风险。</p>'
            '<button class="btn btn-green btn-sm" onclick="genSummary()">生成总结</button>'
            '</div>'
        )

    task_result_html = ""
    if task.result:
        stamp = task.completed_at.strftime("%Y-%m-%d %H:%M") if task.completed_at else "-"
        task_result_html = f"""
        <div class="card" style="border-left:4px solid #27ae60">
          <h3>📦 任务最终产出（{stamp} 汇总）</h3>
          <div style="margin-bottom:10px">
            <button class="btn btn-ghost btn-sm" data-copy="copy-result">📋 复制整段产出</button>
            <button class="btn btn-ghost btn-sm" onclick="openShare()">🔗 只读链接（整段复制 / 发给别人）</button>
          </div>
          <div id="copy-result" class="result doc-text" style="border:1px dashed #b7ddc7">{esc(task.result)}</div>
        </div>
        """

    if task.circuit_open_at:
        stamp = task.circuit_open_at.strftime("%m-%d %H:%M")
        streak_now = int(task.fail_streak or 0)
        if streak_now >= TASK_FAIL_STREAK_LIMIT:
            why = (f'连续失败 {streak_now} 次，达阈值 {TASK_FAIL_STREAK_LIMIT}，自动执行已停。查完原因再放行。')
        else:
            why = (f'当时连续失败达阈值 {TASK_FAIL_STREAK_LIMIT} 才停的，之后计数被清零了'
                   f'（旧版本 bug，v3.16 已修）。自动执行仍是停着的，放行后才能继续。')
        action_block = (
            f'<div class="flash" style="background:#fdecea;border-color:#f0a8a2;color:#a3281c">'
            f'⛔ 已熔断（{stamp}）：{why}</div>'
            f'<button class="btn btn-green" style="width:100%;margin-top:10px" '
            f'onclick="act(\'/tasks/{task.id}/circuit-reset\')">🔓 放行（清零失败计数）</button>'
        ) + action_block

    disc_n = db.query(Discussion).filter(Discussion.task_id == task.id).count()
    if disc_n:
        _sc_txt = ""
        if task.disc_score is not None:
            _sc_txt = (f'　<span class="badge" style="background:'
                       f'{"#27ae60" if task.disc_score >= 60 else "#f39c12"}">'
                       f'质量 {task.disc_score} 分</span>')
        action_block += (f'<div style="margin-top:10px"><a class="btn btn-ghost btn-sm" '
                         f'href="/tasks/{task.id}/discuss">💬 查看讨论黑板（{disc_n} 条发言）</a>{_sc_txt}</div>')

    # v3.33：上面「正在自己跑」那条已经说明过进度，这里就别再叠一遍
    _said_running = "AI 正在自己跑" in action_block
    if task.id in PIPELINE_WAITING and not _said_running:
        action_block += (f'<div class="flash" style="background:#eef3ff;border-color:#a9c2f0;color:#26467f">'
                         f'⏳ 已排队：并发上限 {AI_MAX_CONCURRENT_TASKS} 个任务，前面跑完自动开始。</div>')
    elif task.id in PIPELINE_RUNNING and not task.circuit_open_at and not _said_running:
        action_block += (f'<div class="flash" style="background:#eafaf1;border-color:#a8dfc1;color:#1e6b45">'
                         f'🤖 AI 正在执行，页面每 8 秒自动刷新（切到后台就停）。</div>')

    auto_refresh = ""
    running = task.id in PIPELINE_RUNNING or task.id in PIPELINE_WAITING or any(x.status == "in_progress" for x in subs) or (
        task.status == "dispatched" and any(x.status == "pending" for x in subs)
        and not pipeline_blockers(db, task))
    if running:
        # v3.18：整页 reload 在手机上是"一卡一卡"的主因。改成：只在页面可见时刷新、
        # 刷新前记住滚动位置、间隔放到 8 秒，并跳过正在输入的场景。
        auto_refresh = """<script>
(function(){
  var KEY='scroll:'+location.pathname;
  var y=sessionStorage.getItem(KEY);
  if(y!==null){window.scrollTo(0, parseInt(y,10));}
  window.addEventListener('scroll', function(){
    sessionStorage.setItem(KEY, String(window.scrollY));
  }, {passive:true});
  window.__copyHoldUntil = 0;
  function tick(){
    if(document.visibilityState!=='visible'){setTimeout(tick, 4000); return;}
    var el=document.activeElement;
    if(el && (el.tagName==='INPUT'||el.tagName==='TEXTAREA')){setTimeout(tick, 4000); return;}
    // v3.35：正在选字/复制时不许刷新，否则选区被刷掉，刚选好的一半就没了
    var sel=window.getSelection();
    if(sel && String(sel).length>0){setTimeout(tick, 4000); return;}
    if(Date.now() < (window.__copyHoldUntil||0)){setTimeout(tick, 4000); return;}
    location.reload();
  }
  setTimeout(tick, 8000);
})();
</script>"""

    # v3.52：任务页显示沉淀状态；老任务没赶上自动沉淀的，这里一键补
    settle_block = ""
    if task.status == "completed" and task.project_id:
        _sd = (db.query(ProjectDoc).filter(ProjectDoc.project_id == task.project_id,
                                           ProjectDoc.path == "task:%d" % task.id).first())
        if _sd:
            settle_block = (f'<p class="muted" style="margin:8px 0 0">📚 已沉淀到项目资料：'
                            f'<a href="/projects/{task.project_id}">{esc(_sd.title)}</a>'
                            f'（{_sd.size or 0} 字，下个任务会把它当历史结论带上）</p>')
        else:
            settle_block = (f'<form method="post" action="/tasks/{task.id}/settle" style="margin:8px 0 0">'
                            f'<button class="btn btn-ghost btn-sm">📚 沉淀到项目资料</button></form>')
    elif task.status == "completed":
        settle_block = ('<p class="muted" style="margin:8px 0 0">这个任务没挂项目，'
                        '结论不沉淀（只有挂在项目下的任务才会写进项目资料）。</p>')

    body = f"""
    <div class="card">
      <div class="row"><h2>{esc(task.title)}</h2>
        <span class="badge" style="background:{TASK_STATUS_COLOR.get(task.status,'#95a5a6')}">{TASK_STATUS_TEXT.get(task.status, task.status)}</span></div>
      <p class="muted" style="white-space:pre-wrap">{esc(task.description or '')}</p>
      <div class="progress"><i style="width:{pct}%"></i></div>
      <div class="meta"><span>优先级 {'⭐' * (task.priority or 1)}</span><span>子任务 {finished}/{len(subs)}</span>
        <span>失败 {sum(1 for s in subs if s.status == "failed")}</span><span>耗时 {_duration_text(task)}</span>
        <span>{_task_project_chip(db, task)}</span>
        <span>创建 {task.created_at.strftime('%Y-%m-%d %H:%M')}</span></div>
      {settle_block}
      {action_block}
      <div style="margin-top:10px">{reset_block}{rebuild_block}
        <button class="btn btn-red btn-sm" onclick="delTask()">🗑️ 删除任务</button>
      </div>
    </div>
    {review_html}
    {summary_html}
    {task_result_html}
    <h3 style="margin:20px 0 14px;color:#2c3e50">子任务</h3>
    {subs_html}
    <script>
    async function genSummary() {{
      const btn = event.target;
      btn.disabled = true; btn.textContent = '生成中…（十几秒）';
      const r = await fetch('/tasks/' + {task.id} + '/summarize', {{ method: 'POST', credentials: 'same-origin' }});
      const d = await r.json().catch(() => ({{}}));
      if (r.ok && d.ok) {{ location.reload(); }}
      else {{ alert('❌ ' + (d.error || d.detail || r.status)); btn.disabled = false; btn.textContent = '重试'; }}
    }}
    async function openShare() {{
      const r = await fetch('/tasks/' + {task.id} + '/share', {{ method: 'POST', credentials: 'same-origin' }});
      const d = await r.json().catch(() => ({{}}));
      if (r.ok && d.url) {{ location.href = d.url; }}
      else {{ alert('❌ ' + (d.detail || r.status)); }}
    }}
    async function act(url) {{
      const btn = event.target;
      if (btn && btn.disabled) return;
      if (btn) {{ btn.disabled = true; btn.textContent = '处理中...'; }}
      try {{
        const r = await fetch(url, {{ method: 'POST', credentials: 'same-origin' }});
        const d = await r.json().catch(() => ({{}}));
        if (r.ok) {{
          if (d.warning && d.auto_run === false) {{ alert(d.warning); }}
          location.reload();
        }}
        else {{ alert('❌ ' + (d.detail || r.status)); if (btn) {{ btn.disabled = false; btn.textContent = '重试'; }} }}
      }} catch (e) {{
        alert('❌ ' + e.message);
        if (btn) {{ btn.disabled = false; btn.textContent = '重试'; }}
      }}
    }}
    async function delTask() {{
      if (!confirm('删除任务会连同全部子任务、讨论记录和产出一起删除，且不可恢复。确定？')) return;
      const r = await fetch('/tasks/{task.id}/delete', {{ method: 'POST', credentials: 'same-origin' }});
      if (r.ok) window.location.href = '/tasks'; else alert('删除失败');
    }}
    async function resetTask() {{
      if (!confirm('重置会删掉已产生的子任务和已填结果，任务回到「待处理」。确定？')) return;
      const r = await fetch('/tasks/{task.id}/reset', {{ method: 'POST', credentials: 'same-origin' }});
      const d = await r.json().catch(() => ({{}}));
      if (r.ok) location.reload(); else alert('❌ ' + (d.detail || r.status));
    }}
    </script>
    {auto_refresh}
    """
    return render(task.title, body, user, notice_from(request), "/tasks")


# --------------------------------------------------------------------------- AI 流水线（v3.2）
# v3.24（P0-2）：每步给固定小节模板 —— 格式统一了，六步产出才能横向比较、也好摘要
AI_STEP_HINT = {
    "需求分析": ("严格按 5 个小节作答，标题就用：「1. 背景」「2. 目标」「3. 用户场景」「4. 功能清单」「5. 非功能与验收标准」，每节逐条编号。"
               "**第 1 小节之后必须单独给出「验收标准」清单，每条一行、以 `AC-1`、`AC-2` 这样的编号开头**，"
               "每条都要写成能被外部检查的判定句（做什么、看什么结果、在哪看得到），"
               "禁止写「体验良好」「性能达标」这类没法核对的话；后面每一步都会围着这些 AC 编号交作业。"),
    "方案设计": "严格按 5 个小节作答，标题就用：「1. 架构与模块」「2. 技术选型」「3. 数据模型」「4. 接口或页面」「5. 风险与取舍」，逐条编号。",
    "执行处理": ("严格按 3 个小节作答，标题就用：「1. 产出内容」（代码或步骤，要能直接复制）「2. 实现说明」「3. 自测结果」；不要空话。"
               "没拿到真实文件、代码或数据时，不许凭空编："
               "「1. 产出内容」改写成「需要的材料清单」（具体到文件路径、字段名、接口地址），"
               "「2. 实现说明」写清为什么现在写不出可用的代码，"
               "「3. 自测结果」写拿到材料后准备怎么改、怎么验。"
               "严禁编造带 YOUR_XXX 这类占位符的代码，严禁把没见过的函数名当成项目里已经有的。"),
    "任务执行": ("**第一行必须先写执行状态标记，三选一：`【执行状态：真跑】` / `【执行状态：未执行】` / `【执行状态：环境不具备】`。**"
               "平台侧跑不到用户本机（Termux / ~/fin）的文件与脚本时，一律写「环境不具备」，并在第 2 小节原样写"
               "「未执行 · 平台环境无此目录，以下为预期输出格式，非真实结果」，"
               "严禁粘贴看起来像真实输出的 JSON / 日志 / 数字块，严禁把项目背景资料里的旧数字当成这次跑出来的结果。"
               "提示词里会给「项目资料库」「最近几次真实产出」「平台看不到的东西」三段材料："
               "能引用的只能来自这三段，引用时写明是哪一份；这三段里没有的，就是你没有的东西，"
               "不许用常识补齐，更不许把自己写的命令当成执行过的证据。"
               "然后严格按 4 个小节作答，标题就用：「1. 执行步骤」（命令/脚本/工具与参数，要能直接复制）"
               "「2. 执行结果」（真跑就贴真实输出并给取数来源；没跑就写未执行原因）"
               "「3. 遇到的问题与处理」「4. 下一步建议」。"),
    "检查总结": ("严格按 4 个小节作答，标题就用：「1. 逐条核对」（把第一步给出的每条 AC 编号各写一行，格式固定为 "
               "`AC-1：通过 / 不通过 —— 证据：…`，一条都不许漏；没有编号可对时写「AC 缺失」）"
               "「2. 发现的问题」每条单独一行、格式固定为 "
               "`- 归属：第 N 步「步骤名」 ｜ 问题：… ｜ 影响：…`，"
               "N 必须是这次任务的真实步骤序号、步骤名照抄页面上的名字；确实不属于任何一步就写「归属：整体」。"
               "这一步是为了让返工打在正确的地方，不许含糊写「某一步」"
               "「3. 修复建议」「4. 验收结论」（写明通过/不通过）。"
               "如果上游产出是占位符、伪代码，或者明说了缺材料：验收结论直接写「材料不足 · 不具备验收条件」，"
               "在第 2 小节列出到底缺什么材料，不要逐条去挑伪代码的毛病 —— 那只会让返工空转、白烧 token。"),
    "财务审核": "严格按 4 个小节作答，标题就用：「1. 预计成本」（给出量化口径）「2. 预算是否超支」「3. 投入产出比与回本周期」「4. 财务与合规风险」；没数据就用假设并标明。",
}


def _is_discuss_mode(task) -> bool:
    """这个任务走的是讨论（各岗位上黑板、平台定稿）而不是流水线。
    v3.31：讨论任务天然「没有子任务」，以前被判成「已派发但 0 子任务」的半截态，
    页面报错、自愈还会硬给它补 6 个流水线子任务，把正在进行的讨论搅黄。"""
    return (task.mode or "").startswith("discuss")


def _active_agents(db: Session) -> dict:
    return {a.role: a for a in db.query(Agent).filter(Agent.status == "active").all()}


# v3.37：自定义岗位。固定 6 步的先后次序用锚点表示，自定义岗位按 step_after 插进去。
STEP_ANCHORS = {r: (i + 1) * 10 for i, (r, _, _) in enumerate(DISPATCH_PLAN)}


def pipeline_plan(db: Session) -> list:
    """整条流水线的步骤表：(role, 子任务标题, 说明)。
    没有任何自定义岗位时，返回结果与 DISPATCH_PLAN 完全一致 —— 老任务、老测试不受影响。"""
    plan = list(DISPATCH_PLAN)
    base_roles = {r for r, _, _ in DISPATCH_PLAN}
    try:
        customs = (db.query(Agent)
                   .filter(Agent.status == "active", Agent.in_pipeline == 1)
                   .order_by(Agent.id).all())
    except Exception:
        return plan                      # 老库还没迁移好时退回固定 6 步，不报错
    for a in customs:
        role = (a.role or "").strip()
        if not role or role in base_roles:
            continue
        title = (a.step_title or a.name or role).strip()[:40]
        desc = (a.capability_profile or "按该岗位职责完成本步骤").strip()[:200]
        anchor = STEP_ANCHORS.get((a.step_after or "").strip(), STEP_ANCHORS["tester"])
        pos = len(plan)
        for i, (r, _, _) in enumerate(plan):
            if STEP_ANCHORS.get(r, 999) > anchor:
                pos = i
                break
        plan.insert(pos, (role, title, desc))
    return plan


def _pipeline_roles(db: Session) -> list:
    return [r for r, _, _ in pipeline_plan(db)]


def _note(task: Task, text: str):
    """把派发/自愈的关键节点写在任务上，页面直接显示 —— 出问题不用靠猜。"""
    stamp = now_bj().strftime("%m-%d %H:%M:%S")
    line = f"[{stamp}] {text}"
    task.dispatch_note = (((task.dispatch_note or "") + "\n" + line).strip())[-1500:]


def _build_subtasks(db: Session, task: Task, agents: dict) -> int:
    """按流水线计划给任务补齐子任务（已存在的标题跳过）。只 flush，提交时机由调用方定。"""
    created = 0
    for role, sub_title, sub_desc in pipeline_plan(db):
        if role not in agents:
            continue                      # 自定义岗位被停用时跳过这一步，不报错
        exists = (db.query(SubTask)
                  .filter(SubTask.task_id == task.id, SubTask.title == sub_title).first())
        if exists:
            continue
        db.add(SubTask(task_id=task.id, title=sub_title, description=sub_desc,
                       assigned_to=agents[role].id, status="pending"))
        created += 1
    db.flush()
    return created


def heal_half_dispatched(db: Session) -> list:
    """v3.30：不再只是「退回待处理」，而是直接把子任务补出来。
    半截态（已派发 + 0 子任务）以前要用户自己点「重新派发」，现在 30 秒内自己长好并开跑。
    返回补建成功的任务 id，调用方据此启动流水线。"""
    fixed_ids = []
    tasks = db.query(Task).filter(Task.status == "dispatched").all()
    if not tasks:
        return fixed_ids
    agents = _active_agents(db)
    missing = [r for r, _, _ in pipeline_plan(db) if r not in agents]
    for t in tasks:
        if _is_discuss_mode(t):
            continue                     # 讨论任务本来就没有子任务，不算半截
        if db.query(SubTask).filter(SubTask.task_id == t.id).count():
            continue
        if missing:
            db.query(Task).filter(Task.id == t.id).update({Task.status: "pending"}, synchronize_session=False)
            _note(t, f"自愈：岗位不全（缺 {', '.join(missing)}），退回待处理")
            db.commit()
            continue
        try:
            n = _build_subtasks(db, t, agents)
            _note(t, f"自愈：发现「已派发但 0 子任务」，自动补建 {n} 个子任务并开跑")
            db.commit()
            log_message(db, "自愈补建",
                        f"任务「{t.title}」是「已派发但一个子任务都没有」的半截状态，平台已自动补建 {n} 个子任务并开始执行。",
                        None, t.id)
            db.commit()
            fixed_ids.append(t.id)
        except Exception as e:
            db.rollback()
            print(f"⚠️  自愈补建失败（task={t.id}）：{type(e).__name__}: {e}", file=sys.stderr)
    if fixed_ids:
        print(f"🔧 自愈：补建并开跑 {len(fixed_ids)} 个半截任务")
    return fixed_ids


def _heal_once() -> list:
    db = SessionLocal()
    try:
        return heal_half_dispatched(db)
    except Exception as e:
        print(f"⚠️  自愈任务失败：{e}", file=sys.stderr)
        return []
    finally:
        db.close()


def pipeline_targets(db: Session, task: Task):
    """返回 [(subtask, agent, provider_key)]，顺序即执行顺序。"""
    out = []
    for sub in _subtask_sequence(db, task.id):
        agent = db.query(Agent).filter(Agent.id == sub.assigned_to).first() if sub.assigned_to else None
        provider = (agent.provider if agent and agent.provider else None) or "deepseek"
        out.append((sub, agent, provider))
    return out


def pipeline_blockers(db: Session, task: Task):
    """只有"一家都没配"才算拦；配置不全交由回退处理，并在流水里说明换成了谁。"""
    pending = [x for x in _subtask_sequence(db, task.id) if x.status != "completed"]
    if not pending:
        return []
    if ai_engine.any_configured():
        return []
    return [f"全部 {len(ai_engine.SPECS)} 家 AI 引擎都未配置（任配一家即可，如 KIMI_API_KEY / DOUBAO_API_KEY / DEEPSEEK_API_KEY）"]


def _user(db: Session, user_id):
    """取操作人用于写流水；账号被删也不影响执行（None 即可）。"""
    return db.query(User).filter(User.id == user_id).first() if user_id else None


async def run_ai_pipeline(task_id: int):
    """
    后台按顺序真实调用 AI（v3.2.1 重写版）。

    三条硬约束：
    1. 短事务 + 按主键 UPDATE，不长期持有 ORM 对象 —— 任务被重置/删除时不会 StaleDataError；
    2. 整段 try/except 兜底 —— 后台任何异常只写日志，绝不把 500 抛回派发请求；
    3. 引擎回退必须留痕 —— 原定引擎没配密钥时按 FALLBACK_ORDER 换人，并写进 subtasks.provider 与消息流水，
       页面上显示为「Kimi（回退，原定 DeepSeek）」，不许冒充。
    """
    PIPELINE_WAITING.add(task_id)
    sem = pipeline_semaphore()
    async with sem:                      # 并发上限：超出就排队，不拒绝也不丢
        PIPELINE_WAITING.discard(task_id)
        PIPELINE_RUNNING.add(task_id)
        failed = False
        try:
            await _run_pipeline_body(task_id)
        except Exception as e:
            failed = True
            print(f"⚠️  流水线异常（task={task_id}）：{type(e).__name__}: {e}", file=sys.stderr)
        finally:
            # 无论成功、失败还是取消都要摘掉标记，否则任务会永远卡在"执行中"、也无法补跑
            PIPELINE_RUNNING.discard(task_id)
        if not failed:
            await _maybe_write_summary(task_id)


async def _run_pipeline_body(task_id: int):
    db = SessionLocal()
    try:
        task = db.query(Task).filter(Task.id == task_id).first()
        if not task:
            return
        if task.circuit_open_at:
            log_message(db, "熔断拦截",
                        f"任务「{task.title}」处于熔断状态，本次不自动执行；在任务页点「放行」后可继续。",
                        _user(db, task.created_by), task_id)
            db.commit()
            return
        creator_id, task_title, task_desc = task.created_by, task.title, task.description
        project_ctx = _project_context(db, task)      # v3.8：把所属项目（默认主项目）的背景注入每一步提示
        review_round = 0
        while True:
            _t0 = db.query(Task).filter(Task.id == task_id).first()
            review_ctx = (_t0.review_feedback or "") if (_t0 and _t0.review_round) else ""
            order = [(x.id, x.title) for x in _subtask_sequence(db, task_id)]
            prev = []
            _redo_to, _redo_issues, _unpassed = None, "", ""
            for sub_id, sub_title in order:
                cur = db.query(SubTask).filter(SubTask.id == sub_id).first()
                if cur is None:                       # 已被重置/删除
                    return
                if cur.status == "completed":
                    prev.append((sub_title, cur.result or ""))
                    continue
                agent = db.query(Agent).filter(Agent.id == cur.assigned_to).first() if cur.assigned_to else None
                _prof = (db.query(AgentProfile).filter(AgentProfile.agent_id == agent.id).first()
                         if agent else None)
                # v3.41：岗位没手工绑引擎时，用画像算出来的主选；候选链 = 主选 → 档案里的备选 → 其余已配
                planned = ((agent.provider if agent and agent.provider else None)
                           or (_prof.primary_engine if _prof and _prof.primary_engine else None)
                           or "deepseek")
                actual, fellback = ai_engine.pick(planned)
                if not actual:
                    msg = "所有引擎都未配置密钥，无法执行"
                    db.query(SubTask).filter(SubTask.id == sub_id).update(
                        {SubTask.status: "failed", SubTask.failed_at: datetime.now(),
                         SubTask.error_message: msg, SubTask.error_type: classify_error(msg)},
                        synchronize_session=False)
                    log_message(db, "AI 失败", f"「{sub_title}」{msg}", _user(db, creator_id), task_id, sub_id)
                    db.commit()
                    bump_fail_streak(db, task_id, msg)
                    return
                display = ai_engine.SPECS.get(actual, {}).get("display", actual)
                planned_display = ai_engine.SPECS.get(planned, {}).get("display", planned)
                _extra = ("" if sub_title in AI_STEP_HINT
                          else ((agent.capability_profile or "") if agent else ""))
                _materials, _mstat = "", {"docs": 0, "history": 0, "knowledge": 0, "scripts": 0}
                if sub_title in ("任务执行", "执行处理"):
                    _materials, _mstat = _real_materials(db, task, sub_title)
                    _sc = _mstat.get("scripts", 0)
                    log_message(db, "材料带入",
                                f"「{sub_title}」已带入真实材料：项目资料 {_mstat['docs']} 份、"
                                f"本机脚本 {_sc} 份、历史产出 {_mstat['history']} 条、"
                                f"项目经验 {_mstat['knowledge']} 条；"
                                f"同时列明 {len(BLIND_SPOTS)} 处平台看不到的路径。",
                                _user(db, creator_id), task_id, sub_id)
                    db.commit()
                _revision = (cur.prev_result or "").strip()
                if _revision:
                    log_message(db, "返工修订",
                                f"「{sub_title}」带上一版正文 {len(_revision)} 字重跑，按问题清单定点修改。",
                                _user(db, creator_id), task_id, sub_id)
                    db.commit()
                _prompt = _ai_prompt_raw(task_title, task_desc, sub_title, prev,
                                         project_ctx, review_ctx, _extra, _materials, _revision)

                # v3.38：这一家被限流/5xx/超时，就换下一家已配密钥的引擎接着试，
                # 不再一次 429 就把整条流水线判死。换过谁、为什么换，全部写进流水与子任务卡片。
                candidates = [actual]
                _conf = set(ai_engine.any_configured())
                for _b in [(_jload(_prof.backup_engines, []) if _prof else [])
                           + ai_engine.fallback_candidates(actual)]:
                    for _e in _b:
                        if isinstance(_e, str) and _e in _conf and _e not in candidates:
                            candidates.append(_e)
                text, usage, _err = None, {}, ""
                for ci, cand in enumerate(candidates):
                    cdisp = ai_engine.SPECS.get(cand, {}).get("display", cand)
                    if ci == 0:
                        tip = f"（原定 {planned_display} 未配密钥，按回退顺序改用 {cdisp}）" if fellback else ""
                        log_message(db, "AI 呼叫", f"「{sub_title}」交给 {cdisp} 执行{tip}。",
                                    _user(db, creator_id), task_id, sub_id)
                    else:
                        log_message(db, "AI 回退",
                                    f"「{sub_title}」{ai_engine.SPECS.get(candidates[ci-1], {}).get('display', candidates[ci-1])}"
                                    f"不可用（{_err[:120]}），自动改用 {cdisp} 重试。",
                                    _user(db, creator_id), task_id, sub_id)
                    db.query(SubTask).filter(SubTask.id == sub_id).update(
                        {SubTask.status: "in_progress", SubTask.started_at: datetime.now(),
                         SubTask.provider: cand}, synchronize_session=False)
                    db.commit()
                    _t_try = datetime.now()
                    try:
                        usage = {}
                        text = await ai_engine.chat(cand, _prompt, usage_out=usage)
                        actual, display = cand, cdisp
                        bump_engine_stat(db, cand, True,
                                         seconds=(datetime.now() - _t_try).total_seconds(),
                                         tokens=int((usage or {}).get("total_tokens") or 0),
                                         quality=quality_of_text(text, check_output_format(text)))
                        tip = ("" if ci == 0 else f"（前一家不可用，已自动改用 {cdisp} 完成）")
                        record_usage(db, task_id=task_id, user_id=creator_id, engine=cand, step=sub_title,
                                     usage=usage, cap=FINANCE_MAX_TOKENS if sub_title == "财务审核" else 0)
                        break
                    except Exception as e:
                        _err = (str(e) if isinstance(e, ai_engine.AIError)
                                else f"{type(e).__name__}: {e}")[:1000]
                        bump_engine_stat(db, cand, False,
                                         seconds=(datetime.now() - _t_try).total_seconds(),
                                         error_type=classify_error(_err))
                        _switch = (isinstance(e, ai_engine.AIError)
                                   and (e.status in ai_engine.RETRY_STATUS or e.status in (0, 408)))
                        if _switch and ci < len(candidates) - 1:
                            continue                      # 换下一家
                        msg = _err
                        db.query(SubTask).filter(SubTask.id == sub_id).update(
                            {SubTask.status: "failed", SubTask.failed_at: datetime.now(),
                             SubTask.error_message: msg, SubTask.error_type: classify_error(msg)},
                            synchronize_session=False)
                        log_message(db, "AI 失败", f"「{sub_title}」调用 {cdisp} 失败：{msg}",
                                    _user(db, creator_id), task_id, sub_id)
                        db.commit()
                        bump_agent_stat(db, agent, False, note=msg[:60])
                        bump_fail_streak(db, task_id, f"「{sub_title}」{msg}")
                        return

                db.query(SubTask).filter(SubTask.id == sub_id).update(
                    {SubTask.status: "completed", SubTask.completed_at: datetime.now(),
                     SubTask.result: text, SubTask.error_message: None,
                     SubTask.format_ok: check_output_format(text)},
                    synchronize_session=False)
                log_message(db, "AI 产出", f"「{sub_title}」由 {display} 完成，产出 {len(text)} 字。{tip}",
                            _user(db, creator_id), task_id, sub_id)
                db.commit()
                bump_agent_stat(db, agent, True,
                                quality=quality_of_text(text, check_output_format(text)),
                                note=(text or "")[:60].replace("\n", " "), engine_used=actual)
                prev.append((sub_title, text))
                if sub_title == "检查总结":
                    # v3.40：先按编号 AC 机械核对（第 1 步给的验收标准逐条对上了没有），
                    # 再走原来的文字判定。缺 AC 只给一次补写机会，第二轮不再卡格式，免得白烧 token。
                    _first = next((r for t, r in prev if t == "需求分析"), "")
                    _ok, _issues, _target = review_check(_first, text,
                                                        strict_first=(review_round == 0))
                    if not _ok:
                        if review_round < MAX_REVIEW_ROUNDS:
                            _redo_to = _target or _review_target(_issues)
                            _redo_issues = _issues
                            break
                        else:
                            _unpassed = _issues      # 返工额度用完还不过，记下来挂红条

            if not _redo_to:
                break
            # 判不通过：把「目标步 → 检查总结」全段置回 pending 重跑。
            # 旧产出清空，但驳回原因留在 review_feedback 里，下一次提示词会带上去。
            review_round += 1
            _seq = _subtask_sequence(db, task_id)
            _idx = next((i for i, x in enumerate(_seq) if x.title == _redo_to), None)
            if _idx is None:
                break
            _kept = 0
            for _x in _seq[_idx:]:
                _upd = {SubTask.status: "pending", SubTask.result: None, SubTask.error_message: None,
                        SubTask.error_type: None, SubTask.format_ok: None,
                        SubTask.started_at: None, SubTask.completed_at: None, SubTask.failed_at: None}
                if (_x.result or "").strip():
                    # v3.43：上一版正文不丢，重跑时按「定点修订」写，不从零重写
                    _upd[SubTask.prev_result] = _x.result
                    _kept += 1
                db.query(SubTask).filter(SubTask.id == _x.id).update(_upd, synchronize_session=False)
            _t1 = db.query(Task).filter(Task.id == task_id).first()
            if _t1:
                _t1.review_round = review_round
                _t1.review_feedback = f"第 {review_round} 轮打回（回到「{_redo_to}」）：{_redo_issues[:1500]}"
            log_message(db, "评审打回",
                        f"第 {review_round} 轮：检查总结判不通过，打回「{_redo_to}」重跑。问题清单已写进下一步提示词。"
                        f"其中 {_kept} 步保留了上一版正文，重跑时按修订写、不从零重写。",
                        _user(db, creator_id), task_id)
            db.commit()

        task = db.query(Task).filter(Task.id == task_id).first()
        if task:
            if _unpassed:
                task.review_failed = 1
                task.review_feedback = f"{task.review_feedback or ''}\n\n返工 {MAX_REVIEW_ROUNDS} 轮仍未通过：{_unpassed[:1200]}".strip()
                log_message(db, "评审未通过",
                            f"返工 {MAX_REVIEW_ROUNDS} 轮后检查总结仍判不通过，问题清单已挂到任务页，等人定夺。",
                            _user(db, creator_id), task_id)
                db.commit()
            _maybe_complete_task(db, task, _user(db, creator_id))
            reset_fail_streak(db, task_id)
            # 总结统一挪到 run_ai_pipeline 摘掉运行标记之后再写（见 _maybe_write_summary）
    except Exception as e:
        print(f"⚠️  AI 流水线异常（task={task_id}）：{type(e).__name__}: {e}", file=sys.stderr)
    finally:
        db.close()


# 平台侧看不到的环境：写死在代码里，免得每次靠模型自己猜「我能不能读到」
BLIND_SPOTS = [
    "用户本机 Termux 里的目录（如 ~/fin、/home/user/Doubao/chats/…）及其中的脚本、台账、CSV",
    "用户手机上的 App 内数据（飞书表、支付宝、券商软件等）",
    "平台容器里的文件（/app/…）与线上数据库内容、Railway 环境变量的值",
]


def _real_materials(db: Session, task, sub_title: str, limit: int = 3):
    """v3.42：把「平台里到底有什么能引用的真东西」摊给这一步的 AI，并明说哪些它看不见。
    返回 (提示词段落, 统计 dict)。没有材料时也照样返回一段 —— 「没材料」本身就是要它知道的实话。"""
    parts, stat = [], {"docs": 0, "history": 0, "knowledge": 0, "scripts": 0}
    p = _project_of_task(db, task)
    if p:
        docs = (db.query(ProjectDoc).filter(ProjectDoc.project_id == p.id,
                                            ProjectDoc.category != LOCAL_SCRIPT_CAT,
                                            ProjectDoc.category != TASK_OUT_CAT)
                .order_by(ProjectDoc.created_at.desc()).limit(8).all())
        stat["docs"] = len(docs)
        if docs:
            lines = []
            for d in docs:
                ex = (d.excerpt or "").strip().replace("\n", " ")[:110]
                lines.append(f"- {d.title}（{d.category or '文档'}，{d.ext or ''} {d.size or ''}"
                             f"{'，' + d.path if d.path else ''}）"
                             f"{'：' + ex if ex else '：只有登记信息，没有正文'}")
            parts.append("【项目资料库（平台内，可以直接引用）】\n" + "\n".join(lines))
        else:
            parts.append("【项目资料库】这个项目还没有登记任何文档类资料（不含本机脚本）——"
                         "下面凡涉及具体文件内容的地方，你没有依据，不许自己编；"
                         "本机脚本另有单独一段，只按那一段里有的引用。")

        kn = (db.query(Knowledge).filter(Knowledge.scope == "project",
                                         Knowledge.project_id == p.id)
              .order_by(Knowledge.updated_at.desc()).limit(5).all())
        stat["knowledge"] = len(kn)
        if kn:
            parts.append("【这个项目踩过的坑 / 已知事实】\n" + "\n".join(
                f"- {k.title}（来源 {k.source}）：{(k.content or '')[:140]}" for k in kn))

        # v3.52：任务产出档案单独一段 —— 跑过的结论不许再当「没材料」重新编一遍
        outs = (db.query(ProjectDoc).filter(ProjectDoc.project_id == p.id,
                                           ProjectDoc.category == TASK_OUT_CAT)
                .order_by(ProjectDoc.created_at.desc()).limit(5).all())
        stat["taskouts"] = len(outs)
        if outs:
            lines = []
            for d in outs:
                head = (d.excerpt or "").strip().replace("\n", " ")[:90]
                lines.append(f"- {d.title}（{d.path}）：{head}")
            parts.append("【本项目已沉淀的任务产出（平台自动存档，可以按标题引用结论；"
                         "它们是历史结论，不等于今天的现状）】\n" + "\n".join(lines))

        # v3.46：本机脚本单独一段 —— 这些正文是用户自己贴/传上来的，第 4 步能真引用
        scripts = _local_scripts(db, p.id)[:6]
        stat["scripts"] = len(scripts)
        if scripts:
            blocks = []
            for d in scripts:
                ex = (d.excerpt or "").strip()
                funcs = _script_funcs(ex)
                blocks.append(f"- {d.title}（{d.path or '路径未填'}，{d.size or 0} 字）"
                              + (f"　函数/类：{funcs}" if funcs else "")
                              + f"\n  正文摘录：{ex[:700]}")
            parts.append("【已登记的本机脚本（用户自己贴/传上来的正文，可以引用；"
                         "引用时写清是哪一条、哪个函数，别把它当成你跑过的证据）】\n"
                         + "\n".join(blocks))

    # 同一步骤在本项目（没项目就全局）最近的已完成产出，只取真实存下来的正文
    q = (db.query(SubTask, Task).join(Task, SubTask.task_id == Task.id)
         .filter(SubTask.title == sub_title, SubTask.status == "completed",
                 SubTask.task_id != task.id, SubTask.result != ""))
    if p:
        q = q.filter(Task.project_id == p.id)
    # v3.52（补选项 C）：同一步骤的历史产出可能几十条，只取最近 3 条常常和今天这条任务无关。
    # 先取最近 12 条，按标题关键词重合度排队，重合度全为 0 时退回「最近优先」（原行为不变）。
    pool = q.order_by(SubTask.id.desc()).limit(12).all()
    kw = {w for w in re.findall(r"[\u4e00-\u9fa5A-Za-z0-9]{2,}", (task.title or ""))}
    if len(pool) > limit and kw:
        def _score(pair):
            tk = pair[1]
            hit = len(kw & set(re.findall(r"[\u4e00-\u9fa5A-Za-z0-9]{2,}", (tk.title or ""))))
            return (-hit, -tk.id)
        ranked = sorted(pool, key=_score)
        rows = ranked[:limit] if any(_score(x)[0] for x in pool) else pool[:limit]
    else:
        rows = pool[:limit]
    stat["history"] = len(rows)
    if rows:
        blocks = []
        for st, tk in rows:
            when = (st.completed_at or st.started_at)
            fmt = "格式通过" if st.format_ok else "格式散"
            prov = ai_engine.SPECS.get(st.provider or "", {}).get("display", st.provider or "未知")
            blocks.append(f"- 任务「{tk.title}」{when.strftime('%m-%d %H:%M') if when else ''}　{prov}　{fmt}\n"
                          f"  {(st.result or '').strip()[:260].replace(chr(10), ' / ')}")
        parts.append(f"【最近 {len(rows)} 次「{sub_title}」的真实产出（平台里存着的原文，可作参照，"
                     f"但别当成这次的结果）】\n" + "\n".join(blocks))

    parts.append("【平台看不到、你也没有的东西（这些一律不许写成已经拿到或已经跑过）】\n"
                 + "\n".join(f"- {b}" for b in BLIND_SPOTS)
                 + "\n要用到上面这些而实际没拿到，就在正文里直说「环境不具备 / 未执行」，并写清缺哪一个。"
                 + (f"\n（例外：这个项目已登记 {stat.get('scripts', 0)} 份本机脚本，正文在上面那一段里，"
                    f"这些可以直接引用；没登记过的脚本仍等于你看不到。）"
                    if stat.get("scripts") else
                    "\n（这个项目一份本机脚本都没登记：凡是提到「我调用了某脚本 / 脚本会这样跑」，"
                    "一律算编造——平台读不到你本机的路径。）"))
    return "\n\n".join(parts), stat


def _ai_prompt_raw(task_title: str, task_desc: str, sub_title: str, prev: list,
                   project_ctx: str = "", review_ctx: str = "", hint_extra: str = "",
                   materials: str = "", revision: str = "") -> str:
    ctx = "\n\n".join(f"【{t}】\n{(r or '')[:800]}" for t, r in prev) or "（这是第一步）"
    # v3.37：自定义岗位的步骤没有内置提示词，用该岗位的职责说明当要求
    hint = hint_extra.strip() or AI_STEP_HINT.get(sub_title, "完成本步骤。")
    head = (project_ctx + "\n\n") if project_ctx else ""
    if materials:
        head += materials + "\n\n"
    if review_ctx:
        head += ("【上一轮验收未通过，这一版必须先把下面的问题解决掉，否则还会被打回】\n"
                 f"{review_ctx[:2000]}\n\n")
    if revision:
        head += ("【上一版产出（返工前写的，其中与问题清单无关的部分仍然有效）】\n"
                 f"{revision[:2500]}\n\n"
                 "本次是返工修订，不是从零重写：只改与上面问题清单相关的部分，"
                 "已经成立的段落和数据原样保留，不要为了显得不一样而改措辞。\n\n")
    return (
        head +
        f"任务标题：{task_title}\n"
        f"任务描述：{task_desc or '（无）'}\n\n"
        f"前序产出：\n{ctx}\n\n"
        f"你现在负责第 {len(prev) + 1} 步：{sub_title}。\n"
        f"要求：{hint}\n"
        "只输出正文，不要复述指令，不要客套。中文回答，可用小标题与列表。"
    )


# --------------------------------------------------------------------------- v3.11 token 记账与预算
def _bj_day_start_utc(now: Optional[datetime] = None) -> datetime:
    """北京时间"今天 0 点"。
    v3.26 起库里存的就是北京时间（进程时区已设为 Asia/Shanghai），直接截断即可，不再 ±8 小时。
    旧版本按 UTC 存下的历史记录会比实际早 8 小时，量很小，不回头改数据。"""
    n = now or datetime.now()
    return n.replace(hour=0, minute=0, second=0, microsecond=0)


def _bj_month_start_utc(now: Optional[datetime] = None) -> datetime:
    n = now or datetime.now()
    return n.replace(day=1, hour=0, minute=0, second=0, microsecond=0)


def _bj_month_end_utc(now: Optional[datetime] = None) -> datetime:
    start = _bj_month_start_utc(now)
    y, m = start.year, start.month
    ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
    return datetime(ny, nm, 1)


def month_usage_total(db: Session, when: Optional[datetime] = None) -> int:
    """本月已花 token（按北京时间自然月）。预算按它卡。"""
    start = _bj_month_start_utc(when)
    end = _bj_month_end_utc(when)
    row = (db.query(func.coalesce(func.sum(TokenUsage.total_tokens), 0))
           .filter(TokenUsage.created_at >= start, TokenUsage.created_at < end).scalar())
    return int(row or 0)


def budget_status(db: Session) -> dict:
    used = month_usage_total(db)
    remain = None if not MONTHLY_TOKEN_BUDGET else max(0, MONTHLY_TOKEN_BUDGET - used)
    return {"budget": MONTHLY_TOKEN_BUDGET, "used": used, "remain": remain,
            "blocked": bool(MONTHLY_TOKEN_BUDGET and used >= MONTHLY_TOKEN_BUDGET)}


def budget_block_reason(db: Session) -> str:
    """超预算就返回一句人话，没超返回空串。调用方据此短路，不去发请求。"""
    st = budget_status(db)
    if not st["blocked"]:
        return ""
    return (f"本月 token 已用 {st['used']}，达到月度上限 {st['budget']}（MONTHLY_TOKEN_BUDGET）。"
            "新的 AI 任务已拦下；把上限调高或下月自动恢复。")


def record_usage(db: Session, *, task_id, user_id, engine, step, usage, cap: int = 0) -> int:
    """一次调用记一行。usage 来自 ai_engine.chat(usage_out=...)。
    cap>0 表示该步骤有单步上限（财务），超了照样记账但标出来 —— 账不能因为超限就不记。"""
    total = int((usage or {}).get("total_tokens") or 0)
    if total <= 0 and not usage:
        return 0
    row = TokenUsage(user_id=user_id, task_id=task_id, engine=engine or "", step=step or "",
                     prompt_tokens=int((usage or {}).get("prompt_tokens") or 0),
                     completion_tokens=int((usage or {}).get("completion_tokens") or 0),
                     total_tokens=total, estimated=bool((usage or {}).get("estimated")))
    db.add(row)
    db.commit()
    if cap and total > cap:
        log_message(db, "预算告警",
                    f"「{step}」这一步花了 {total} token，超过单步上限 {cap}（FINANCE_MAX_TOKENS）。已记账，下一步会收紧。",
                    None, task_id)
        db.commit()
    return total


# ---------------------------------------------------------------- v3.41 画像 / 档案 / 匹配
ROLE_KEYWORDS = {
    "product_manager": ["需求", "分析", "文档", "验收", "prd", "目标", "场景"],
    "architect": ["设计", "架构", "方案", "选型", "结构", "分层"],
    "developer": ["代码", "开发", "实现", "修复", "编写", "脚本", "函数"],
    "executor": ["执行", "跑", "工具", "数据", "抓取", "计算", "命令", "部署", "核对文件"],
    "tester": ["测试", "检查", "验收", "核对", "回归", "断言"],
    "finance": ["成本", "预算", "财务", "费用", "投入", "回报", "佣金"],
}
ROLE_WEIGHT = {   # 各岗位看重什么：稳定 > 质量 > 速度（速度只给一点权重，不给它压过前两项）
    "executor": {"success": 0.45, "quality": 0.35, "speed": 0.20},
    "tester": {"success": 0.45, "quality": 0.40, "speed": 0.15},
    "finance": {"success": 0.40, "quality": 0.45, "speed": 0.15},
    "_default": {"success": 0.40, "quality": 0.40, "speed": 0.20},
}


def _jload(txt, default):
    try:
        v = json.loads(txt or "")
        return v if isinstance(v, (list, dict)) else default
    except Exception:
        return default


def _jdump(obj) -> str:
    try:
        return json.dumps(obj, ensure_ascii=False)
    except Exception:
        return ""


def quality_of_text(text: str, format_ok=None) -> float:
    """一步产出的质量代理分：完成且有格式 = 100，完成但格式散 = 80，空 = 0。
    没有人工评分，就不能假装有；这里只用能观察到的事实。"""
    t = (text or "").strip()
    if not t:
        return 0.0
    return 100.0 if (format_ok is None or format_ok) else 80.0


def bump_engine_stat(db: Session, engine: str, ok: bool, seconds: float = 0.0,
                     tokens: int = 0, quality: float | None = None, error_type: str = ""):
    """v3.41：一次调用的结果写进引擎画像（增量均值，不存全量明细）。"""
    if not engine:
        return
    p = db.query(EngineProfile).filter(EngineProfile.engine_name == engine).first()
    if not p:
        p = EngineProfile(engine_name=engine)
        db.add(p)
        db.flush()
    p.total_calls = (p.total_calls or 0) + 1
    if ok:
        n = (p.total_calls or 1) - (p.failed_calls or 0)      # 这是第几次成功
        if seconds:
            p.avg_seconds = ((p.avg_seconds or 0) * (n - 1) + seconds) / n
        if tokens:
            p.avg_tokens = int(((p.avg_tokens or 0) * (n - 1) + tokens) / n)
        if quality is not None:
            p.avg_quality = ((p.avg_quality or 0) * (n - 1) + quality) / n
    else:
        p.failed_calls = (p.failed_calls or 0) + 1
        errs = _jload(p.errors, {})
        k = error_type or "其它"
        errs[k] = int(errs.get(k, 0)) + 1
        p.errors = _jdump(errs)
    p.last_updated = datetime.now()
    db.commit()


def bump_agent_stat(db: Session, agent, ok: bool, quality: float = 0.0, note: str = "",
                    engine_used: str = ""):
    """v3.41：一步跑完（成功或失败）都记到该岗位的档案里。"""
    if agent is None:
        return
    p = db.query(AgentProfile).filter(AgentProfile.agent_id == agent.id).first()
    if not p:
        p = AgentProfile(agent_id=agent.id, role=agent.role or "")
        db.add(p)
        db.flush()
    p.role = agent.role or p.role or ""
    p.total_steps = (p.total_steps or 0) + 1
    if ok:
        n = (p.done_steps or 0) + 1
        p.avg_quality = ((p.avg_quality or 0) * ((p.done_steps or 0)) + quality) / n
        p.done_steps = n
        if note:
            old = _jload(p.recent, [])
            old.insert(0, {"t": now_bj().strftime("%m-%d %H:%M"), "engine": engine_used,
                           "note": note[:120]})
            p.recent = _jdump(old[:3])
    p.last_updated = datetime.now()
    db.commit()


def engine_scores(db: Session) -> list:
    """按「稳定 / 质量 / 速度」给已配密钥的引擎打分。没跑过的引擎按中性 0.55 起算，
    不让它因为「没数据」被永久压死，也不让它盖过有真实数据的老引擎。"""
    configured = set(ai_engine.any_configured())
    out = []
    for name in ai_engine.FALLBACK_ORDER:
        if name not in configured:
            continue
        p = db.query(EngineProfile).filter(EngineProfile.engine_name == name).first()
        calls = (p.total_calls or 0) if p else 0
        fails = (p.failed_calls or 0) if p else 0
        success = ((calls - fails) / calls) if calls else 0.55
        quality = ((p.avg_quality or 0) / 100.0) if (p and p.avg_quality) else 0.55
        secs = (p.avg_seconds or 30.0) if p else 30.0
        speed = 1.0 / (1.0 + secs / 30.0)
        tokens = (p.avg_tokens or 0) if p else 0
        out.append({"engine": name, "calls": calls, "fails": fails, "success": success,
                    "quality": quality, "seconds": secs, "speed": speed, "tokens": tokens,
                    "errors": _jload(p.errors, {}) if p else {}})
    return out


def _score_for_role(row: dict, role: str) -> float:
    w = ROLE_WEIGHT.get(role, ROLE_WEIGHT["_default"])
    return (row["success"] * w["success"] + row["quality"] * w["quality"]
            + row["speed"] * w["speed"]) * 100


def _reason_of(row: dict) -> str:
    bits = []
    if row["calls"]:
        bits.append(f"成功率 {row['success']:.0%}（{row['calls'] - row['fails']}/{row['calls']}）")
        if row["seconds"]:
            bits.append(f"平均 {row['seconds']:.0f} 秒")
        if row["avg_tokens"] if False else row["tokens"]:
            bits.append(f"均耗 {row['tokens']} tokens")
    else:
        bits.append("还没有调用记录，按中性分参与排队")
    return "；".join(bits)


def switch_condition_for(backup: str, primary: str) -> str:
    return f"{ai_engine.SPECS.get(primary, {}).get('display', primary)} 限流(429)/超时/5xx 时自动切换"


def recommend_engines(db: Session, role: str, forced: str = "") -> dict:
    """给一个岗位算出主选 + 至多两个备选，全部带理由。forced=手工绑定，优先级最高。"""
    rows = engine_scores(db)
    if not rows:
        return {"primary": "", "reason": "还没有配置任何引擎", "backups": [], "reasons": {}, "conds": {}}
    for r in rows:
        r["score"] = _score_for_role(r, role)
    rows.sort(key=lambda x: (-x["score"], x["tokens"] or 10 ** 9))
    if forced and any(r["engine"] == forced for r in rows):
        rows.sort(key=lambda x: 0 if x["engine"] == forced else 1)
    primary = rows[0]
    backups = rows[1:3]
    _reason = ("手工绑定；" if forced and forced == primary["engine"] else "") + _reason_of(primary)
    if forced and forced == primary["engine"]:
        _best = max([r for r in rows if r["engine"] != forced], key=lambda x: x["score"], default=None)
        if _best and _best["score"] > primary["score"]:
            # 手工选的不等于数据最优：把差距摊开写，让人自己决定要不要改
            _reason += (f"。注意：按当前数据 {ai_engine.SPECS.get(_best['engine'], {}).get('display', _best['engine'])}"
                        f" 得分更高（{_best['score']:.0f} vs {primary['score']:.0f}），要换可在下方编辑里改引擎")
    return {"primary": primary["engine"],
            "reason": _reason,
            "backups": [b["engine"] for b in backups],
            "reasons": {b["engine"]: _reason_of(b) for b in backups},
            "conds": {b["engine"]: switch_condition_for(b["engine"], primary["engine"]) for b in backups}}


def recompute_profiles(db: Session) -> int:
    """重算所有岗位的主备引擎与理由。每日自动一次，也可以管理员手动点。"""
    n = 0
    for a in db.query(Agent).filter(Agent.status == "active").all():
        rec = recommend_engines(db, a.role or "", forced=(a.provider or ""))
        p = db.query(AgentProfile).filter(AgentProfile.agent_id == a.id).first()
        if not p:
            p = AgentProfile(agent_id=a.id, role=a.role or "")
            db.add(p)
        p.role = a.role or ""
        p.primary_engine = rec["primary"]
        p.primary_reason = rec["reason"]
        p.backup_engines = _jdump(rec["backups"])
        p.backup_reasons = _jdump(rec["reasons"])
        p.switch_conditions = _jdump(rec["conds"])
        p.last_updated = datetime.now()
        n += 1
    db.commit()
    return n


def _extract_keywords(text: str) -> list:
    t = (text or "").lower()
    words = {w for ws in ROLE_KEYWORDS.values() for w in ws}
    return [k for k in words if k.lower() in t]


def role_recommendations(db: Session, text: str, limit: int = 3) -> list:
    """按任务描述推荐岗位：关键词命中占 6 成，历史质量占 4 成（没有历史就按 0.6 中性算）。"""
    kws = _extract_keywords(text)
    out = []
    for a in db.query(Agent).filter(Agent.status == "active").all():
        role = a.role or ""
        words = ROLE_KEYWORDS.get(role, [])
        matched = [k for k in kws if k in words]
        kw_score = (len(matched) / len(words) * 100) if words else 0.0
        p = db.query(AgentProfile).filter(AgentProfile.agent_id == a.id).first()
        hist = ((p.avg_quality if p and p.avg_quality else 60.0)) / 100.0
        score = round(kw_score * 0.6 + hist * 100 * 0.4, 1)
        bits = []
        if matched:
            bits.append("任务含关键词：" + "、".join(matched[:4]))
        if p and p.done_steps:
            bits.append(f"历史质量 {p.avg_quality:.0f} 分（{p.done_steps}/{p.total_steps} 步完成）")
        else:
            bits.append("暂无历史记录")
        eng = (p.primary_engine if p and p.primary_engine else (a.provider or ""))
        out.append({"role": role, "name": a.name, "score": score,
                    "reason": "；".join(bits), "engine": eng})
    out.sort(key=lambda x: -x["score"])
    return out[:limit]


def maybe_recompute_daily(db: Session) -> bool:
    """每天凌晨 3 点后重算一次；同一天只跑一遍。只在例程调度里顺带调用。"""
    if now_bj().hour < 3:
        return False
    marker = os.path.join(tempfile.gettempdir(), "aigos_profile_stamp")   # 放临时目录，别污染仓库
    today = now_bj().strftime("%Y-%m-%d")
    try:
        if open(marker, encoding="utf-8").read().strip() == today:
            return False
    except Exception:
        pass
    try:
        recompute_profiles(db)
        open(marker, "w", encoding="utf-8").write(today)
    except Exception:
        return False
    return True


def bump_fail_streak(db: Session, task_id: int, reason: str = "") -> None:
    """v3.11 熔断：失败一次 +1，达到阈值就开闸，禁止继续自动跑。"""
    t = db.query(Task).filter(Task.id == task_id).first()
    if not t:
        return
    streak = int(t.fail_streak or 0) + 1
    if streak >= TASK_FAIL_STREAK_LIMIT:
        db.query(Task).filter(Task.id == task_id).update(
            {Task.fail_streak: streak, Task.circuit_open_at: datetime.now()},
            synchronize_session=False)
        db.commit()
        log_message(db, "熔断",
                    f"任务「{t.title}」连续失败 {streak} 次（阈值 {TASK_FAIL_STREAK_LIMIT}），已熔断停跑：{reason or '未说明'}。"
                    "处理完问题后在任务页点「放行」再继续。", None, task_id)
        db.commit()
    else:
        db.query(Task).filter(Task.id == task_id).update({Task.fail_streak: streak}, synchronize_session=False)
        db.commit()


def reset_fail_streak(db: Session, task_id: int) -> None:
    db.query(Task).filter(Task.id == task_id).update(
        {Task.fail_streak: 0, Task.circuit_open_at: None}, synchronize_session=False)
    db.commit()


# --------------------------------------------------------------------------- v3.11 共享黑板与讨论协议
DISCUSS_STAGES = ("understand", "debate", "consensus")
DISCUSS_STAGE_HINT = {
    "understand": "用三条以内说清：这件事你要交付什么、你认为的验收口径、你最担心的一个点。不要复述任务原文。",
    "debate": "针对别人已说的内容，只提「我不同意的一点」+「理由」+「如果按我的做法会怎样」。没有异议就明说『无异议』，不要为了说话而说话。",
    "consensus": "给出你这一岗最终认的结论，用「结论」「边界」「交给谁」三段，每段不超过两行。",
}


def _role_display(role: str) -> str:
    names = {"product_manager": "产品经理", "architect": "架构师", "developer": "开发工程师",
             "executor": "执行员", "tester": "测试工程师", "finance": "财务专员",
             "platform": "主持人（平台）"}
    return names.get(role, role)


def _channel_view(db: Session, task_id: int, role: str, limit: int = 10) -> str:
    """岗位频道隔离（Phase 2.4）：我只看得见 public 的发言 + 点名给我的发言，
    别人岗位频道里的细节我看不到。这就是"开发看代码、财务看钱，互不看细节"。"""
    rows = (db.query(Discussion)
            .filter(Discussion.task_id == task_id,
                    or_(Discussion.visibility == "public",
                        Discussion.visibility == f"role:{role}"))
            .order_by(Discussion.id.asc()).all())
    rows = rows[-limit:]
    if not rows:
        return "（黑板还是空的，你是第一个发言）"
    out = []
    for r in rows:
        tag = "" if r.visibility == "public" else "（仅本岗可见）"
        out.append(f"[第{r.round_no}轮·{r.stage}] {_role_display(r.speaker)}{tag}：{(r.content or '')[:600]}")
    return "\n".join(out)


def _discuss_prompt(task, project_ctx: str, role: str, stage: str, round_no: int, board: str) -> str:
    head = (project_ctx + "\n\n") if project_ctx else ""
    return (
        head +
        f"任务标题：{task.title}\n任务描述：{(task.description or '（无）')[:800]}\n\n"
        f"你在这个任务里的岗位：{_role_display(role)}（{role}）。只管本岗该管的事，不要替别的岗位下结论。\n"
        f"现在进行第 {round_no} 轮讨论，阶段：{stage}。\n\n"
        f"你能看到的黑板（别人岗位的私下频道你看不到，这是规矩）：\n{board}\n\n"
        f"本阶段要求：{DISCUSS_STAGE_HINT[stage]}\n"
        "只输出正文，不要复述指令，不要客套。中文回答。"
    )


async def _discuss_once(db_factory, task_id: int, role: str, stage: str, round_no: int,
                        provider_map: dict, project_ctx: str, task_title: str, task_desc: str) -> dict:
    """一次发言。自己开短事务，不长期持有 ORM 对象（与流水线同样的纪律）。"""
    db = db_factory()
    try:
        task = db.query(Task).filter(Task.id == task_id).first()
        if not task:
            return {"role": role, "ok": False, "text": "", "error": "任务已不存在"}
        planned = provider_map.get(role) or "deepseek"
        actual, fellback = ai_engine.pick(planned)
        if not actual:
            return {"role": role, "ok": False, "text": "", "error": "所有引擎都未配置密钥"}
        board = _channel_view(db, task_id, role)
        prompt = _discuss_prompt(task, project_ctx, role, stage, round_no, board)
        usage = {}
        try:
            _cands = [actual] + ai_engine.fallback_candidates(actual)
            for _i, _c in enumerate(_cands):
                try:
                    usage = {}
                    async with call_semaphore():    # 全局在飞请求上限，别一次把免费额度打穿
                        text = await ai_engine.chat(_c, prompt, usage_out=usage)
                    actual = _c
                    break
                except Exception as _e:
                    _sw = (isinstance(_e, ai_engine.AIError)
                           and (_e.status in ai_engine.RETRY_STATUS or _e.status in (0, 408)))
                    if _sw and _i < len(_cands) - 1:
                        continue
                    raise
        except Exception as e:
            msg = (str(e) if isinstance(e, ai_engine.AIError) else f"{type(e).__name__}: {e}")[:500]
            # v3.16 修正：这里原来会把 fail_streak 清成 0。后果是任务已经熔断、计数却被抹掉，
            # 页面显示「连续失败 0 次，达阈值 3」自相矛盾，而且永远再熔不到阈值。
            # 讨论是 5 路并发，单路失败不该影响任务级计数 —— 由讨论收尾处统一判定。
            db.commit()
            return {"role": role, "ok": False, "text": "", "error": msg, "engine": actual}
        cap = FINANCE_MAX_TOKENS if role == "finance" else 0
        record_usage(db, task_id=task_id, user_id=None, engine=actual,
                     step=f"讨论·{stage}·{_role_display(role)}", usage=usage, cap=cap)
        bump_engine_stat(db, actual, True, tokens=int((usage or {}).get("total_tokens") or 0),
                         quality=quality_of_text(text, True))
        return {"role": role, "ok": True, "text": text, "engine": actual, "fellback": fellback,
                "usage": usage}
    finally:
        db.close()


async def run_discussion(task_id: int):
    """v3.11 结构化讨论（Phase 2.3）：轮次制 理解 → 争议 → 共识 → 平台定稿。
    每轮每岗各发一次言，全部落进 discussions 表；定稿由平台按规则合成，不是让 AI 自说自话。"""
    PIPELINE_WAITING.add(task_id)
    sem = pipeline_semaphore()
    async with sem:
        PIPELINE_WAITING.discard(task_id)
        PIPELINE_RUNNING.add(task_id)
        try:
            await _run_discussion_body(task_id)
        except Exception as e:
            print(f"⚠️  讨论异常（task={task_id}）：{type(e).__name__}: {e}", file=sys.stderr)
        finally:
            PIPELINE_RUNNING.discard(task_id)
        # v3.27：定稿也算完成，一页纸总结照样要有
        await _maybe_write_summary(task_id)


async def _run_discussion_body(task_id: int):
    db = SessionLocal()
    try:
        task = db.query(Task).filter(Task.id == task_id).first()
        if not task:
            return
        project = _project_of_task(db, task)
        project_id = project.id if project else None
        project_ctx = _project_context(db, task)
        task_title, task_desc = task.title, task.description

        agents = {a.role: a for a in db.query(Agent).filter(Agent.status == "active").all()}
        _plan = pipeline_plan(db)
        roles = [r for r, _, _ in _plan if r in agents]
        missing = [r for r, _, _ in _plan if r not in agents]
        if missing:
            log_message(db, "讨论中止", f"缺少岗位：{', '.join(missing)}，讨论无法开始。", None, task_id)
            db.commit()
            return
        provider_map = {r: ((agents[r].provider or None) or "deepseek") for r in roles}

        rounds = MAX_DISCUSS_ROUNDS
        aborted = ""
        engines: set = set()
        for round_no in range(1, rounds + 1):
            for stage in DISCUSS_STAGES:
                if stage == "consensus" and round_no < rounds:
                    continue                     # 共识只在最后一轮收口
                reason = budget_block_reason(db)
                if reason:
                    aborted = reason
                    break
                results = await asyncio.gather(*[
                    _discuss_once(SessionLocal, task_id, r, stage, round_no, provider_map,
                                  project_ctx, task_title, task_desc)
                    for r in roles
                ])
                for res in results:
                    if res.get("engine"):
                        engines.add(res["engine"])
                    if res["ok"]:
                        vis = "public" if stage != "debate" else f"role:{res['role']}"
                        db.add(Discussion(project_id=project_id, task_id=task_id, round_no=round_no,
                                          stage=stage, speaker=res["role"],
                                          content=res["text"], visibility=vis))
                        tag = "" if vis == "public" else "（本岗频道）"
                        log_message(db, "讨论", f"[第{round_no}轮·{stage}] {_role_display(res['role'])} 发言 {len(res['text'])} 字{tag}",
                                    None, task_id)
                    else:
                        log_message(db, "讨论失败", f"[第{round_no}轮·{stage}] {_role_display(res['role'])} 未发言：{res.get('error')}",
                                    None, task_id)
                        bump_fail_streak(db, task_id, f"讨论 {stage} 失败：{res.get('error')}")
                db.commit()
                failed = [r for r in results if not r["ok"]]
                if len(failed) == len(results):
                    aborted = "本轮所有岗位都没能发言（多半是密钥/网络），讨论停下等人。"
                    break
            if aborted:
                break

        if aborted:
            log_message(db, "讨论中止", aborted, None, task_id)
            db.commit()
            return

        verdict = platform_verdict(db, task_id)
        db.add(Discussion(project_id=project_id, task_id=task_id, round_no=rounds,
                          stage="final", speaker="platform", content=verdict,
                          visibility="public", decided_by="platform"))
        log_message(db, "讨论定稿", "平台主持人已按规则合成定稿（方案以架构为准、成本以财务为准、验收以测试为准）。", None, task_id)
        db.commit()
        t = db.query(Task).filter(Task.id == task_id).first()
        if t:
            _sc, _sn = score_discussion(db, task_id)
            if _sc is not None:
                t.disc_score, t.disc_notes = _sc, _sn
                db.commit()
            settle_role_memory(db, t, project_id, engines)      # v3.13：按岗位沉淀，假端点标 mock
        reset_fail_streak(db, task_id)
        if t and t.status != "completed":
            t.status = "completed"
            t.completed_at = datetime.now()
            t.result = verdict
            db.commit()
        if t:
            _settle_task_to_project(db, t)
            db.commit()
        # 讨论定稿后的总结同样交回 run_discussion 收尾时再写
    finally:
        db.close()


def score_discussion(db: Session, task_id: int) -> tuple:
    """P0-1 讨论质量评分：纯规则算，不花 token。
    共识 30 / 数据支撑 25 / 争议解决 25 / 参与度 20。"""
    rows = db.query(Discussion).filter(Discussion.task_id == task_id).all()
    if not rows:
        return None, ""
    notes = []
    has_final = any(r.stage == "final" for r in rows)
    s1 = 30 if has_final else 0
    notes.append(f"共识{'达成' if has_final else '未达成'}+{s1}")

    pub = [r for r in rows if r.visibility == "public" and r.stage in ("understand", "consensus")]
    with_num = [r for r in pub if sum(ch.isdigit() for ch in (r.content or "")) >= 5]
    ratio = len(with_num) / len(pub) if pub else 0
    s2 = 25 if ratio >= 0.3 else 10
    notes.append(f"数据支撑 {len(with_num)}/{len(pub)}+{s2}")

    has_debate = any(r.stage == "debate" for r in rows)
    if not has_debate:
        s3, d_txt = 15, "无争议"
    elif has_final:
        s3, d_txt = 25, "有争议已解决"
    else:
        s3, d_txt = 5, "有争议未解决"
    notes.append(f"{d_txt}+{s3}")

    speakers = {r.speaker for r in rows if r.speaker and r.speaker != "platform"}
    role_total = max(1, len(pipeline_plan(db)))
    s4 = min(20, round(len(speakers) / role_total * 20))
    notes.append(f"参与 {len(speakers)}/{role_total} 岗+{s4}")
    return s1 + s2 + s3 + s4, "；".join(notes)


def platform_verdict(db: Session, task_id: int) -> str:
    """主持人规则（Phase 2.5）：定稿权在平台手里，不在任何单个 AI 手里。
    规则固定：方案取舍听架构，成本口径听财务，验收结论听测试，需求边界听产品；缺谁就写缺谁。"""
    rows = (db.query(Discussion)
            .filter(Discussion.task_id == task_id, Discussion.stage == "consensus")
            .order_by(Discussion.id.asc()).all())
    by_role = {}
    for r in rows:
        by_role[r.speaker] = (r.content or "").strip()      # 同一岗位多轮取最后一次
    order = [("product_manager", "需求边界"), ("architect", "方案与取舍"),
             ("developer", "实现路径"), ("executor", "执行与结果"),
             ("tester", "验收结论"), ("finance", "成本与预算")]
    parts = ["【平台定稿】（主持人按固定规则合成，不由单个岗位自定）"]
    missing = []
    for role, label in order:
        text = by_role.get(role)
        if text:
            parts.append(f"— {label}（{_role_display(role)}）：{text[:600]}")
        else:
            missing.append(_role_display(role))
    if missing:
        parts.append(f"— 未给出结论的岗位：{'、'.join(missing)}（这部分按未决处理，不替它编。）")
    parts.append("— 生效方式：以上按岗位分区取用；冲突时方案听架构、成本听财务、验收听测试。")
    return "\n".join(parts)


# --------------------------------------------------------------------------- v3.12 工具市场
# 内置工具：平台自己会做的事，注册成工具后可以被人点、被限次、被统计。
TOOL_SEEDS = [
    {"code": "pool_gate", "name": "池闸门", "builtin": "pool_gate",
     "desc": "看主力池的 20 日等权滚动收益与是否亮灯（口径同 gate_lamp）。参数：project_code（默认主项目）",
     "min_role": "user", "max_calls_per_day": 0, "version": "1"},
    {"code": "fetch_daily", "name": "抓日线", "builtin": "fetch_daily",
     "desc": "按盯盘清单抓前复权日线入库。参数：project_code、limit（只抓前 N 只，排障用）",
     "min_role": "user", "max_calls_per_day": 3, "version": "1"},
    {"code": "routine_status", "name": "今日例程状态", "builtin": "routine_status",
     "desc": "列今天各条例程跑成什么样（ok/fail/timeout/未到点）。参数：project_code",
     "min_role": "user", "max_calls_per_day": 0, "version": "1"},
    {"code": "project_brief", "name": "项目概况", "builtin": "project_brief",
     "desc": "看项目的资料数、任务数、盯盘数、行情覆盖天数。参数：project_code",
     "min_role": "user", "max_calls_per_day": 0, "version": "1"},
]

PRIVATE_HOST_PREFIX = ("127.", "10.", "192.168.", "169.254.", "0.", "localhost", "[::1]")
BOGUS_NET = tuple(f"172.{i}." for i in range(16, 32))


def _tool_project(db: Session, args: dict):
    """工具参数里给 project_code 就按它找，没给就落主项目。"""
    code = (args.get("project_code") or "").strip()
    if code:
        p = db.query(Project).filter(Project.code == code).first()
        if p:
            return p, ""
        return None, f"找不到项目 code={code}"
    p = _primary_project(db)
    if not p:
        return None, "没有主项目，也没给 project_code"
    return p, ""


def _builtin_pool_gate(db: Session, args: dict) -> dict:
    p, err = _tool_project(db, args)
    if err:
        return {"ok": False, "error": err}
    res = compute_pool_gate(db, p.id)
    if not res.get("ok"):
        return {"ok": False, "error": res.get("msg", "算不出来")}
    verdict = "亮灯" if res["on"] else "不亮"
    return {"ok": True, "data": res,
            "output": (f"{res['date']} 池20日 {res['m20']}%（阈值 {res['threshold']}%）→ {verdict}；"
                       f"样本 {res['days']} 个交易日 / {res['symbols']} 只；"
                       f"历史亮灯 {res['on_days']} 天，最近 {res['last_on'] or '无'}")}


def _builtin_fetch_daily(db: Session, args: dict) -> dict:
    p, err = _tool_project(db, args)
    if err:
        return {"ok": False, "error": err}
    items = db.query(WatchItem).filter(WatchItem.project_id == p.id,
                                       WatchItem.enabled == True).all()   # noqa: E712
    try:
        limit = int(args.get("limit") or 0)
    except (TypeError, ValueError):
        limit = 0
    syms = [w.symbol for w in items]
    if limit > 0:
        syms = syms[:limit]
    if not syms:
        return {"ok": False, "error": "盯盘清单是空的"}
    total_rows, ok_n, failed = 0, 0, []
    for sym in syms:
        try:
            rows = fetch_daily_bars(sym)
            if rows:
                total_rows += upsert_quotes(db, sym, rows)
                ok_n += 1
        except Exception as e:
            failed.append(f"{sym}:{type(e).__name__}")
    out = f"抓取 {ok_n}/{len(syms)} 只，写入 {total_rows} 根K线"
    if failed:
        out += "；失败：" + "、".join(failed[:5]) + ("…" if len(failed) > 5 else "")
    return {"ok": ok_n > 0, "output": out, "data": {"ok_symbols": ok_n, "rows": total_rows, "failed": failed}}


def _builtin_routine_status(db: Session, args: dict) -> dict:
    p, err = _tool_project(db, args)
    if err:
        return {"ok": False, "error": err}
    today = now_bj().strftime("%Y-%m-%d")
    rs = (db.query(Routine).filter(Routine.project_id == p.id)
          .order_by(Routine.at_time.asc()).all())
    if not rs:
        return {"ok": False, "error": "这个项目还没有例程"}
    lines, done, bad = [], 0, 0
    for r in rs:
        if r.last_run_date == today:
            st = r.last_status or "?"
            done += 1
            if st in ("fail", "timeout"):
                bad += 1
            lines.append(f"{r.at_time} {r.name} → {st}")
        else:
            lines.append(f"{r.at_time} {r.name} → 未到点/未跑")
    head = f"{today} 已跑 {done}/{len(rs)}" + (f"，其中 {bad} 条失败" if bad else "，没有失败")
    return {"ok": True, "output": head + "\n" + "\n".join(lines), "data": {"total": len(rs), "done": done, "bad": bad}}


def _builtin_project_brief(db: Session, args: dict) -> dict:
    p, err = _tool_project(db, args)
    if err:
        return {"ok": False, "error": err}
    docs = db.query(ProjectDoc).filter(ProjectDoc.project_id == p.id).count()
    tasks = db.query(Task).filter(Task.project_id == p.id).count()
    watches = db.query(WatchItem).filter(WatchItem.project_id == p.id).count()
    syms = [w.symbol for w in db.query(WatchItem).filter(WatchItem.project_id == p.id).all()]
    qdays = 0
    qdates = ""
    if syms:
        qdays = (db.query(func.count(func.distinct(Quote.date)))
                 .filter(Quote.symbol.in_(syms)).scalar() or 0)
        row = (db.query(func.min(Quote.date), func.max(Quote.date))
               .filter(Quote.symbol.in_(syms)).first())
        if row and row[0]:
            qdates = f"{row[0]} ~ {row[1]}"
    out = (f"项目「{p.name}」{'（主项目）' if p.is_primary else ''}：资料 {docs} 条 / 任务 {tasks} 个 / "
           f"盯盘 {watches} 只 / 行情 {qdays} 个交易日" + (f"（{qdates}）" if qdates else ""))
    return {"ok": True, "output": out, "data": {"docs": docs, "tasks": tasks, "watchlist": watches, "quote_days": qdays}}


BUILTIN_IMPL = {
    "pool_gate": _builtin_pool_gate,
    "fetch_daily": _builtin_fetch_daily,
    "routine_status": _builtin_routine_status,
    "project_brief": _builtin_project_brief,
}


def seed_tools(db: Session) -> int:
    """幂等种子：内置工具缺哪个补哪个，已有的不动（不覆盖人改过的限额与开关）。"""
    added = 0
    for spec in TOOL_SEEDS:
        if db.query(Tool).filter(Tool.code == spec["code"]).first():
            continue
        db.add(Tool(code=spec["code"], name=spec["name"], kind="builtin",
                    builtin=spec["builtin"], desc=spec["desc"], min_role=spec["min_role"],
                    max_calls_per_day=spec["max_calls_per_day"], version=spec["version"]))
        added += 1
    if added:
        db.commit()
        print(f"🧰 已注册内置工具 {added} 个：{', '.join(s['code'] for s in TOOL_SEEDS)}")
    return added


def tool_available(db: Session, tool: "Tool", user: Optional[User]) -> str:
    """能不能用：停用、角色不够、今天次数用完，各自返回一句人话；能用返回空串。"""
    if not tool.enabled:
        return "这个工具已停用"
    if user is None:
        return "请先登录"
    if tool.min_role == "admin" and not is_admin(user):
        return "这个工具只给管理员用"
    if tool.max_calls_per_day and tool.max_calls_per_day > 0:
        start = _bj_day_start_utc()
        used = (db.query(ToolRun).filter(ToolRun.tool_id == tool.id, ToolRun.created_at >= start).count())
        if used >= tool.max_calls_per_day:
            return f"今天已经调了 {used} 次，达到上限 {tool.max_calls_per_day}"
    return ""


def _http_url_safe(url: str) -> str:
    """http 类工具要防 SSRF：只许公网 http(s)，内网/本机一律拒。返回空串=可以。"""
    from urllib.parse import urlparse
    u = urlparse(url or "")
    if u.scheme not in ("http", "https") or not u.hostname:
        return "地址必须是 http/https 且带主机名"
    host = u.hostname.lower()
    if host in ("localhost",) or host.startswith(PRIVATE_HOST_PREFIX) or host.startswith(BOGUS_NET):
        return "不允许调内网或本机地址"
    return ""


def run_tool(db: Session, tool: "Tool", user: Optional[User], args: dict) -> dict:
    """统一调用口：所有工具都从这里走，权限、限额、流水、耗时四件事一次做齐。"""
    t0 = time.time()
    deny = tool_available(db, tool, user)
    if deny:
        return {"ok": False, "error": deny, "tool": tool.code, "denied": True}
    result = {"ok": False, "error": "未知工具类型"}
    try:
        if tool.kind == "builtin":
            impl = BUILTIN_IMPL.get(tool.builtin or tool.code)
            if not impl:
                result = {"ok": False, "error": f"内置实现 {tool.builtin or tool.code} 不存在"}
            else:
                result = impl(db, args or {})
        elif tool.kind == "http":
            import httpx
            bad = _http_url_safe(tool.endpoint)
            if bad:
                result = {"ok": False, "error": f"端点地址不安全：{bad}"}
            else:
                cfg = {}
                try:
                    cfg = json.loads(tool.config or "{}")
                except ValueError:
                    cfg = {}
                headers = cfg.get("headers") or {}
                timeout = float(cfg.get("timeout") or 20)
                with httpx.Client(timeout=timeout) as client:
                    if (tool.method or "POST").upper() == "GET":
                        resp = client.get(tool.endpoint, params=args or {}, headers=headers)
                    else:
                        resp = client.post(tool.endpoint, json=args or {}, headers=headers)
                body = (resp.text or "")[:4000]
                result = {"ok": resp.status_code < 400, "output": body,
                          "error": "" if resp.status_code < 400 else f"HTTP {resp.status_code}"}
        else:
            result = {"ok": False, "error": f"工具类型 {tool.kind} 不支持"}
    except Exception as e:
        result = {"ok": False, "error": f"{type(e).__name__}: {e}"[:300]}
    ms = int((time.time() - t0) * 1000)
    db.add(ToolRun(tool_id=tool.id, tool_code=tool.code, user_id=user.id if user else None,
                   user_name=user.username if user else "", args=json.dumps(args or {}, ensure_ascii=False)[:2000],
                   ok=bool(result.get("ok")), output=(result.get("output") or "")[:4000],
                   error=(result.get("error") or "")[:1000], ms=ms))
    db.commit()
    result.update({"tool": tool.code, "ms": ms})
    return result


def tool_day_usage(db: Session, tool_id: int) -> tuple:
    """今日（北京时间）已调次数、成功率。"""
    start = _bj_day_start_utc()
    q = db.query(ToolRun).filter(ToolRun.tool_id == tool_id, ToolRun.created_at >= start)
    total = q.count()
    ok_n = q.filter(ToolRun.ok == True).count()   # noqa: E712
    return total, ok_n


# --------------------------------------------------------------------------- v3.13 记忆库与项目模板
MOCK_HOST_MARKS = ("127.0.0.1", "localhost", "0.0.0.0", "[::1]", "host.docker.internal")


def engine_is_mock(name: str) -> bool:
    """这个引擎是不是打到假端点。记忆库靠它做防污染：假端点跑出来的不当真经验。"""
    if not name:
        return False
    try:
        u = ai_engine.base_url(name)
    except Exception:
        return False
    return any(m in (u or "") for m in MOCK_HOST_MARKS)


def _auto_tags(text: str, limit: int = 8) -> str:
    """不调 AI 的粗粒度标签：取正文前段的二字片段。
    不求精准，求"能被关键词召回"——真实标签靠人补，机器只负责不漏。"""
    import re as _re
    clean = _re.sub(r"[\s，。、；：！？,.;:!?\"'（）()\[\]【】《》<>/\\|·—\-]+", "", text or "")
    seen, out = set(), []
    for i in range(len(clean) - 1):
        bg = clean[i:i + 2]
        if bg not in seen:
            seen.add(bg)
            out.append(bg)
        if len(out) >= limit:
            break
    return ",".join(out)


def remember(db: Session, *, scope: str, title: str, content: str, project_id=None, role: str = "",
             tags: str = "", source: str = "manual", confidence: int = 80) -> "Knowledge":
    """写一条记忆。同一 scope+标题 的重复写会更新内容而不是堆一堆。"""
    tags = tags or _auto_tags(title + " " + (content or ""))
    k = None
    if scope == "project" and project_id:
        k = (db.query(Knowledge)
             .filter(Knowledge.scope == "project", Knowledge.project_id == project_id,
                     Knowledge.title == title[:200]).first())
    elif scope == "role" and role:
        k = (db.query(Knowledge)
             .filter(Knowledge.scope == "role", Knowledge.role == role,
                     Knowledge.title == title[:200]).first())
    if k:
        k.content = (content or "")[:4000]
        k.tags = tags
        k.source = source
        k.confidence = confidence
        k.updated_at = datetime.now()
    else:
        k = Knowledge(scope=scope, project_id=project_id if scope == "project" else None,
                      role=role if scope == "role" else "", title=title[:200],
                      content=(content or "")[:4000], tags=tags, source=source, confidence=confidence)
        db.add(k)
    db.commit()
    return k


def settle_role_memory(db: Session, task, project_id, engines) -> int:
    """讨论定稿后，按岗位沉淀「这一岗在这个任务里的结论」。
    只有真实引擎跑出来的才标 real；打到假端点的一律标 mock，推荐时默认不推。"""
    src = "mock" if any(engine_is_mock(e) for e in (engines or [])) else (
        "real" if engines else "manual")
    rows = (db.query(Discussion)
            .filter(Discussion.task_id == task.id, Discussion.stage == "consensus")
            .order_by(Discussion.id.asc()).all())
    last = {}
    for r in rows:
        last[r.speaker] = r.content or ""
    n = 0
    for role, text in last.items():
        if not text.strip():
            continue
        remember(db, scope="role", role=role,
                 title=f"{_role_display(role)} · {(task.title or '')[:60]}",
                 content=text, tags=_auto_tags((task.title or "") + " " + text),
                 source=src, confidence=60 if src == "mock" else 75)
        n += 1
    if n:
        log_message(db, "记忆沉淀",
                    f"任务「{task.title}」的讨论结论已按岗位沉淀 {n} 条记忆（来源：{src}）。", None, task.id)
        db.commit()
    return n


def settle_project_memory(db: Session, project) -> int:
    """项目归档时沉淀一条项目记忆：谁、做了什么、结论是什么、还欠什么。
    只收已完成的任务，且把每条任务的来源标出来 —— 混进假数据会污染以后的项目。"""
    tasks = (db.query(Task).filter(Task.project_id == project.id, Task.status == "completed")
             .order_by(Task.id.asc()).all())
    if not tasks:
        remember(db, scope="project", project_id=project.id,
                 title=f"{project.name} · 归档总结（{now_bj().strftime('%Y-%m-%d')}）",
                 content="这个项目归档时没有任何已完成的任务：要么没开工，要么开了一半就停了。"
                         "记下来是为了下次看到同类项目别再空转。",
                 tags=_auto_tags(project.name + " " + (project.brief or "")),
                 source="manual", confidence=40)
        log_message(db, "记忆沉淀", f"项目「{project.name}」已归档，但没有已完成任务，仅留一条空档记录。", None)
        db.commit()
        return 1
    lines, mock_n = [], 0
    for t in tasks:
        engines = {u.engine for u in db.query(TokenUsage).filter(TokenUsage.task_id == t.id).all()}
        src = "mock" if (engines and all(engine_is_mock(e) for e in engines)) else (
            "real" if engines else "manual")
        if src == "mock":
            mock_n += 1
        lines.append(f"— {t.title}（{src}）：{((t.result or '')[:260] or '无产出').replace(chr(10), ' ')}")
    content = f"项目「{project.name}」累计完成 {len(tasks)} 个任务，其中 {mock_n} 个来自假端点。\n" + "\n".join(lines[:12])
    remember(db, scope="project", project_id=project.id,
             title=f"{project.name} · 归档总结（{now_bj().strftime('%Y-%m-%d')}）",
             content=content, tags=_auto_tags(project.name + " " + (project.brief or "")),
             source="mock" if mock_n == len(tasks) else "mixed", confidence=50)
    log_message(db, "记忆沉淀",
                f"项目「{project.name}」已归档，沉淀 1 条项目记忆（{len(tasks)} 个已完成任务，其中 {mock_n} 个来自假端点）。",
                None)
    db.commit()
    return 1


def suggest_knowledge(db: Session, text: str, project_id=None, limit: int = 5,
                      include_mock: bool = False) -> list:
    """经验推荐（6.3）：纯关键词召回，不调 AI，所以结果可复现、不花钱。
    默认不推假端点产出的记忆 —— 那是验证用的，当真经验会把人带偏。"""
    q = (text or "").strip()
    if not q:
        return []
    qb = set(_auto_tags(q, 12).split(","))
    rows = db.query(Knowledge)
    if project_id:
        rows = rows.filter(or_(Knowledge.scope == "project", Knowledge.scope == "role"))
    if not include_mock:
        rows = rows.filter(Knowledge.source != "mock")
    scored = []
    for k in rows.all():
        tags = set((k.tags or "").split(","))
        hit = len(qb & tags)
        if hit == 0:
            continue
        score = hit * 2 + (k.hits or 0) * 0.2 + {"manual": 1.5, "real": 1.0}.get(k.source, 0)
        scored.append((score, k, hit))
    scored.sort(key=lambda x: -x[0])
    out = []
    for score, k, hit in scored[:limit]:
        k.hits = (k.hits or 0) + 1
        out.append({"id": k.id, "scope": k.scope, "role": k.role, "title": k.title,
                    "content": k.content, "tags": k.tags, "source": k.source,
                    "confidence": k.confidence, "score": round(score, 2), "matched": hit})
    if out:
        db.commit()
    return out


TEMPLATE_SEEDS = [
    {"code": "dev_app", "name": "开发一个 App", "desc": "从需求到上线的标准开发节奏",
     "brief": "目标：做一个能用的 App，先跑通最小闭环再谈体验。\n边界：先不定长期架构，第一版以能交付为准。",
     "rules": "1) 每一步都要能验收，不接受「基本完成」。\n2) 改动前备份，改动后验证。\n3) 失败要留痕，不静默重试。",
     "routines": [{"code": "tpl_dev_1", "name": "每日构建检查", "at_time": "09:00", "weekdays": "1,2,3,4,5",
                   "checklist": "构建是否通过、依赖是否齐全、昨天遗留问题是否清掉", "grace_minutes": 60}]},
    {"code": "report", "name": "写一份报告", "desc": "结论先行的报告写作节奏",
     "brief": "目标：给一个能被人直接拿去用的结论，不是资料堆砌。\n边界：没有数据就用假设并标明假设。",
     "rules": "1) 结论放开头，证据放后面。\n2) 每个数字要有取价源与 as of。\n3) 不确定的地方明说不确定。",
     "routines": [{"code": "tpl_rep_1", "name": "资料齐全性检查", "at_time": "10:00", "weekdays": "1,2,3,4,5",
                   "checklist": "数据源是否齐全、口径是否一致、结论是否已被证据支撑", "grace_minutes": 60}]},
    {"code": "research", "name": "做一次调研", "desc": "从问题到可执行建议的调研节奏",
     "brief": "目标：回答一个具体问题，并给出能执行的动作。\n边界：区分事实、推断、猜测三类，不许混着写。",
     "rules": "1) 先定义问题，再找资料。\n2) 引用要给来源。\n3) 结论必须能落到「下一步做什么」。",
     "routines": [{"code": "tpl_res_1", "name": "调研进度复盘", "at_time": "17:00", "weekdays": "1,2,3,4,5",
                   "checklist": "今天验证了哪些假设、推翻了哪些、明天要验哪个", "grace_minutes": 120}]},
]


def seed_templates(db: Session) -> int:
    added = 0
    for t in TEMPLATE_SEEDS:
        if db.query(ProjectTemplate).filter(ProjectTemplate.code == t["code"]).first():
            continue
        db.add(ProjectTemplate(code=t["code"], name=t["name"], desc=t["desc"], brief=t["brief"],
                               rules=t["rules"], routines=json.dumps(t["routines"], ensure_ascii=False)))
        added += 1
    if added:
        db.commit()
        print(f"📐 已内置项目模板 {added} 个：{', '.join(t['code'] for t in TEMPLATE_SEEDS)}")
    return added


def create_project_from_template(db: Session, tpl: "ProjectTemplate", name: str, code: str) -> "Project":
    """一键生成：建项目 + 套 brief/纪律 + 建模板例程。同 code 已存在则只补不删。"""
    p = db.query(Project).filter(Project.code == code).first()
    if not p:
        p = Project(code=code, name=name)
        db.add(p)
        db.flush()
    p.name = name[:120]
    p.brief = tpl.brief or ""
    p.rules = tpl.rules or ""
    p.status = "active"
    p.updated_at = datetime.now()
    try:
        rs = json.loads(tpl.routines or "[]")
    except ValueError:
        rs = []
    for rt in rs:
        c = (rt.get("code") or "").strip()
        if not c:
            continue
        obj = db.query(Routine).filter(Routine.code == c).first()
        if not obj:
            obj = Routine(code=c[:40])
            db.add(obj)
        obj.project_id = p.id
        obj.name = (rt.get("name") or c)[:80]
        obj.at_time = (rt.get("at_time") or "09:00")[:5]
        obj.weekdays = rt.get("weekdays") or "1,2,3,4,5"
        obj.checklist = rt.get("checklist") or ""
        obj.grace_minutes = int(rt.get("grace_minutes") or 30)
        obj.status = "active"
        obj.executor = rt.get("executor") or ""
    db.commit()
    return p


# --------------------------------------------------------------------------- v3.8 项目层
PROJECT_EXCERPT_LIMIT = 6000      # 单篇资料入库正文上限（字符），防止把库撑爆
PROJECT_IMPORT_LIMIT = 20 * 1024 * 1024   # 导入包上限 20MB


def _primary_project(db: Session):
    """主项目：新任务没指定项目时用它。只允许一个。"""
    return (db.query(Project)
            .filter(Project.status == "active", Project.is_primary == True)   # noqa: E712
            .first())


def _project_of_task(db: Session, task):
    """任务归属项目：显式指定优先，没指定就落到主项目（这就是"接入 AI 时直接做这个项目"）。"""
    pid = getattr(task, "project_id", None) if task is not None else None
    if pid:
        p = db.query(Project).filter(Project.id == pid).first()
        if p:
            return p
    return _primary_project(db)


def _project_context(db: Session, task) -> str:
    """把项目背景与纪律压成一段提示词前缀。没项目就返回空串，不改变原有行为。"""
    p = _project_of_task(db, task)
    if not p:
        return ""
    parts = [f"【所属项目：{p.name}{'（主项目）' if p.is_primary else ''}】"]
    if (p.brief or "").strip():
        parts.append("项目背景与目标：\n" + p.brief.strip()[:1500])
    if (p.rules or "").strip():
        parts.append("必须遵守的项目纪律与约束：\n" + p.rules.strip()[:1500])
    parts.append("以上是任务所处的项目背景，产出要贴合它；若与任务描述冲突，以任务描述为准。")
    return "\n".join(parts)


def _project_stats(db: Session, project_id: int):
    docs = db.query(ProjectDoc).filter(ProjectDoc.project_id == project_id).count()
    tasks = db.query(Task).filter(Task.project_id == project_id).count()
    return docs, tasks


def _task_project_chip(db: Session, task) -> str:
    """任务详情页上的项目标签：项目名 + 是否主项目。"""
    p = _project_of_task(db, task)
    if not p:
        return "项目 —"
    return f'项目 <a href="/projects/{p.id}">{esc(p.name)}</a>{" · 主项目" if p.is_primary else ""}'



@app.post("/tasks/{task_id}/dispatch")
async def dispatch_task(task_id: int, request: Request, bg: BackgroundTasks,
                        db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        raise HTTPException(status_code=401, detail="请先登录")
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    if not can_access(user, task):
        raise HTTPException(status_code=403, detail="无权操作该任务")
    if task.circuit_open_at:
        raise HTTPException(status_code=423, detail="该任务已熔断（连续失败达阈值），先在任务页点「放行」")
    reason = budget_block_reason(db)
    if reason:
        raise HTTPException(status_code=429, detail=reason)
    # v3.16 修正：状态已经是 dispatched 但一个子任务都没有时，以前这里直接返回「已派发」，
    # 按钮点多少次都没用，任务永久卡死。这种情况允许补建。
    if _is_discuss_mode(task):
        raise HTTPException(status_code=409,
                            detail="这个任务走的是讨论模式（各岗位上黑板、平台定稿），不能同时派流水线。要走流水线请先「重置派发」。")
    sub_n = db.query(SubTask).filter(SubTask.task_id == task_id).count()
    repair = (task.status == "dispatched" and sub_n == 0)
    if task.status != "pending" and not repair:
        return JSONResponse({"message": "Task already dispatched", "created": 0})

    agents = {a.role: a for a in db.query(Agent).filter(Agent.status == "active").all()}
    missing = [r for r, _, _ in pipeline_plan(db) if r not in agents]
    if missing:
        raise HTTPException(status_code=400, detail=f"缺少可用的 AI 员工角色：{', '.join(missing)}")

    # 原子抢占：并发下只有一个请求能把 pending 改成 dispatched
    if not repair:
        claimed = (
            db.query(Task)
            .filter(Task.id == task_id, Task.status == "pending")
            .update({Task.status: "dispatched"}, synchronize_session=False)
        )
        # v3.26：这里不再单独 commit。原来「先把状态提交成 dispatched、再建子任务」，
        # 进程只要在这两步之间被杀（部署重启/OOM），就留下「已派发但 0 子任务」的死任务，
        # 用户点多少次重新派发都可能再撞一次。现在改成同一事务写到底，中途失败整体回滚。
        if claimed == 0:
            db.rollback()
            return JSONResponse({"message": "Task already dispatched", "created": 0})

    created = 0
    try:
        created = _build_subtasks(db, task, agents)
    except Exception as e:
        # rollback 会把上面的 dispatched 抢占一起撤销，状态天然回到 pending，不用再单独改
        db.rollback()
        _t = db.query(Task).filter(Task.id == task_id).first()
        if _t:
            _note(_t, f"派发失败：{type(e).__name__}: {str(e)[:120]}")
        log_message(db, "派发失败",
                    f"任务「{task.title}」建子任务时出错：{type(e).__name__}: {str(e)[:120]}。状态已退回待处理。",
                    user, task_id)
        db.commit()
        raise HTTPException(status_code=500, detail=f"派发失败：{type(e).__name__}（状态已退回待处理，可直接重试）")
    if created == 0 and not repair:
        # 一个子任务都没建出来：整体回滚，状态回到 pending，别留半截
        db.rollback()
        raise HTTPException(status_code=500, detail="派发失败：子任务一个都没建出来，状态已回滚为「待处理」，请再试一次")
    _note(task, f"派发：建了 {created} 个子任务")
    log_message(db, "任务派发",
                f"任务「{task.title}」已派发：需求分析 → 方案设计 → 执行处理 → 检查总结 → 财务审核，共 {created} 个子任务。",
                user, task_id)
    audit(db, user, "派发任务", "task", task_id, f"生成 {created} 个子任务", request)
    db.commit()

    # v3.30：提交后再数一遍。只要还是 0，立刻退回待处理 —— 绝不让「已派发但 0 子任务」留在页面上，
    # 自愈循环 30 秒内也会再补一次。
    _n_after = db.query(SubTask).filter(SubTask.task_id == task_id).count()
    if _n_after == 0:
        db.query(Task).filter(Task.id == task_id).update({Task.status: "pending"}, synchronize_session=False)
        _t = db.query(Task).filter(Task.id == task_id).first()
        if _t:
            _note(_t, "派发自检：提交后子任务数仍为 0，已退回待处理")
        db.commit()
        raise HTTPException(status_code=500, detail="派发后自检发现子任务为 0，状态已退回待处理。自愈会再补一次，也可稍后重点一次派发")

    blockers = pipeline_blockers(db, task)
    if blockers:
        tip = "、".join(blockers)
        log_message(db, "AI 待配置",
                    f"任务「{task.title}」暂不自动执行：{tip} 缺少密钥。配好环境变量后再点一次「继续 AI 执行」即可。",
                    user, task_id)
        db.commit()
        return JSONResponse({"message": "Task dispatched successfully", "created": created,
                             "auto_run": False,
                             "warning": f"未配置密钥：{tip}。子任务已建好，可手动执行或配好密钥后再跑。"})

    return _schedule_pipeline(bg, task_id, created, "已交给 AI 依次执行（共 %d 步），页面会自动刷新进度。")


def _schedule_pipeline(bg: BackgroundTasks, task_id: int, steps: int, ok_msg: str) -> JSONResponse:
    if pipeline_busy(task_id):
        return JSONResponse({"message": "already running", "created": steps, "auto_run": True,
                             "warning": "该任务已经在执行或排队中，无需重复提交。"})
    bg.add_task(run_ai_pipeline, task_id)
    tip = ok_msg % steps
    if len(PIPELINE_RUNNING) + len(PIPELINE_WAITING) >= AI_MAX_CONCURRENT_TASKS:
        tip += f"当前并发上限 {AI_MAX_CONCURRENT_TASKS}，可能先排队。"
    return JSONResponse({"message": "Task dispatched successfully", "created": steps,
                         "auto_run": True, "warning": tip})


@app.post("/tasks/{task_id}/ai-run")
async def ai_run_task(task_id: int, request: Request, bg: BackgroundTasks,
                      db: Session = Depends(get_db)):
    """给已派发但没跑完（缺密钥/手动失败后重试）的任务补跑 AI。已完成步骤跳过。"""
    user = get_user_optional(request, db)
    if not user:
        raise HTTPException(status_code=401, detail="请先登录")
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    if not can_access(user, task):
        raise HTTPException(status_code=403, detail="无权操作该任务")
    if task.circuit_open_at:
        raise HTTPException(status_code=423, detail="该任务已熔断，先在任务页点「放行」再继续")
    reason = budget_block_reason(db)
    if reason:
        raise HTTPException(status_code=429, detail=reason)
    subs = _subtask_sequence(db, task_id)
    if not subs:
        raise HTTPException(status_code=400, detail="还没有子任务，先点「分发给 AI 执行」")
    if all(s.status == "completed" for s in subs):
        return JSONResponse({"message": "already completed", "auto_run": False,
                             "warning": "所有子任务都已完成，无需再跑。"})
    blockers = pipeline_blockers(db, task)
    if blockers:
        raise HTTPException(status_code=400,
                            detail="未配置密钥：" + "、".join(blockers) + "。先在 Railway 配好环境变量。")
    # 把失败/卡住的步骤退回可执行状态，已完成的不动
    for s in subs:
        if s.status in ("failed", "in_progress"):
            s.status = "pending"
            s.error_message = None
    log_message(db, "AI 补跑", f"任务「{task.title}」开始补跑未完成的步骤。", user, task_id)
    audit(db, user, "补跑 AI", "task", task_id, "继续执行未完成步骤", request)
    db.commit()
    return _schedule_pipeline(bg, task_id, len(subs), "已开始依次执行未完成的步骤（共 %d 步）。")


@app.post("/subtasks/{subtask_id}/start")
async def start_subtask(subtask_id: int, request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        raise HTTPException(status_code=401, detail="请先登录")
    sub = db.query(SubTask).filter(SubTask.id == subtask_id).first()
    if not sub:
        raise HTTPException(status_code=404, detail="子任务不存在")
    task = db.query(Task).filter(Task.id == sub.task_id).first()
    if not task or not can_access(user, task):
        raise HTTPException(status_code=403, detail="无权操作该任务")
    if sub.status == "completed":
        raise HTTPException(status_code=400, detail="该子任务已完成")
    if sub.status == "in_progress":
        return JSONResponse({"message": "already in progress"})

    seq = _subtask_sequence(db, task_id=task.id)
    for prev in seq:
        if prev.id == sub.id:
            break
        if prev.status != "completed":
            raise HTTPException(status_code=400, detail=f"前置子任务「{prev.title}」还没完成，不能跳到这一步")

    is_retry = sub.status == "failed"
    if is_retry:
        sub.retry_count = (sub.retry_count or 0) + 1
    sub.status = "in_progress"
    # v3.7 修正：手动点「开始」也要记开始时间，否则超时扫描（以及导出里的耗时）看不到这一步
    sub.started_at = datetime.now()
    pos = seq.index(sub) + 1
    if is_retry:
        log_message(db, "子任务重试",
                    f"任务「{task.title}」第 {pos} 步「{sub.title}」第 {sub.retry_count} 次重试开始"
                    f"（上次失败原因：{(sub.error_message or '').strip()[:120]}）。",
                    user, task.id, sub.id)
    else:
        log_message(db, "子任务开始", f"任务「{task.title}」第 {pos} 步「{sub.title}」开始执行。",
                    user, task.id, sub.id)
    db.commit()
    return JSONResponse({"message": "retried" if is_retry else "started"})


@app.post("/subtasks/{subtask_id}/complete")
async def complete_subtask(subtask_id: int, request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    sub = db.query(SubTask).filter(SubTask.id == subtask_id).first()
    if not sub:
        raise HTTPException(status_code=404, detail="子任务不存在")
    task = db.query(Task).filter(Task.id == sub.task_id).first()
    if not task or not can_access(user, task):
        return RedirectResponse(url="/tasks?err=无权操作该任务", status_code=303)

    form = await request.form()
    result = (form.get("result") or "").strip()
    if not result:
        return RedirectResponse(url=f"/tasks/{task.id}?err=结果不能为空", status_code=303)

    sub.result = result[:5000]
    sub.status = "completed"
    sub.completed_at = datetime.now()
    note = f"（经 {sub.retry_count} 次重试后成功）" if sub.retry_count else ""
    log_message(db, "子任务完成",
                f"任务「{task.title}」的「{sub.title}」已完成并归档产出{note}，产出长度 {len(sub.result)} 字。",
                user, task.id, sub.id)
    db.commit()
    _maybe_complete_task(db, task, user)
    return RedirectResponse(url=f"/tasks/{task.id}?ok=「{sub.title}」已完成", status_code=303)


@app.post("/subtasks/{subtask_id}/fail")
async def fail_subtask(subtask_id: int, request: Request, db: Session = Depends(get_db)):
    """记录一次失败：结构化字段放最近一次原因，完整历史进消息流水。"""
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    sub = db.query(SubTask).filter(SubTask.id == subtask_id).first()
    if not sub:
        raise HTTPException(status_code=404, detail="子任务不存在")
    task = db.query(Task).filter(Task.id == sub.task_id).first()
    if not task or not can_access(user, task):
        return RedirectResponse(url="/tasks?err=无权操作该任务", status_code=303)
    if sub.status == "completed":
        return RedirectResponse(url=f"/tasks/{task.id}?err=已完成的子任务不能标记失败", status_code=303)

    form = await request.form()
    reason = (form.get("error_message") or "").strip()
    if not reason:
        return RedirectResponse(url=f"/tasks/{task.id}?err=失败原因不能为空", status_code=303)

    sub.status = "failed"
    sub.error_message = reason[:1000]
    sub.failed_at = datetime.now()
    log_message(db, "子任务失败",
                f"任务「{task.title}」的「{sub.title}」失败（第 {(sub.retry_count or 0) + 1} 次尝试）：{sub.error_message}",
                user, task.id, sub.id)
    db.commit()
    return RedirectResponse(url=f"/tasks/{task.id}?err=已记录「{sub.title}」失败，可重试", status_code=303)


@app.post("/tasks/{task_id}/discuss")
async def discuss_task(task_id: int, request: Request, bg: BackgroundTasks,
                       db: Session = Depends(get_db)):
    """v3.11：让各岗位上黑板讨论，最后平台定稿。与派发流水线互斥——一个任务选一条路走。"""
    user = get_user_optional(request, db)
    if not user:
        raise HTTPException(status_code=401, detail="请先登录")
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    if not can_access(user, task):
        raise HTTPException(status_code=403, detail="无权操作该任务")
    if task.circuit_open_at:
        raise HTTPException(status_code=423, detail="该任务已熔断，先在任务页点「放行」")
    reason = budget_block_reason(db)
    if reason:
        raise HTTPException(status_code=429, detail=reason)
    if pipeline_busy(task_id):
        return JSONResponse({"message": "already running", "auto_run": True,
                             "warning": "该任务已经在跑，别重复点。"})
    has_subs = db.query(SubTask).filter(SubTask.task_id == task_id).count()
    if has_subs:
        raise HTTPException(status_code=400, detail="该任务已经派发过流水线，要改走讨论请先「重置」")
    if db.query(Discussion).filter(Discussion.task_id == task_id).count():
        raise HTTPException(status_code=409, detail="这个任务已经讨论过一轮，要重开请先「重置」")
    if not ai_engine.any_configured():
        raise HTTPException(status_code=400,
                            detail=f"全部 {len(ai_engine.SPECS)} 家 AI 引擎都未配置，讨论无米下锅。先配一家密钥。")
    db.query(Task).filter(Task.id == task_id).update({Task.mode: "discussion", Task.status: "dispatched"},
                                                     synchronize_session=False)
    log_message(db, "讨论开始",
                f"任务「{task.title}」进入讨论模式：理解 → 争议 → 共识 → 平台定稿（最多 {MAX_DISCUSS_ROUNDS} 轮）。",
                user, task_id)
    audit(db, user, "启动讨论", "task", task_id, "讨论模式", request)
    db.commit()
    bg.add_task(run_discussion, task_id)
    return JSONResponse({"message": "discussion started", "rounds": MAX_DISCUSS_ROUNDS, "auto_run": True,
                         "warning": "已开始讨论，页面自动刷新进度。"})


@app.post("/tasks/{task_id}/circuit-reset")
async def circuit_reset(task_id: int, request: Request, db: Session = Depends(get_db)):
    """熔断放行：人手确认问题已处理后，把连续失败计数清零。"""
    user = get_user_optional(request, db)
    if not user:
        raise HTTPException(status_code=401, detail="请先登录")
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    if not can_access(user, task):
        raise HTTPException(status_code=403, detail="无权操作该任务")
    reset_fail_streak(db, task_id)
    log_message(db, "熔断放行", f"任务「{task.title}」已手动放行，连续失败计数清零。", user, task_id)
    audit(db, user, "熔断放行", "task", task_id, "清零失败计数", request)
    db.commit()
    return JSONResponse({"message": "released", "fail_streak": 0, "circuit_open": False})


def _discuss_page_body(db: Session, task: Task) -> str:
    rows = (db.query(Discussion).filter(Discussion.task_id == task.id)
            .order_by(Discussion.id.asc()).all())
    if not rows:
        return ('<div class="card"><p>还没有发言。点上面的「开始讨论」，各岗位会上黑板说一轮，'
                '最后由平台按规则定稿。</p></div>')
    stage_name = {"understand": "理解", "debate": "争议", "consensus": "共识", "final": "定稿"}
    out = []
    for r in rows:
        color = {"understand": "#3498db", "debate": "#e67e22", "consensus": "#8e44ad", "final": "#27ae60"}.get(r.stage, "#7f8c8d")
        vis = "" if r.visibility == "public" else ' <span class="badge" style="background:#95a5a6">本岗频道</span>'
        who = "主持人（平台）" if r.speaker == "platform" else _role_display(r.speaker)
        body = esc(r.content or "").replace("\n", "<br>")
        # v3.36：每条发言可单独复制（黑板页也会自动刷新，选字一样会被刷掉）
        _did = f"dsp-{r.id}"
        out.append(
            f'<div class="card" style="border-left:4px solid {color}">'
            f'<div style="color:#7f8c8d;font-size:13px">第 {r.round_no} 轮 · {stage_name.get(r.stage, r.stage)}'
            f' · {esc(who)}{vis}</div>'
            f'<div id="{_did}" style="margin-top:8px;line-height:1.7">{body}</div>'
            f'<div style="margin-top:8px"><button class="btn btn-ghost btn-sm" data-copy="{_did}">📋 复制这条</button></div>'
            f'</div>')
    return "".join(out)


@app.get("/tasks/{task_id}/discuss", response_class=HTMLResponse)
async def discuss_page(request: Request, task_id: int, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    if not can_access(user, task):
        return RedirectResponse(url="/tasks?err=无权查看该任务", status_code=303)
    running = "（讨论进行中）" if pipeline_busy(task_id) else ""
    body = (
        '<div class="card">'
        f'<h2>讨论黑板 · {esc(task.title)}</h2>'
        '<p style="color:#7f8c8d">规则：每轮各岗位先各自理解，再互相提异议，最后各自给结论；'
        '定稿权在平台，按「方案听架构、成本听财务、验收听测试」合成，不由单个岗位自定。</p>'
        f'<p style="color:#7f8c8d">岗位频道的发言只有该岗位自己和主持人看得到 —— 开发看代码、财务看钱，互不看细节。{running}</p>'
        '<p><a href="/tasks/' + str(task_id) + '">← 回任务</a></p>'
        '<div style="margin-top:6px"><button class="btn btn-ghost btn-sm" data-copy="board">📋 复制黑板全文</button></div>'
        '</div>' + '<div id="board">' + _discuss_page_body(db, task) + '</div>')
    return render("讨论 · " + task.title, body, user, notice_from(request), "/tasks")


@app.get("/api/discussions")
async def api_discussions(task_id: int, request: Request, db: Session = Depends(get_db)):
    """只读接口：手机上看讨论进度，不用点页面。"""
    user = get_user_optional(request, db)
    if not user:
        raise HTTPException(status_code=401, detail="请先登录")
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task or not can_access(user, task):
        raise HTTPException(status_code=404, detail="任务不存在")
    rows = (db.query(Discussion).filter(Discussion.task_id == task_id)
            .order_by(Discussion.id.asc()).all())
    return {"task_id": task_id, "running": pipeline_busy(task_id), "count": len(rows),
            "items": [{"round": r.round_no, "stage": r.stage, "speaker": r.speaker,
                       "visibility": r.visibility, "decided_by": r.decided_by,
                       "content": r.content, "at": r.created_at.isoformat() if r.created_at else ""}
                      for r in rows]}


SOURCE_TEXT = {"real": "真 AI", "mock": "假端点", "manual": "人工", "mixed": "混合"}


@app.get("/knowledge", response_class=HTMLResponse)
async def knowledge_page(request: Request, db: Session = Depends(get_db),
                         scope: str = "", show_mock: int = 0):
    """v3.13：记忆库。两种口径分开列，假端点产出的默认藏起来。"""
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    q = db.query(Knowledge)
    if scope in ("project", "role"):
        q = q.filter(Knowledge.scope == scope)
    if not show_mock:
        q = q.filter(Knowledge.source != "mock")
    rows = q.order_by(Knowledge.id.desc()).limit(200).all()
    cards = []
    for k in rows:
        proj = db.query(Project).filter(Project.id == k.project_id).first() if k.project_id else None
        where = esc(proj.name) if proj else (esc(_role_display(k.role)) if k.role else "—")
        sc = "项目" if k.scope == "project" else "岗位"
        color = {"real": "#27ae60", "mock": "#e67e22", "manual": "#2980b9", "mixed": "#8e44ad"}.get(k.source, "#95a5a6")
        cards.append(
            f'<div class="card" style="border-left:4px solid {color}">'
            f'<div class="row"><b>{esc(k.title)}</b>'
            f'<span class="badge" style="background:{color}">{esc(SOURCE_TEXT.get(k.source, k.source))}</span></div>'
            f'<div class="meta"><span>{sc} · {where}</span><span>置信 {k.confidence}</span>'
            f'<span>被引用 {k.hits} 次</span><span>标签 {esc((k.tags or "")[:40])}</span></div>'
            f'<pre style="white-space:pre-wrap;margin:8px 0 0;font-size:13px">{esc((k.content or "")[:600])}</pre>'
            f'<form method="post" action="/knowledge/{k.id}/delete" style="margin-top:8px"'
            f' onsubmit="return confirm(\'删掉这条记忆？\')"><button class="btn btn-red btn-sm">删除</button></form>'
            f'</div>')
    tabs = (f'<a class="btn btn-sm{" btn-green" if not scope else ""}" href="/knowledge">全部</a> '
            f'<a class="btn btn-sm{" btn-green" if scope == "project" else ""}" href="/knowledge?scope=project">项目记忆</a> '
            f'<a class="btn btn-sm{" btn-green" if scope == "role" else ""}" href="/knowledge?scope=role">岗位记忆</a> '
            f'<a class="btn btn-sm{" btn-green" if show_mock else ""}" href="/knowledge?show_mock=1">含假端点</a>')
    form = ('<div class="card"><h3>手动记一条</h3>'
            '<form method="post" action="/knowledge">'
            '<label style="display:block;margin:8px 0 4px">范围</label>'
            '<select name="scope" style="width:100%;padding:10px;border:1px solid #ccd;border-radius:8px">'
            '<option value="project">项目记忆（这个项目踩过什么坑）</option>'
            '<option value="role">岗位记忆（这个岗位擅长什么）</option></select>'
            '<label style="display:block;margin:8px 0 4px">项目（项目记忆用）</label>'
            '<select name="project_id" style="width:100%;padding:10px;border:1px solid #ccd;border-radius:8px">'
            '<option value="0">—</option>'
            + "".join(f'<option value="{pp.id}">{esc(pp.name)}</option>'
                      for pp in db.query(Project).all())
            + '</select>'
            '<label style="display:block;margin:8px 0 4px">岗位（岗位记忆用）</label>'
            '<select name="role" style="width:100%;padding:10px;border:1px solid #ccd;border-radius:8px">'
            '<option value="">—</option>'
            + "".join(f'<option value="{r}">{esc(_role_display(r))}</option>'
                      for r, _, _ in DISPATCH_PLAN)
            + '</select>'
            '<label style="display:block;margin:8px 0 4px">标题</label>'
            '<input name="title" required style="width:100%;padding:10px;border:1px solid #ccd;border-radius:8px">'
            '<label style="display:block;margin:8px 0 4px">正文</label>'
            '<textarea name="content" rows="4" style="width:100%;padding:10px;border:1px solid #ccd;border-radius:8px"></textarea>'
            '<button class="btn btn-green" style="width:100%;margin-top:12px">写入</button></form></div>')
    head = ('<div class="card"><h2>记忆</h2>'
            '<p class="muted">两条口径分开存：<b>项目记忆</b>答"这个项目踩过什么坑"，'
            '<b>岗位记忆</b>答"这个岗位擅长什么"。'
            '带「假端点」标记的是用假 AI 跑出来的验证数据，默认不展示、也不会被推荐 —— 当真经验会把人带偏。</p>'
            f'<div style="display:flex;gap:8px;flex-wrap:wrap">{tabs}</div></div>')
    body = head + form + ("".join(cards) if cards else '<div class="card muted">还没有记忆。</div>')
    return render("记忆", body, user, notice_from(request), "/knowledge")


@app.post("/knowledge")
async def knowledge_create(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    form = await request.form()
    scope = (form.get("scope") or "project").strip()
    title = (form.get("title") or "").strip()
    content = (form.get("content") or "").strip()
    if not title:
        return RedirectResponse("/knowledge?err=标题不能为空", status_code=303)
    pid = 0
    try:
        pid = int(form.get("project_id") or 0)
    except ValueError:
        pid = 0
    role = (form.get("role") or "").strip()
    if scope == "project" and not pid:
        return RedirectResponse("/knowledge?err=项目记忆必须选项目", status_code=303)
    if scope == "role" and not role:
        return RedirectResponse("/knowledge?err=岗位记忆必须选岗位", status_code=303)
    remember(db, scope=scope, title=title, content=content,
             project_id=pid or None, role=role, source="manual", confidence=85)
    audit(db, user, "写记忆", "knowledge", None, f"{scope} {title[:40]}", request)
    log_message(db, "记忆", f"人工写入一条{('项目' if scope == 'project' else '岗位')}记忆：{title[:40]}", user)
    db.commit()
    return RedirectResponse("/knowledge?ok=已写入", status_code=303)


@app.post("/knowledge/{kid}/delete")
async def knowledge_delete(request: Request, kid: int, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user or not is_admin(user):
        raise HTTPException(status_code=403, detail="只有管理员能删记忆")
    k = db.query(Knowledge).filter(Knowledge.id == kid).first()
    if not k:
        return RedirectResponse("/knowledge?err=记录不存在", status_code=303)
    title = k.title
    db.delete(k)
    audit(db, user, "删记忆", "knowledge", kid, title[:40], request)
    db.commit()
    return RedirectResponse("/knowledge?ok=已删除", status_code=303)


@app.get("/api/knowledge")
async def api_knowledge(request: Request, db: Session = Depends(get_db),
                        scope: str = "", show_mock: int = 0):
    user = get_user_optional(request, db)
    if not user:
        raise HTTPException(status_code=401, detail="请先登录")
    q = db.query(Knowledge)
    if scope in ("project", "role"):
        q = q.filter(Knowledge.scope == scope)
    if not show_mock:
        q = q.filter(Knowledge.source != "mock")
    rows = q.order_by(Knowledge.id.desc()).limit(300).all()
    return {"count": len(rows),
            "items": [{"id": k.id, "scope": k.scope, "role": k.role, "project_id": k.project_id,
                       "title": k.title, "content": k.content, "tags": k.tags, "source": k.source,
                       "confidence": k.confidence, "hits": k.hits} for k in rows]}


@app.get("/api/knowledge/suggest")
async def api_knowledge_suggest(request: Request, db: Session = Depends(get_db),
                                q: str = "", project_id: int = 0, include_mock: int = 0):
    """新任务/新项目开写之前问一句「以前有没有类似的坑」。纯关键词召回，不花 token。"""
    user = get_user_optional(request, db)
    if not user:
        raise HTTPException(status_code=401, detail="请先登录")
    items = suggest_knowledge(db, q, project_id or None, limit=8, include_mock=bool(include_mock))
    return {"query": q, "count": len(items), "items": items}


@app.get("/tools", response_class=HTMLResponse)
async def tools_page(request: Request, db: Session = Depends(get_db)):
    """v3.12：工具市场首页。我做的每件事都该能被人直接点，而不是只能在代码里跑。"""
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    tools = db.query(Tool).order_by(Tool.code.asc()).all()
    cards = []
    for t in tools:
        used, okn = tool_day_usage(db, t.id)
        deny = tool_available(db, t, user)
        badge = ('<span class="badge" style="background:#27ae60">可用</span>' if not deny
                 else f'<span class="badge" style="background:#95a5a6">{esc(deny[:18])}</span>')
        limit = f"每日上限 {t.max_calls_per_day}" if t.max_calls_per_day else "不限次"
        cards.append(
            f'<div class="card"><div class="row"><a href="/tools/{esc(t.code)}"><b>{esc(t.name)}</b></a>{badge}</div>'
            f'<div class="muted" style="font-size:13px;margin:6px 0">{esc(t.desc)}</div>'
            f'<div class="meta"><span>代号 {esc(t.code)}</span><span>{esc(t.kind)}</span>'
            f'<span>今日 {used} 次{"（成功 %d）" % okn if used else ""}</span><span>{limit}</span>'
            f'<span>{"管理员" if t.min_role == "admin" else "所有成员"}</span></div></div>')
    body = ('<div class="card"><h2>工具</h2>'
            '<p class="muted">这里是平台的"能做的事"清单。内置工具由平台自己算，不调外部服务；'
            'http 类工具可以把外部端点挂进来。每次调用都记流水：谁调的、成没成、花了多久。</p></div>'
            + ("".join(cards) if cards else '<div class="card">还没有工具。</div>'))
    return render("工具", body, user, notice_from(request), "/tools")


def _tool_form_html(tool: "Tool") -> str:
    hints = {"project_code": "项目代号（留空用主项目）", "limit": "只抓前 N 只（排障用，留空=全抓）"}
    fields = ["project_code"]
    if tool.code == "fetch_daily":
        fields.append("limit")
    rows = "".join(
        f'<label style="display:block;margin:10px 0 4px">{esc(hints.get(f, f))}</label>'
        f'<input name="{f}" style="width:100%;padding:10px;border:1px solid #ccd;border-radius:8px">'
        for f in fields)
    return (f'<form onsubmit="return runTool(event)">{rows}'
            f'<button class="btn btn-green" style="width:100%;margin-top:14px">▶ 调用</button></form>'
            '<pre id="out" style="margin-top:14px;white-space:pre-wrap;background:#f7f9fc;'
            'padding:12px;border-radius:8px;min-height:40px"></pre>'
            '<script>'
            'async function runTool(e){e.preventDefault();'
            'const f=e.target;const d={};for(const i of f.querySelectorAll("input")){if(i.value)d[i.name]=i.value;}'
            'const o=document.getElementById("out");o.textContent="调用中…";'
            'const r=await fetch(location.pathname+"/run",{method:"POST",credentials:"same-origin",'
            'headers:{"content-type":"application/json"},body:JSON.stringify(d)});'
            'const j=await r.json().catch(()=>({error:"返回不是 JSON"}));'
            'o.textContent=(j.ok?"✅ ":"❌ ")+(j.output||j.error||"")+"\n\n耗时 "+(j.ms||0)+"ms";'
            'return false;}'
            '</script>')


@app.get("/tools/{code}", response_class=HTMLResponse)
async def tool_detail(request: Request, code: str, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    tool = db.query(Tool).filter(Tool.code == code).first()
    if not tool:
        raise HTTPException(status_code=404, detail="工具不存在")
    deny = tool_available(db, tool, user)
    used, okn = tool_day_usage(db, tool.id)
    runs = (db.query(ToolRun).filter(ToolRun.tool_id == tool.id)
            .order_by(ToolRun.id.desc()).limit(15).all())
    runs_html = "".join(
        f'<tr><td>{r.created_at.strftime("%m-%d %H:%M") if r.created_at else ""}</td>'
        f'<td>{esc(r.user_name or "")}</td><td>{"✅" if r.ok else "❌"}</td>'
        f'<td>{esc((r.output or r.error or "")[:80])}</td><td>{r.ms}ms</td></tr>' for r in runs)
    toggle = ("<button class=\"btn btn-ghost btn-sm\" onclick=\"act2()\">⏸ 停用</button>"
              if tool.enabled else "<button class=\"btn btn-ghost btn-sm\" onclick=\"act2()\">▶ 启用</button>")
    body = (
        f'<div class="card"><div class="row"><h2>{esc(tool.name)}</h2>'
        f'<span class="badge" style="background:{"#27ae60" if tool.enabled else "#95a5a6"}">'
        f'{"启用" if tool.enabled else "停用"}</span></div>'
        f'<p class="muted">{esc(tool.desc)}</p>'
        f'<div class="meta"><span>代号 {esc(tool.code)}</span><span>类型 {esc(tool.kind)}</span>'
        f'<span>今日 {used} 次 / 成功 {okn}</span>'
        f'<span>{"每日上限 %d" % tool.max_calls_per_day if tool.max_calls_per_day else "不限次"}</span>'
        f'<span>{"仅管理员" if tool.min_role == "admin" else "所有成员"}</span></div></div>'
        + (f'<div class="flash" style="background:#fdecea;border-color:#f0a8a2;color:#a3281c">⛔ {esc(deny)}</div>'
           if deny else f'<div class="card">{_tool_form_html(tool)}</div>')
        + f'<div class="card"><h3>最近 15 次调用</h3><table>'
          f'<tr><th>时间</th><th>谁</th><th>结果</th><th>输出/错误</th><th>耗时</th></tr>'
          f'{runs_html or "<tr><td colspan=5>还没人调过</td></tr>"}</table></div>'
        + f'<div class="card">{toggle}<p class="muted" style="font-size:13px">停用后按钮还在，但一调就被挡，'
          f'不会静默失败。</p></div>'
        + '<script>async function act2(){const r=await fetch(location.pathname+"/toggle",'
          '{method:"POST",credentials:"same-origin"});if(r.ok)location.reload();else alert("失败");}</script>')
    return render("工具 · " + tool.name, body, user, notice_from(request), "/tools")


def _tool_body_args(tool: "Tool", data: dict) -> dict:
    """只吃工具认识的参数，别把表单里的杂项塞进去（尤其是 _ 开头的）。"""
    ok_keys = {"project_code", "limit", "symbol", "n"}
    return {k: v for k, v in (data or {}).items() if k in ok_keys and v not in (None, "")}


@app.post("/tools/{code}/run")
async def tool_run(request: Request, code: str, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        raise HTTPException(status_code=401, detail="请先登录")
    tool = db.query(Tool).filter(Tool.code == code).first()
    if not tool:
        raise HTTPException(status_code=404, detail="工具不存在")
    try:
        data = await request.json()
    except Exception:
        data = {}
    if not isinstance(data, dict):
        data = {}
    res = run_tool(db, tool, user, _tool_body_args(tool, data))
    audit(db, user, "调用工具", "tool", tool.id, f"{tool.code} {'ok' if res.get('ok') else 'fail'}", request)
    sc = 200 if res.get("ok") else (403 if res.get("denied") else 400)
    return JSONResponse(res, status_code=sc)


@app.post("/tools/{code}/toggle")
async def tool_toggle(request: Request, code: str, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user or not is_admin(user):
        raise HTTPException(status_code=403, detail="只有管理员能启停工具")
    tool = db.query(Tool).filter(Tool.code == code).first()
    if not tool:
        raise HTTPException(status_code=404, detail="工具不存在")
    tool.enabled = not bool(tool.enabled)
    audit(db, user, "启停工具", "tool", tool.id, f"{code} → {tool.enabled}", request)
    log_message(db, "工具", f"工具「{tool.name}」已{'启用' if tool.enabled else '停用'}。", user)
    db.commit()
    return JSONResponse({"code": code, "enabled": bool(tool.enabled)})


@app.post("/admin/tools/import")
async def tool_import(request: Request, db: Session = Depends(get_db)):
    """v3.12：注册一个工具。接新工具不改核心 —— 只往表里写一行。"""
    user = get_user_optional(request, db)
    if not user or not is_admin(user):
        raise HTTPException(status_code=403, detail="只有管理员能注册工具")
    try:
        data = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="要 JSON")
    code = (data.get("code") or "").strip()
    if not code or not code.replace("_", "").replace("-", "").isalnum():
        raise HTTPException(status_code=400, detail="code 只能是小写字母数字与下划线")
    if db.query(Tool).filter(Tool.code == code).first():
        raise HTTPException(status_code=409, detail=f"工具 {code} 已存在")
    kind = (data.get("kind") or "http").strip()
    if kind not in ("builtin", "http"):
        raise HTTPException(status_code=400, detail="kind 只能是 builtin 或 http")
    if kind == "http":
        bad = _http_url_safe(data.get("endpoint") or "")
        if bad:
            raise HTTPException(status_code=400, detail=f"端点不合格：{bad}")
    t = Tool(code=code, name=(data.get("name") or code)[:60], kind=kind,
             builtin=(data.get("builtin") or code), endpoint=(data.get("endpoint") or ""),
             method=(data.get("method") or "POST").upper(),
             desc=data.get("desc") or "", config=json.dumps(data.get("config") or {}, ensure_ascii=False),
             min_role=("admin" if data.get("min_role") == "admin" else "user"),
             max_calls_per_day=max(0, int(data.get("max_calls_per_day") or 0)),
             version=str(data.get("version") or "1"), enabled=True)
    db.add(t)
    audit(db, user, "注册工具", "tool", None, code, request)
    db.commit()
    db.refresh(t)
    return JSONResponse({"id": t.id, "code": t.code, "kind": t.kind, "enabled": True}, status_code=201)


@app.get("/api/tools")
async def api_tools(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        raise HTTPException(status_code=401, detail="请先登录")
    out = []
    for t in db.query(Tool).order_by(Tool.code.asc()).all():
        used, okn = tool_day_usage(db, t.id)
        out.append({"code": t.code, "name": t.name, "kind": t.kind, "enabled": bool(t.enabled),
                    "min_role": t.min_role, "max_calls_per_day": t.max_calls_per_day,
                    "used_today": used, "ok_today": okn, "available": not tool_available(db, t, user)})
    return {"count": len(out), "items": out}


@app.post("/api/tools/{code}/run")
async def api_tool_run(request: Request, code: str, db: Session = Depends(get_db)):
    """手机端直接调：不改页面，一个 POST 就够。"""
    user = get_user_optional(request, db)
    if not user:
        raise HTTPException(status_code=401, detail="请先登录")
    tool = db.query(Tool).filter(Tool.code == code).first()
    if not tool:
        raise HTTPException(status_code=404, detail="工具不存在")
    try:
        data = await request.json()
    except Exception:
        data = {}
    if not isinstance(data, dict):
        data = {}
    res = run_tool(db, tool, user, _tool_body_args(tool, data))
    sc = 200 if res.get("ok") else (403 if res.get("denied") else 400)
    return JSONResponse(res, status_code=sc)


@app.get("/usage", response_class=HTMLResponse)
async def usage_page(request: Request, db: Session = Depends(get_db)):
    """v3.11：这张表回答"钱花哪儿了"，按引擎、按步骤、按天都拆开。"""
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    st = budget_status(db)
    rows = (db.query(TokenUsage.engine, func.sum(TokenUsage.total_tokens), func.count(TokenUsage.id))
            .group_by(TokenUsage.engine).all())
    by_engine = "".join(f"<tr><td>{esc(e or '—')}</td><td>{int(t or 0)}</td><td>{c}</td></tr>" for e, t, c in rows)
    rows2 = (db.query(TokenUsage.step, func.sum(TokenUsage.total_tokens), func.count(TokenUsage.id))
             .group_by(TokenUsage.step).order_by(func.sum(TokenUsage.total_tokens).desc()).limit(20).all())
    by_step = "".join(f"<tr><td>{esc(s or '—')}</td><td>{int(t or 0)}</td><td>{c}</td></tr>" for s, t, c in rows2)
    recent = (db.query(TokenUsage).order_by(TokenUsage.id.desc()).limit(20).all())
    rec = "".join(f"<tr><td>{r.created_at.strftime('%m-%d %H:%M') if r.created_at else ''}</td>"
                  f"<td>{esc(r.engine or '')}</td><td>{esc((r.step or '')[:28])}</td>"
                  f"<td>{r.total_tokens}</td><td>{'估' if r.estimated else '实'}</td></tr>" for r in recent)
    bar = ('<div class="card"><b>本月已用</b> ' + f"{st['used']} token" +
           (f" / 上限 {st['budget']}（剩 {st['remain']}）" if st['budget'] else "（未设上限，MONTHLY_TOKEN_BUDGET=0 表示不限）") +
           ('<div style="color:#e74c3c;margin-top:8px">已超上限，新的 AI 任务会被拦下。</div>' if st['blocked'] else '') +
           '</div>')
    tr = (db.query(ToolRun.tool_code, func.count(ToolRun.id),
                   func.sum(func.cast(ToolRun.ok, Integer)))
          .group_by(ToolRun.tool_code).all())
    by_tool = "".join(
        f"<tr><td>{esc(c or '—')}</td><td>{int(n or 0)}</td><td>{int(o or 0)}</td>"
        f"<td>{(int(o or 0) * 100 // int(n or 1))}%</td></tr>" for c, n, o in tr)
    body = (bar +
            '<div class="card"><h3>工具调用（全部时间）</h3>'
            '<table><tr><th>工具</th><th>次数</th><th>成功</th><th>成功率</th></tr>'
            + (by_tool or '<tr><td colspan=4>还没有工具调用</td></tr>') + '</table>'
            '<p style="color:#7f8c8d;font-size:13px">工具不花 token，但会花时间和外部配额，所以单独记一笔。</p></div>'
            '<div class="card"><h3>按引擎</h3><table><tr><th>引擎</th><th>token</th><th>次数</th></tr>'
            + (by_engine or '<tr><td colspan=3>还没有调用记录</td></tr>') + '</table></div>'
            '<div class="card"><h3>按步骤（前 20）</h3><table><tr><th>步骤</th><th>token</th><th>次数</th></tr>'
            + (by_step or '<tr><td colspan=3>还没有调用记录</td></tr>') + '</table></div>'
            '<div class="card"><h3>最近 20 次</h3><table><tr><th>时间</th><th>引擎</th><th>步骤</th><th>token</th><th>口径</th></tr>'
            + (rec or '<tr><td colspan=5>还没有调用记录</td></tr>') + '</table>'
            '<p style="color:#7f8c8d;font-size:13px">「实」= 接口返回了 usage；「估」= 接口没给，按字符估算（宁可高估）。</p></div>')
    return render("用量", body, user, notice_from(request), "/usage")


@app.get("/api/usage")
async def api_usage(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        raise HTTPException(status_code=401, detail="请先登录")
    st = budget_status(db)
    rows = (db.query(TokenUsage.engine, func.sum(TokenUsage.total_tokens))
            .group_by(TokenUsage.engine).all())
    return {"month": st, "by_engine": {e or "—": int(t or 0) for e, t in rows},
            "finance_cap": FINANCE_MAX_TOKENS, "fail_streak_limit": TASK_FAIL_STREAK_LIMIT}


@app.post("/tasks/{task_id}/reset")
async def reset_task(task_id: int, request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        raise HTTPException(status_code=401, detail="请先登录")
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    if not can_access(user, task):
        raise HTTPException(status_code=403, detail="无权操作该任务")
    if task.status == "completed":
        raise HTTPException(status_code=400, detail="已完成的任务不能重置")
    removed = db.query(SubTask).filter(SubTask.task_id == task_id).delete(synchronize_session=False)
    task.status = "pending"
    log_message(db, "任务重置", f"任务「{task.title}」重置为待处理，清空 {removed} 个子任务。", user, task_id)
    audit(db, user, "重置任务", "task", task_id, f"清空 {removed} 个子任务", request)
    db.commit()
    return JSONResponse({"message": "reset", "removed": removed})


@app.post("/tasks/{task_id}/rebuild")
async def rebuild_task(task_id: int, request: Request, bg: BackgroundTasks,
                       db: Session = Depends(get_db)):
    """v3.32：「重建」——老任务不动，另建一条同名任务并换一条路跑（流水线 ↔ 讨论）。
    以前想换模式只能删任务重建，产出和讨论记录全丢；现在老任务原样留着，方便前后对比。"""
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    old = db.query(Task).filter(Task.id == task_id).first()
    if not old:
        raise HTTPException(status_code=404, detail="任务不存在")
    if not can_access(user, old):
        raise HTTPException(status_code=403, detail="无权操作该任务")
    if pipeline_busy(task_id):
        return RedirectResponse(url=f"/tasks/{task_id}?err=原任务还在跑，等它跑完再重建", status_code=303)
    form = await request.form()
    want = "discussion" if (form.get("mode") or "").startswith("discuss") else "pipeline"
    mode_text = "讨论（各岗位上黑板、平台定稿）" if want == "discussion" else "6 步流水线"
    new = Task(title=old.title, description=old.description, status="pending",
               priority=old.priority or 1, created_by=user.id,
               project_id=old.project_id, mode="pipeline",
               dispatch_note=(f"[{now_bj():%m-%d %H:%M:%S}] 由任务 #{old.id} 重建，"
                              f"这次改走 {mode_text}"))
    db.add(new)
    db.commit()
    db.refresh(new)
    nid = new.id
    log_message(db, "任务重建", f"任务「{old.title}」由 #{old.id} 重建为 #{nid}，改走 {mode_text}。",
                user, nid)
    audit(db, user, "重建任务", "task", nid, f"源自 #{task_id}，模式 {want}", request)
    db.commit()
    # 直接开跑：复用派发/讨论本身的全套校验（预算、熔断、密钥、岗位齐全）
    try:
        if want == "discussion":
            await discuss_task(nid, request, bg, db)
        else:
            await dispatch_task(nid, request, bg, db)
    except HTTPException as e:
        return RedirectResponse(url=f"/tasks/{nid}?err=已重建，但没能立刻开跑：{e.detail}",
                                status_code=303)
    return RedirectResponse(url=f"/tasks/{nid}?ok=已重建并开始跑 {mode_text}", status_code=303)


@app.post("/tasks/{task_id}/delete")
async def delete_task(task_id: int, request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    if not can_access(user, task):
        return RedirectResponse(url="/tasks?err=无权删除该任务", status_code=303)
    title = task.title
    db.query(Message).filter(Message.task_id == task_id).delete(synchronize_session=False)
    db.delete(task)
    db.commit()
    log_message(db, "任务删除", f"任务「{title}」已被 {user.username} 删除。", user, None)
    audit(db, user, "删除任务", "task", task_id, title[:60], request)
    db.commit()
    return RedirectResponse(url="/tasks?ok=任务已删除", status_code=303)


# --------------------------------------------------------------------------- 消息
@app.get("/messages", response_class=HTMLResponse)
async def messages_page(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()

    task_id_raw = request.query_params.get("task_id") or ""
    try:
        task_id = int(task_id_raw)
    except ValueError:
        task_id = 0
    # v3.5：按语义分组筛选，避免 19 种类型堆成一长串按钮
    group = request.query_params.get("g") or ""
    if group not in MSG_GROUP_MAP:
        group = ""

    q = visible_messages_query(db, user)
    if task_id:
        q = q.filter(Message.task_id == task_id)
    if group:
        q = q.filter(Message.message_type.in_(MSG_GROUP_MAP[group]))
    msgs = q.order_by(Message.created_at.desc()).limit(80).all()

    unread = unread_count(db, user)
    cutoff = user.last_read_at

    items = ""
    for m in msgs:
        link = f'<a href="/tasks/{m.task_id}" style="color:#667eea">任务#{m.task_id}</a>' if m.task_id else ""
        sub = f'<span class="muted">子任务#{m.subtask_id}</span>' if m.subtask_id else ""
        is_new = cutoff is None or (m.created_at and m.created_at > cutoff)
        cls = "list-item unread" if is_new else "list-item"
        items += f"""
        <div class="{cls}">
          <div class="row"><span class="badge" style="background:#667eea">{esc(m.message_type or '')}</span>
          <span class="muted">{link} {sub} {m.created_at.strftime('%m-%d %H:%M:%S')}</span></div>
          <p style="margin-top:10px;line-height:1.7;color:#444">{esc(m.content or '')}</p>
        </div>
        """
    if not items:
        if task_id:
            items = '<div class="empty">这个任务还没有流水记录。</div>'
        elif group:
            items = '<div class="empty">这一类下还没有消息。</div>'
        else:
            items = '<div class="empty">还没有消息。创建并派发任务后，这里会记录每一步。</div>'

    scope = (f'<p class="muted">只看任务 #{task_id} · <a href="/messages" style="color:#667eea">看全部</a></p>'
             if task_id else "")
    tabs = "".join(
        f'<a class="btn btn-sm {"btn-blue" if group == key else "btn-ghost"}" href="/messages?'
        f'{"g=" + key if key else ""}{"&task_id=" + str(task_id) if task_id else ""}">{label}</a>'
        for key, label, _t in MSG_GROUPS
    )
    read_bar = ""
    if unread:
        read_bar = (
            f'<div class="warn" style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap">'
            f'<span>你有 <b>{unread}</b> 条未读</span>'
            f'<form method="post" action="/messages/read" style="margin:0">'
            f'<input type="hidden" name="task_id" value="{task_id}">'
            f'<input type="hidden" name="g" value="{esc(group)}">'
            f'<button class="btn btn-sm" type="submit">一键已读</button></form></div>'
        )
    body = (f'<h2 style="margin-bottom:10px;color:#2c3e50">消息记录</h2>{scope}'
            f'<div style="margin-bottom:14px">{tabs}</div>{read_bar}{items}')
    return render("消息", body, user, notice_from(request), "/messages", unread=unread)


@app.post("/messages/read")
async def messages_mark_read(request: Request, db: Session = Depends(get_db)):
    """一键已读：只推进 last_read_at 时间戳，不删不标记任何消息。"""
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    form = await request.form()
    back = "/messages"
    tid = (form.get("task_id") or "").strip()
    grp = (form.get("g") or "").strip()
    params = []
    if tid:
        params.append(f"task_id={url_quote(tid)}")
    if grp:
        params.append(f"g={url_quote(grp)}")
    if params:
        back += "?" + "&".join(params)
    back += ("&" if params else "?") + "ok=" + url_quote("已全部标为已读")
    user.last_read_at = datetime.now()
    audit(db, user, "消息已读", "message", None, "推进 last_read_at", request)
    db.commit()
    return RedirectResponse(url=back, status_code=303)


# --------------------------------------------------------------------------- 操作日志页（v3.5）
@app.get("/admin/audit", response_class=HTMLResponse)
async def admin_audit(request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    action = (request.query_params.get("action") or "").strip()
    who = (request.query_params.get("who") or "").strip()
    try:
        page = max(1, int(request.query_params.get("page") or 1))
    except ValueError:
        page = 1

    q = db.query(AuditLog)
    if action:
        q = q.filter(AuditLog.action == action)
    if who:
        q = q.filter(AuditLog.actor_name.like(f"%{who}%"))
    total = q.count()
    size = 20
    pages = max(1, (total + size - 1) // size)
    page = min(page, pages)
    rows = q.order_by(AuditLog.created_at.desc(), AuditLog.id.desc()) \
            .offset((page - 1) * size).limit(size).all()

    body_rows = ""
    for r in rows:
        target = f"{esc(r.target_type)}#{r.target_id}" if r.target_type else ""
        detail = f'<span class="muted"> · {esc((r.detail or "")[:160])}</span>' if r.detail else ""
        ip = f'<span class="when">{esc(r.ip or "")}</span>' if r.ip else ""
        body_rows += (
            f'<div class="audit-row"><span class="when">{r.created_at.strftime("%m-%d %H:%M:%S")}</span> '
            f'<span class="who">{esc(r.actor_name or "-")}</span> '
            f'<span class="act">{esc(r.action)}</span> '
            f'<span class="muted">{target}</span>{detail} {ip}</div>'
        )
    if not body_rows:
        body_rows = '<div class="empty">还没有操作记录。登录、建任务、派发、导出都会记一笔。</div>'

    actions = [a for (a,) in db.query(AuditLog.action).distinct().order_by(AuditLog.action).all()]
    opts = '<option value="">全部动作</option>' + "".join(
        f'<option value="{esc(a)}"{" selected" if a == action else ""}>{esc(a)}</option>' for a in actions
    )
    pager = ""
    if pages > 1:
        base = f"/admin/audit?action={url_quote(action)}&who={url_quote(who)}"
        pager = '<div class="pager">'
        if page > 1:
            pager += f'<a class="btn btn-ghost btn-sm" href="{base}&page={page - 1}">上一页</a>'
        pager += f'<span class="muted" style="align-self:center">第 {page}/{pages} 页</span>'
        if page < pages:
            pager += f'<a class="btn btn-ghost btn-sm" href="{base}&page={page + 1}">下一页</a>'
        pager += "</div>"

    body = f"""
    <div class="row" style="margin-bottom:14px">
      <h2 style="color:#2c3e50">操作日志（{total}）</h2>
      <a href="/export/tasks.csv" class="btn btn-ghost btn-sm">导出任务 CSV</a>
    </div>
    <p class="muted" style="margin-bottom:14px">只增不改，没有删除入口。记录谁在什么时候做了什么、来自哪个 IP。</p>
    <form method="get" action="/admin/audit" class="card" style="padding:18px;margin-bottom:16px">
      <div class="grid" style="margin:0">
        <div><label>动作</label><select name="action">{opts}</select></div>
        <div><label>操作者</label><input name="who" value="{esc(who)}" placeholder="用户名关键词"></div>
        <div style="display:flex;align-items:flex-end"><button class="btn btn-sm" type="submit">筛选</button></div>
      </div>
    </form>
    <div class="card">{body_rows}</div>
    {pager}
    """
    return render("操作日志", body, me, notice_from(request), "/admin/audit")


# --------------------------------------------------------------------------- 导出（v3.5）
def _export_tasks(db: Session, user: User):
    q = db.query(Task) if is_admin(user) else db.query(Task).filter(Task.created_by == user.id)
    return q.order_by(Task.id.asc()).all()


def _task_brief(db: Session, t: Task) -> dict:
    subs = db.query(SubTask).filter(SubTask.task_id == t.id).order_by(SubTask.id.asc()).all()
    return {
        "id": t.id,
        "title": t.title,
        "description": t.description or "",
        "status": t.status,
        "status_text": TASK_STATUS_TEXT.get(t.status, t.status),
        "priority": t.priority,
        "created_by": t.created_by,
        "created_at": t.created_at.strftime("%Y-%m-%d %H:%M:%S") if t.created_at else "",
        "completed_at": t.completed_at.strftime("%Y-%m-%d %H:%M:%S") if t.completed_at else "",
        "subtask_total": len(subs),
        "subtask_done": sum(1 for s in subs if s.status == "completed"),
        "subtask_failed": sum(1 for s in subs if s.status == "failed"),
        "subtasks": [
            {
                "id": s.id, "title": s.title, "status": s.status,
                "agent_id": s.assigned_to, "provider": s.provider,
                "retry_count": s.retry_count,
                "result": s.result or "",
                "error_message": s.error_message or "",
                "started_at": s.started_at.strftime("%Y-%m-%d %H:%M:%S") if s.started_at else "",
                "completed_at": s.completed_at.strftime("%Y-%m-%d %H:%M:%S") if s.completed_at else "",
            }
            for s in subs
        ],
        "result": t.result or "",
    }


@app.get("/export/tasks.json")
async def export_tasks_json(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    tasks = _export_tasks(db, user)
    payload = {
        "exported_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S UTC"),
        "exported_by": user.username,
        "scope": "全部用户" if is_admin(user) else "仅本人",
        "version": APP_VERSION,
        "tasks": [_task_brief(db, t) for t in tasks],
    }
    audit(db, user, "导出", "export", None, f"JSON {len(tasks)} 条任务", request)
    db.commit()
    data = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
    fname = f"aigos-tasks-{datetime.now().strftime('%Y%m%d-%H%M%S')}.json"
    return StreamingResponse(io.BytesIO(data), media_type="application/json",
                             headers={"Content-Disposition": f'attachment; filename="{fname}"'})


@app.get("/export/tasks.csv")
async def export_tasks_csv(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    tasks = _export_tasks(db, user)
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["任务ID", "标题", "状态", "优先级", "创建人ID", "创建时间", "完成时间",
                "子任务总数", "已完成", "失败", "任务汇总结果"])
    for t in tasks:
        b = _task_brief(db, t)
        w.writerow([b["id"], b["title"], b["status_text"], b["priority"], b["created_by"],
                    b["created_at"], b["completed_at"], b["subtask_total"], b["subtask_done"],
                    b["subtask_failed"], (b["result"] or "")[:2000]])
    audit(db, user, "导出", "export", None, f"CSV {len(tasks)} 条任务", request)
    db.commit()
    data = ("\ufeff" + buf.getvalue()).encode("utf-8")   # BOM：Excel 直接打开不乱码
    fname = f"aigos-tasks-{datetime.now().strftime('%Y%m%d-%H%M%S')}.csv"
    return StreamingResponse(io.BytesIO(data), media_type="text/csv; charset=utf-8",
                             headers={"Content-Disposition": f'attachment; filename="{fname}"'})


# --------------------------------------------------------------------------- 看板（v3.6）
BOARD_COLS = [("pending", "待处理", "#f39c12"),
              ("dispatched", "已派发", "#3498db"),
              ("completed", "已完成", "#27ae60")]


@app.get("/board", response_class=HTMLResponse)
async def board_page(request: Request, db: Session = Depends(get_db)):
    """三列视图。手机上没有拖拽（误触代价太大），每张卡给一个显式按钮。"""
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    q = db.query(Task) if is_admin(user) else db.query(Task).filter(Task.created_by == user.id)
    tasks = q.order_by(Task.priority.desc(), Task.created_at.desc()).limit(200).all()

    buckets = {k: [] for k, _l, _c in BOARD_COLS}
    for t in tasks:
        if t.status in buckets:
            buckets[t.status].append(t)

    cols_html = ""
    for key, label, color in BOARD_COLS:
        items = buckets[key]
        cards = ""
        for t in items[:40]:
            subs = db.query(SubTask).filter(SubTask.task_id == t.id).all()
            done = sum(1 for s in subs if s.status == "completed")
            fail = sum(1 for s in subs if s.status == "failed")
            pct = int(done / len(subs) * 100) if subs else 0
            chips = f'<span class="badge" style="background:#e74c3c">失败 {fail}</span> ' if fail else ""
            btn = ""
            if key == "completed":
                btn = (f'<form method="post" action="/tasks/{t.id}/status" style="margin:6px 0 0">'
                       f'<input type="hidden" name="status" value="pending">'
                       f'<button class="btn btn-ghost btn-sm" type="submit">重新打开</button></form>')
            elif not subs or done == len(subs):
                btn = (f'<form method="post" action="/tasks/{t.id}/status" style="margin:6px 0 0">'
                       f'<input type="hidden" name="status" value="completed">'
                       f'<button class="btn btn-green btn-sm" type="submit">标记完成</button></form>')
            cards += f"""
            <div class="board-card">
              <a class="t" href="/tasks/{t.id}">{esc(t.title)}</a>
              <div class="progress" style="margin:6px 0 6px"><i style="width:{pct}%"></i></div>
              <div class="tiny">{chips}子任务 {done}/{len(subs)} · {'⭐' * (t.priority or 1)} · {t.created_at.strftime('%m-%d %H:%M')}</div>
              {btn}
            </div>
            """
        if not cards:
            cards = '<p class="tiny" style="padding:10px 2px">这一列是空的</p>'
        cols_html += (f'<div class="board-col"><h3>{label}<span>{len(items)}</span></h3>'
                      f'{cards}</div>')

    body = f"""
    <div class="row" style="margin-bottom:14px">
      <h2 style="color:#2c3e50">任务看板（{len(tasks)}）</h2>
      <a href="/tasks" class="btn btn-ghost btn-sm">列表视图</a>
    </div>
    <p class="muted" style="margin-bottom:14px">「已派发」= 子任务已生成。点卡片标题进详情，子任务状态在那里改。</p>
    <div class="board">{cols_html}</div>
    """
    return render("看板", body, user, notice_from(request), "/board",
                  unread=unread_count(db, user))


@app.post("/tasks/{task_id}/status")
async def set_task_status(task_id: int, request: Request, db: Session = Depends(get_db)):
    """任务级状态切换。只允许 pending ⇄ completed；派发态由派发动作自己写入。"""
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    if not can_access(user, task):
        return RedirectResponse(url="/board?err=无权操作该任务", status_code=303)
    form = await request.form()
    want = (form.get("status") or "").strip()
    if want not in ("pending", "completed"):
        return RedirectResponse(url="/board?err=只能切到待处理或已完成", status_code=303)
    if want == "completed":
        subs = db.query(SubTask).filter(SubTask.task_id == task_id).all()
        undone = [s for s in subs if s.status != "completed"]
        if undone:
            return RedirectResponse(
                url=f"/board?err=还有 {len(undone)} 个子任务没完成，先跑完再标完成", status_code=303)
        task.status = "completed"
        task.completed_at = datetime.now()
    else:
        task.status = "pending"
        task.completed_at = None
    log_message(db, "任务状态", f"任务「{task.title}」被 {user.username} 标为「{TASK_STATUS_TEXT[want]}」。",
                user, task_id)
    audit(db, user, "改任务状态", "task", task_id, TASK_STATUS_TEXT[want], request)
    db.commit()
    if want == "completed":
        _settle_task_to_project(db, task)
        db.commit()
    return RedirectResponse(url=f"/board?ok=已标为{TASK_STATUS_TEXT[want]}", status_code=303)


# --------------------------------------------------------------------------- 统计（v3.6）
@app.get("/stats", response_class=HTMLResponse)
async def stats_page(request: Request, db: Session = Depends(get_db)):
    user = get_user_optional(request, db)
    if not user:
        return goto_login()
    tq = db.query(Task) if is_admin(user) else db.query(Task).filter(Task.created_by == user.id)
    tasks = tq.order_by(Task.id).all()
    total = len(tasks)
    by_status = {k: sum(1 for t in tasks if t.status == k) for k, _l, _c in BOARD_COLS}

    ids = [t.id for t in tasks]
    subs = db.query(SubTask).filter(SubTask.task_id.in_(ids)).all() if ids else []
    sub_done = sum(1 for s in subs if s.status == "completed")
    sub_fail = sum(1 for s in subs if s.status == "failed")
    sub_run = sum(1 for s in subs if s.status == "in_progress")
    retry_total = sum(int(s.retry_count or 0) for s in subs)
    ai_calls = sum(1 for s in subs if s.provider)      # 真正调用过引擎的步骤数
    ai_fail_msgs = 0
    if ids:
        ai_fail_msgs = db.query(Message).filter(Message.message_type == "AI 失败",
                                                Message.task_id.in_(ids)).count()

    # 平均耗时：只算已完成且两头都有时间的任务
    spans = [(t.completed_at - t.created_at).total_seconds() for t in tasks
             if t.status == "completed" and t.completed_at and t.created_at]
    avg_secs = int(sum(spans) / len(spans)) if spans else 0
    if avg_secs >= 3600:
        avg_text = f"{avg_secs // 3600} 小时 {(avg_secs % 3600) // 60} 分"
    elif avg_secs >= 60:
        avg_text = f"{avg_secs // 60} 分 {avg_secs % 60} 秒"
    else:
        avg_text = f"{avg_secs} 秒" if spans else "-"
    rate = f"{int(by_status['completed'] / total * 100)}%" if total else "0%"

    # 按引擎：谁跑了多少步、失败几步
    eng = {}
    for s in subs:
        name = s.provider or "（未调用）"
        row = eng.setdefault(name, {"steps": 0, "failed": 0})
        row["steps"] += 1
        if s.status == "failed":
            row["failed"] += 1
    eng_rows = ""
    for name, row in sorted(eng.items(), key=lambda kv: -kv[1]["steps"]):
        display = ai_engine.SPECS.get(name, {}).get("display", name)
        eng_rows += (f"<tr><td>{esc(display)}</td><td>{row['steps']}</td>"
                     f"<td>{row['failed']}</td></tr>")
    if not eng_rows:
        eng_rows = '<tr><td colspan="3" class="muted">还没有子任务</td></tr>'

    # 近 7 天新建任务数
    today = datetime.now().date()
    days = [(today - timedelta(days=i)) for i in range(6, -1, -1)]
    daily = {d: 0 for d in days}
    for t in tasks:
        if t.created_at and t.created_at.date() in daily:
            daily[t.created_at.date()] += 1
    peak = max(daily.values()) or 1
    day_rows = ""
    for d in days:
        n = daily[d]
        width = int(n / peak * 100)
        day_rows += (f'<div class="bar-row"><span class="lbl">{d.strftime("%m-%d")}</span>'
                     f'<span class="track"><i style="width:{width}%"></i></span>'
                     f'<span class="num">{n}</span></div>')

    body = f"""
    <div class="row" style="margin-bottom:14px">
      <h2 style="color:#2c3e50">统计（{"全部用户" if is_admin(user) else "仅你自己"}）</h2>
      <a href="/export/tasks.csv" class="btn btn-ghost btn-sm">导出 CSV</a>
    </div>
    <div class="grid">
      <div class="stat"><b>{total}</b><span>任务总数</span></div>
      <div class="stat" style="border-left-color:#27ae60"><b>{by_status['completed']}</b><span>已完成</span></div>
      <div class="stat" style="border-left-color:#3498db"><b>{by_status['dispatched']}</b><span>已派发</span></div>
      <div class="stat" style="border-left-color:#f39c12"><b>{by_status['pending']}</b><span>待处理</span></div>
      <div class="stat" style="border-left-color:#9b59b6"><b>{rate}</b><span>完成率</span></div>
      <div class="stat" style="border-left-color:#16a085"><b>{avg_text}</b><span>平均耗时（建单→完成）</span></div>
    </div>
    <div class="grid">
      <div class="stat"><b>{len(subs)}</b><span>子任务总数</span></div>
      <div class="stat" style="border-left-color:#27ae60"><b>{sub_done}</b><span>步骤完成</span></div>
      <div class="stat" style="border-left-color:#e74c3c"><b>{sub_fail}</b><span>步骤失败</span></div>
      <div class="stat" style="border-left-color:#3498db"><b>{sub_run}</b><span>正在执行</span></div>
      <div class="stat" style="border-left-color:#8e44ad"><b>{ai_calls}</b><span>AI 实际调用</span></div>
      <div class="stat" style="border-left-color:#e67e22"><b>{retry_total}</b><span>重试次数</span></div>
    </div>
    <div class="card">
      <h3>按引擎分布</h3>
      <p class="muted" style="margin-bottom:10px">「AI 失败流水 {ai_fail_msgs} 条」= 消息表里 AI 失败记录数（含重试尝试）。</p>
      <table class="simple"><tr><th>引擎</th><th>步骤数</th><th>失败</th></tr>{eng_rows}</table>
    </div>
    <div class="card">
      <h3>近 7 天新建任务</h3>
      {day_rows}
    </div>
    """
    return render("统计", body, user, notice_from(request), "/stats",
                  unread=unread_count(db, user))


# --------------------------------------------------------------------------- 用户管理（v3.1）
def admin_gate(request: Request, db: Session):
    """返回 (user, None) 或 (None, 重定向)。"""
    user = get_user_optional(request, db)
    if not user:
        return None, goto_login()
    if not is_admin(user):
        return None, RedirectResponse(url="/?err=仅管理员可访问用户管理", status_code=303)
    return user, None


def count_admins(db: Session) -> int:
    return db.query(User).filter(User.role == "admin").count()


AI_ENGINE_HELP = """
<p class="muted">密钥只从 Railway 的环境变量读，<b>不写进数据库、不写进仓库</b>。配好后点「测试」验证一次连通。</p>
"""


@app.get("/admin/providers", response_class=HTMLResponse)
async def admin_providers(request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    rows = ""
    # 已配置的排前面，免得 18 家里找自己配的那家要翻页
    order = sorted(ai_engine.SPECS, key=lambda n: (not ai_engine.configured(n), n))
    for name in order:
        st = ai_engine.status_of(name)
        ok = st["configured"]
        if st.get("muted"):
            badge = ('<span class="badge" style="background:#7f8c8d">⏸ 已停用</span>')
        elif ok:
            badge = '<span class="badge" style="background:#27ae60">已配置</span>'
        else:
            badge = '<span class="badge" style="background:#e67e22">未配置</span>'
        # v3.55：停用但保留密钥 —— 密钥一个字都没动，只是不选它、不回退到它
        mute_note = (f'<br><span style="color:#7f8c8d;font-size:12px">已停用：{esc(st.get("muted_reason") or "手动停用")}'
                     f'（密钥仍保留，随时可再启用）</span>') if st.get("muted") else ''
        if st.get("muted"):
            mute_btn = (f'<form method="post" action="/admin/engines/{esc(st["name"])}/mute" style="margin-top:6px">'
                        f'<input type="hidden" name="on" value="0">'
                        f'<button class="btn btn-sm" style="background:#27ae60">▶︎ 重新启用</button></form>')
        else:
            mute_btn = (f'<form method="post" action="/admin/engines/{esc(st["name"])}/mute" style="margin-top:6px">'
                        f'<input type="hidden" name="on" value="1">'
                        f'<input name="reason" placeholder="停用原因（选填，如：旧 Key 已过期）" '
                        f'style="width:100%;margin-bottom:4px;padding:6px;border-radius:8px;border:1px solid #ddd">'
                        f'<button class="btn btn-sm" style="background:#7f8c8d">⏸ 停用（保留 Key）</button></form>')
        rows += f"""
        <tr>
          <td><strong>{esc(st['display'])}</strong><br><span class="muted">{esc(st['name'])}</span></td>
          <td>{badge}{mute_note}<br><span class="muted">{esc(st['key_env'])}</span><br>
              <span class="muted">{esc(st['key_hint'])}</span></td>
          <td><span class="muted">{esc(st['model'])}</span>
              {('<br><span class="muted">' + esc(st['model_hint']) + '</span>') if st.get('model_hint') and not ok else ''}
              <br><span class="muted">覆盖：{esc(st['name']).upper()}_MODEL</span></td>
          <td><span class="muted" style="word-break:break-all">{esc(st['base'])}</span><br>
              <span class="muted">{esc(st['strengths'])}</span></td>
          <td>
            <form method="post" action="/admin/providers/{esc(st['name'])}/test" style="display:inline">
              <button class="btn btn-sm" style="background:#3498db">测试</button>
            </form>
            <details style="margin-top:6px">
              <summary style="cursor:pointer;font-size:13px;color:#2c3e50">填 Key / 换 Key</summary>
              <form method="post" action="/admin/providers/{esc(st['name'])}/key">
                <input name="api_key" type="password" placeholder="粘这一家的 Key"
                       style="width:100%;margin:6px 0;padding:8px;border-radius:8px;border:1px solid #ddd">
                <button class="btn btn-sm" style="background:#27ae60">加密保存并试一次</button>
              </form>
            </details>
            {mute_btn}
          </td>
        </tr>
        """
    opts = "".join(f'<option value="{k}">{esc(v["display"])}</option>' for k, v in ai_engine.SPECS.items())
    bind_rows = ""
    for a in db.query(Agent).order_by(Agent.id).all():
        cur = a.provider or ""
        sel = f'<select name="provider" style="padding:8px;border-radius:8px;border:1px solid #ddd">'
        sel += f'<option value=""{" selected" if not cur else ""}>未绑定</option>'
        for k, v in ai_engine.SPECS.items():
            sel += f'<option value="{k}"{" selected" if cur == k else ""}>{esc(v["display"])}</option>'
        sel += "</select>"
        # v3.54：绑了但没配 Key = 派单时直接失败。以前页面看不出来，现在标红说清楚。
        if cur and ai_engine.is_muted(cur):
            warn = (f'<div style="color:#e74c3c;font-size:12px;margin-top:4px">'
                    f'⚠️ 绑的「{esc(ai_engine.SPECS.get(cur, {}).get("display", cur))}」已停用，'
                    f'派单到这步会失败；先在上面把这家重新启用，或改成「未绑定」走主备池</div>')
        elif cur and not ai_engine.configured(cur):
            warn = (f'<div style="color:#e74c3c;font-size:12px;margin-top:4px">'
                    f'⚠️ 绑的「{esc(ai_engine.SPECS.get(cur, {}).get("display", cur))}」还没有可用密钥，'
                    f'派单到这步会失败；去上面那张表给这家填 Key，或先改成「未绑定」走主备池</div>')
        elif not cur:
            warn = ('<div class="muted" style="font-size:12px;margin-top:4px">'
                    '未绑定 → 按主备顺序自动选（豆包优先，GLM 兜底）</div>')
        else:
            warn = f'<div class="muted" style="font-size:12px;margin-top:4px">✅ {esc(cur)} 已配置</div>'
        bind_rows += f"""
        <tr>
          <td><strong>{esc(a.name)}</strong><br><span class="muted">{esc(a.role)}</span></td>
          <td><form method="post" action="/admin/agents/{a.id}/provider" style="display:flex;gap:8px;align-items:center">
              {sel}<button class="btn btn-sm" style="background:#3498db">保存</button></form>{warn}</td>
        </tr>
        """
    bound = "，".join(
        f"{a.name}→{ai_engine.SPECS.get(a.provider or '', {}).get('display', a.provider or '未绑定')}"
        for a in db.query(Agent).order_by(Agent.id).all()
    )
    body = f"""
    <h2 style="margin-bottom:8px;color:#2c3e50">AI 引擎</h2>
    {AI_ENGINE_HELP}
    <p class="muted">当前绑定：{esc(bound)}</p>
    <p class="muted">并发上限：<b>{AI_MAX_CONCURRENT_TASKS}</b> 个任务同时执行（变量 <code>AI_MAX_CONCURRENT_TASKS</code> 可改）；
      此刻运行中 <b>{len(PIPELINE_RUNNING)}</b>，排队 <b>{len(PIPELINE_WAITING)}</b>。一行 6 步，按顺序串行调用。</p>
    <h3 style="margin:16px 0 8px;color:#2c3e50">员工 → 引擎绑定</h3>
    <p class="muted">哪一步用哪家，在这里改。改完保存即生效（只影响之后派发的任务）。
      标红的岗位是「绑了一个还没配密钥的引擎」，派单到那步必失败。</p>
    <form method="post" action="/admin/agents/unbind-unconfigured" style="margin:0 0 10px">
      <button class="btn btn-ghost btn-sm">🧹 把标红的岗位一键改成未绑定（走主备池）</button>
    </form>
    <table class="table"><thead><tr><th>员工</th><th>使用引擎</th></tr></thead><tbody>{bind_rows}</tbody></table>
    <table class="table">
      <thead><tr><th>引擎</th><th>密钥</th><th>模型</th><th>接口</th><th>操作</th></tr></thead>
      <tbody>{rows}</tbody>
    </table>
    <p class="muted">「⏸ 停用（保留 Key）」是路由级开关：密钥原样留着（环境变量里的也不动），
      只是平台不再选这家、回退时也跳过它。旧 Key 想作废又不想回 Railway 删变量时用它。</p>
    <p class="muted" style="margin-top:14px">各家默认模型名会随厂商下线而失效（例：星火 generalv3.5、Grok grok-2、Gemini 1.5 均已停服）。
      调用报 4xx 说模型不存在时，用 <code>名字_MODEL</code> 换成你账号里可用的模型名即可，不用改代码。</p>
    <p class="muted">Railway → Variables 里加：<code>DEEPSEEK_API_KEY</code>、<code>DOUBAO_API_KEY</code>、<code>KIMI_API_KEY</code> 等；
    豆包还需要把 Ark 控制台的推理接入点 ID 设到 <code>DOUBAO_MODEL</code>。改完 Railway 会重启一次，密钥即生效。</p>
    """
    total, live = len(ai_engine.SPECS), len(ai_engine.any_configured())
    body = (f'<p class="muted">共 <b>{total}</b> 家引擎，已配置 <b>{live}</b> 家。'
            f'配了几家就能用几家；一个都没配时派发只建子任务、不自动调 AI。'
            f'密钥只从环境变量读，不入库、不落盘。</p>') + body
    return render("AI 引擎", body, me, notice_from(request), "/admin/providers")


@app.post("/admin/agents/{agent_id}/provider")
async def admin_bind_agent(agent_id: int, request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    agent = db.query(Agent).filter(Agent.id == agent_id).first()
    if not agent:
        return RedirectResponse(url="/admin/providers?err=员工不存在", status_code=303)
    form = await request.form()
    provider = (form.get("provider") or "").strip()
    if provider and provider not in ai_engine.SPECS:
        return RedirectResponse(url="/admin/providers?err=未知引擎", status_code=303)
    agent.provider = provider or None
    log_message(db, "引擎绑定", f"管理员「{me.username}」把「{agent.name}」的引擎改为 {provider or '未绑定'}。", me)
    audit(db, me, "绑定引擎", "agent", agent.id, f"{agent.name} → {provider or '未绑定'}", request)
    db.commit()
    tip = f"「{agent.name}」已切到 {ai_engine.SPECS.get(provider, {}).get('display', '未绑定')}"
    return RedirectResponse(url="/admin/providers?ok=" + url_quote(tip), status_code=303)


@app.post("/admin/providers/{name}/test")
async def admin_test_provider(name: str, request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    try:
        text = await ai_engine.chat(name, "只回四个字：连接正常", "你是连通性测试助手。")
        msg = f"{ai_engine.SPECS[name]['display']} 连通正常，返回：{text.strip()[:40]}"
        log_message(db, "AI 测试", f"管理员「{me.username}」测试 {name}：成功。", me)
        db.commit()
        return RedirectResponse(url="/admin/providers?ok=" + url_quote(msg), status_code=303)
    except ai_engine.AIError as e:
        log_message(db, "AI 测试", f"管理员「{me.username}」测试 {name}：失败 {e}", me)
        db.commit()
        return RedirectResponse(url="/admin/providers?err=" + url_quote(str(e)[:160]), status_code=303)


# --------------------------------------------------------------------------- v3.47 自主接入
RADAR_HELP = """
<div class="card" style="border-left:4px solid #6366f1">
  <details>
  <summary style="cursor:pointer;font-weight:700;color:#2c3e50">
    这份功能能做到什么、做不到什么（点开看，手机上默认收起）</summary>
  <p class="muted">这一版接的是「<b>OpenAI 兼容协议</b>」的服务——市面上绝大多数新 AI（Cursor、Replit、
  各类中转网关、自建 Ollama、公司内网）都按这个协议给接口，所以不用为每家写一个适配器。</p>
  <table class="table" style="margin-top:6px">
    <tr><th style="width:38%">能做到</th><th>怎么做的</th></tr>
    <tr><td>登记候选（名称 / 厂商 / 文档地址）</td><td>AI 雷达台账，状态机 待评估 → 已评估 → 已接入 / 已拒绝</td></tr>
    <tr><td>读官方文档、抽出接入参数</td><td>平台抓文档正文 → 用你已配的引擎抽成结构化 JSON（认证方式 / base_url / 模型名 / 是否兼容）</td></tr>
    <tr><td>填 Key 就生效，不用重启</td><td>密钥加密入库 → 运行时注册进引擎表，主备池立刻能看到</td></tr>
    <tr><td>真调用验证</td><td>发一条真请求：通 → 记 verified_at；401/404/超时 → 原话写进 last_error</td></tr>
    <tr><td>绑定岗位、纳入主备</td><td>接入时可直接把它设成某个岗位的主选引擎</td></tr>
    <tr><td>停用 / 删除</td><td>停用即从主备池摘掉；删除连密钥一起清</td></tr>
  </table>
  <h3 style="margin-top:14px">做不到的（不假装有）</h3>
  <table class="table">
    <tr><td style="width:38%">自动发现新 AI（RSS / Hacker News 每日扫）</td>
        <td class="muted">平台没有搜索/资讯源，抓别人站点也不稳。现在是<b>你给名字和文档地址</b>，平台负责后面的活。</td></tr>
    <tr><td>生成 Python 适配器文件写进 app/ai_engines/</td>
        <td class="muted">容器文件系统重启即丢，写了等于没写；且生产链内不允许自动改代码。改为「数据驱动注册」。</td></tr>
    <tr><td>OAuth / 需要浏览器授权的厂商</td>
        <td class="muted">只支持 API Key（Bearer）。要 OAuth 的先去厂商后台换一个 Key。</td></tr>
    <tr><td>自动申请免费额度</td>
        <td class="muted">申请要过人家的注册和验证码，平台替不了。</td></tr>
  </table>
  </details>
</div>
"""

# v3.48：手机端手打 base_url 太长，给一份「常见服务预置」，选一下就填好四个格子。
SERVICE_PRESETS = {
    "openrouter": {"display": "OpenRouter", "engine": "openrouter",
                   "base": "https://openrouter.ai/api/v1",
                   "model": "~anthropic/claude-sonnet-latest",
                   "doc": "https://openrouter.ai/docs/quickstart"},
    "deepseek": {"display": "DeepSeek", "engine": "deepseek",
                 "base": "https://api.deepseek.com/v1", "model": "deepseek-chat",
                 "doc": "https://platform.deepseek.com/api-docs"},
    "kimi": {"display": "Kimi", "engine": "kimi",
             "base": "https://api.moonshot.cn/v1", "model": "kimi-k2.6",
             "doc": "https://platform.moonshot.cn/docs"},
    "qwen": {"display": "通义千问", "engine": "qwen",
             "base": "https://dashscope.aliyuncs.com/compatible-mode/v1", "model": "qwen-turbo",
             "doc": "https://help.aliyun.com/zh/model-studio/"},
    "siliconflow": {"display": "硅基流动", "engine": "siliconflow",
                    "base": "https://api.siliconflow.cn/v1",
                    "model": "deepseek-ai/DeepSeek-V4-Flash",
                    "doc": "https://docs.siliconflow.cn/"},
    "groq": {"display": "Groq", "engine": "groq", "base": "https://api.groq.com/openai/v1",
             "model": "openai/gpt-oss-120b", "doc": "https://console.groq.com/docs"},
}
def _preset_options() -> str:
    """预置下拉的 option。单独拼，别在 f-string 里塞带引号的 JSON（旧 Python 会语法报错）。"""
    out = ""
    for key, v in SERVICE_PRESETS.items():
        payload = json.dumps({"display": v["display"], "engine": v["engine"],
                              "base": v["base"], "model": v["model"]}, ensure_ascii=False)
        payload = payload.replace("'", "&#39;")
        out += ('<option value=\'' + payload + '\'>' + esc(v["display"]) + " — "
                + esc(v["base"]) + "</option>")
    return out


def _doc_options() -> str:
    return "".join(f'<option value="{esc(v["doc"])}">{esc(v["display"])} 文档 · {esc(v["doc"])}</option>'
                   for v in SERVICE_PRESETS.values())


DOC_JS = """
<script>
function fillDoc(sel) {
  var box = document.getElementById('docUrl');
  if (box && sel.value) box.value = sel.value;
}
</script>
"""


PRESET_JS = """
<script>
function applyPreset(sel) {
  var f = sel.closest('form'); if (!f) return;
  var p = JSON.parse(sel.value || '{}');
  ['engine_name','display','base_url','model'].forEach(function (k) {
    var key = {engine_name:'engine',display:'display',base_url:'base',model:'model'}[k];
    if (f.elements[k] && p[key]) f.elements[k].value = p[key];
  });
}
</script>
"""

PASTE_JS = """
<script>
async function pasteKey() {
  var box = document.getElementById('apiKeyBox');
  if (!box) return;
  try {
    var t = await navigator.clipboard.readText();
    if (t) { box.value = t.trim(); box.focus(); return; }
  } catch (e) {}
  box.focus(); box.select();
  alert('浏览器没给剪贴板权限：长按输入框选「粘贴」也一样。');
}
</script>
"""


def _fernet():
    """用 JWT_SECRET 派生加密密钥。换过 JWT_SECRET，旧密文就解不开了 —— 这是有意的。"""
    import base64
    import hashlib
    from cryptography.fernet import Fernet
    raw = (os.getenv("JWT_SECRET") or "").strip()
    if not raw:
        raise ValueError("没有 JWT_SECRET，无法加密保存密钥")
    return Fernet(base64.urlsafe_b64encode(hashlib.sha256(("aigos-key:" + raw).encode()).digest()))


def enc_secret(plain: str) -> str:
    return _fernet().encrypt((plain or "").encode()).decode()


def dec_secret(token: str) -> str:
    if not (token or "").strip():
        return ""
    try:
        return _fernet().decrypt((token or "").encode()).decode()
    except Exception:
        raise ValueError("密钥解不开（JWT_SECRET 可能换过），请重新登记这一家的密钥")


def _load_dynamic_engines() -> int:
    """启动时把库里启用的引擎注册进 ai 模块；一条解不开就跳过并留痕，不让整个服务起不来。"""
    db = SessionLocal()
    n, bad = 0, []
    try:
        for row in db.query(AIProvider).filter(AIProvider.enabled == True).all():   # noqa: E712
            try:
                key = dec_secret(row.key_enc)
                _provider_bind(row, key)      # v3.51：内置引擎的行只回填 Key
                n += 1
            except Exception as e:
                bad.append(f"{row.name}：{e}")
                row.last_error = f"载入失败：{e}"[:400]
        if bad:
            db.commit()
    finally:
        db.close()
    if n:
        print(f"🔌 平台内登记的引擎已载入 {n} 家")
    for b in bad:
        print(f"⚠️  引擎载入失败 {b}")
    return n


def _load_engine_mutes() -> int:
    """启动时把停用名单装回内存。表不存在/没数据就是 0 家，不影响启动。"""
    db = SessionLocal()
    n = 0
    try:
        ai_engine.unmute_all()
        for row in db.query(AIEngineMute).all():
            try:
                ai_engine.mute(row.name, row.reason or "")
                n += 1
            except Exception:
                pass
    except Exception as e:
        print(f"⚠️  停用名单载入失败：{e}")
    finally:
        db.close()
    if n:
        print(f"⏸️  已停用但仍保留密钥的引擎 {n} 家")
    return n


def _radar_log(db: Session, discovery_id, step: str, status: str, detail: str = ""):
    db.add(AIIntegrationLog(discovery_id=discovery_id, step=step, status=status,
                            detail=(detail or "")[:2000]))


def _provider_bind(row, key: str) -> str:
    """把一行 AIProvider 装进运行时。内置引擎只绑 Key（地址模型用内置的），动态引擎注册全套。
    返回 'builtin' 或 'dynamic'，调用方据此决定文案。"""
    is_builtin = row.name in ai_engine.SPECS and not ai_engine.SPECS[row.name].get("dynamic")
    if row.source == "builtin-key" or is_builtin:
        ai_engine.bind_key(row.name, key)
        return "builtin"
    ai_engine.register_dynamic(row.name, {"display": row.display, "base": row.base_url,
                                         "model": row.model, "strengths": row.strengths}, key=key)
    return "dynamic"


def _provider_drop(row) -> None:
    """停用/删除一行时把运行时摘掉。内置引擎只摘 Key，不去动 SPECS。"""
    if row.name in ai_engine.SPECS and not ai_engine.SPECS[row.name].get("dynamic"):
        ai_engine.RUNTIME_KEYS.pop(row.name, None)
    else:
        ai_engine.unregister_dynamic(row.name)


async def _probe_engine(name: str, timeout: float = 25.0) -> tuple:
    """接上立刻试一句，省掉用户手点「测一次」。超时自己掐断，不让页面转两分半。"""
    import asyncio
    try:
        text = await asyncio.wait_for(
            ai_engine.chat(name, "只回四个字：连接正常", "你是连通性测试助手。"), timeout=timeout)
        return True, (text or "").strip()[:80]
    except asyncio.TimeoutError:
        return False, f"{int(timeout)} 秒内没响应"
    except Exception as e:  # AIError 及网络异常都按「不通」处理，不抛给页面
        return False, str(e)[:200]


async def _fetch_doc_text(url: str, limit: int = 14000) -> tuple:
    """抓官方文档正文。只许公网 http(s)，跟 SSRF 守卫同一套判据；返回 (标题, 正文)。"""
    bad = _http_url_safe(url)
    if bad:
        raise ValueError(f"文档地址不安全：{bad}")
    import httpx
    async with httpx.AsyncClient(timeout=25, follow_redirects=True) as c:
        r = await c.get(url, headers={"User-Agent": "Mozilla/5.0 (compatible; AIGroupOS/3.47)"})
        bad2 = _http_url_safe(str(r.url))
        if bad2:                       # 防「公网地址 302 到内网」
            raise ValueError(f"跳转后地址不安全：{bad2}")
    if r.status_code >= 400:
        raise ValueError(f"抓取返回 HTTP {r.status_code}")
    ctype = (r.headers.get("content-type") or "").lower()
    text = r.text or ""
    title = ""
    if "html" in ctype or text.lstrip().startswith("<"):
        m = re.search(r"<title[^>]*>(.*?)</title>", text, re.S | re.I)
        title = re.sub(r"\s+", " ", m.group(1)).strip()[:120] if m else ""
        text = re.sub(r"(?is)<(script|style|noscript)[^>]*>.*?</\1>", " ", text)
        text = re.sub(r"(?s)<[^>]+>", " ", text)
        text = re.sub(r"&nbsp;|&amp;|&lt;|&gt;|&quot;", " ", text)
    text = re.sub(r"[ \t\r\f\v]+", " ", text)
    text = re.sub(r"\n\s*\n+", "\n\n", text).strip()
    return title, text[:limit]


def _parse_json_block(text: str) -> dict:
    """模型爱在 JSON 外面套一段话，这里把它抠出来。"""
    raw = (text or "").strip()
    m = re.search(r"\{[\s\S]*\}", raw)
    if not m:
        raise ValueError("返回里没有 JSON")
    try:
        out = json.loads(m.group(0))
    except ValueError as e:
        raise ValueError(f"JSON 解析失败：{e}")
    if not isinstance(out, dict):
        raise ValueError("返回的不是对象")
    return out


@app.get("/admin/ai-radar", response_class=HTMLResponse)
async def admin_ai_radar(request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate

    # ---- 候选表
    cand_rows = ""
    for c in db.query(AIDiscovery).order_by(AIDiscovery.id.desc()).limit(50).all():
        try:
            parsed = json.loads(c.parsed or "{}")
        except ValueError:
            parsed = {}
        stat_badge = {"待评估": "#e67e22", "已评估": "#3498db",
                      "已接入": "#27ae60", "已拒绝": "#95a5a6"}.get(c.status, "#7f8c8d")
        pv = ""
        if parsed:
            pv = (f'<div class="muted" style="font-size:12px;margin-top:6px">'
                  f'解析结果：base_url {esc(parsed.get("base_url") or "-")}'
                  f' · 模型 {esc(parsed.get("model") or "-")}'
                  f' · 兼容 {esc(str(parsed.get("openai_compatible")))}'
                  f' · 认证 {esc(parsed.get("auth") or "-")}</div>')
        prefill = {
            "engine_name": re.sub(r"[^a-z0-9_]", "", (c.name or "").lower().replace(" ", "_"))[:30],
            "display": c.name or "",
            "base": parsed.get("base_url") or "",
            "model": parsed.get("model") or "",
        }
        form = ""
        if c.status != "已接入":
            form = (f'<details style="margin-top:8px"><summary style="cursor:pointer">接入这一家</summary>'
                    f'<form method="post" action="/admin/ai-radar/{c.id}/integrate" style="margin-top:8px">'
                    f'<p class="muted" style="font-size:12px">只支持 OpenAI 兼容端点：接口地址填到 /v1 为止'
                    f'（脚本会自动拼 /chat/completions）。</p>'
                    f'<p><label>常见服务一键预置（省得手机上打长地址）<br>'
                    f'<select onchange="applyPreset(this)" style="width:100%">'
                    f'<option value="">（不预置，自己填）</option>'
                    f'{_preset_options()}'
                    f'</select></label></p>'
                    f'<p><label>引擎名（小写英文，主备池里显示这个名字）<br>'
                    f'<input name="engine_name" style="width:100%" value="{esc(prefill["engine_name"])}" '
                    f'placeholder="cursor"></label></p>'
                    f'<p><label>显示名<br><input name="display" style="width:100%" '
                    f'value="{esc(prefill["display"])}" placeholder="Cursor"></label></p>'
                    f'<p><label>接口地址<br><input name="base_url" style="width:100%" '
                    f'value="{esc(prefill["base"])}" placeholder="https://api.cursor.com/v1"></label></p>'
                    f'<p><label>模型名<br><input name="model" style="width:100%" '
                    f'value="{esc(prefill["model"])}" placeholder="cursor-fast"></label></p>'
                    f'<p><label>API Key（加密入库，页面不会回显）<br>'
                    f'<input name="api_key" id="apiKeyBox" style="width:100%" placeholder="sk-..."></label>'
                    f'<button type="button" class="btn btn-ghost btn-sm" onclick="pasteKey()">'
                    f'从剪贴板粘贴</button></p>'
                    f'<p><label>擅长什么（选填）<br><input name="strengths" style="width:100%" '
                    f'placeholder="代码生成、Agent 执行"></label></p>'
                    f'<p><label>接入后直接设成哪个岗位的主选（选填）<br>'
                    f'<select name="bind_role" style="width:100%"><option value="">不绑定</option>'
                    + "".join(f'<option value="{esc(a.role)}">{esc(a.name)}</option>'
                              for a in db.query(Agent).order_by(Agent.id).all())
                    + f'</select></label></p>'
                    f'<button class="btn" type="submit">加密保存并接入</button></form></details>')
        ops = (f'<form method="post" action="/admin/ai-radar/{c.id}/parse" style="display:inline">'
               f'<button class="btn btn-sm" style="background:#3498db">读文档解析</button></form> ')
        if c.provider_name:
            ops += (f'<form method="post" action="/admin/ai-radar/{c.id}/test" style="display:inline">'
                    f'<button class="btn btn-sm" style="background:#27ae60">测一次</button></form> ')
        if c.status != "已拒绝":
            ops += (f'<form method="post" action="/admin/ai-radar/{c.id}/reject" style="display:inline">'
                    f'<button class="btn btn-sm btn-ghost">拒绝</button></form> ')
        ops += (f'<form method="post" action="/admin/ai-radar/{c.id}/delete" style="display:inline" '
                f'onsubmit="return confirm(\'删掉这条候选？已接入的引擎不会跟着删。\')">'
                f'<button class="btn btn-sm btn-ghost">删除</button></form>')
        cand_rows += (f'<tr><td><b>{esc(c.name)}</b><br><span class="muted">{esc(c.vendor or "-")}</span></td>'
                      f'<td><span class="badge" style="background:{stat_badge}">{esc(c.status)}</span>'
                      f'{pv}'
                      f'{"<div class=muted style=font-size:12px>" + esc((c.notes or "")[:80]) + "</div>" if c.notes else ""}'
                      f'<div class="muted" style="font-size:12px;word-break:break-all">'
                      f'{esc(c.doc_url or "（没填文档地址）")}</div>{form}</td>'
                      f'<td style="white-space:nowrap">{ops}</td></tr>')
    cand_box = ('<div class="card"><h3>AI 雷达 · 候选</h3>'
                + (f'<table class="table"><thead><tr><th style="width:22%">AI</th>'
                   f'<th>状态 / 解析 / 接入</th><th style="width:24%">操作</th></tr></thead>'
                   f'<tbody>{cand_rows}</tbody></table>'
                   if cand_rows else '<p class="muted">还没有候选。上面填一个名字和文档地址，它就会出现在这里。</p>')
                + '</div>')

    # ---- 已接入表
    prov_rows = ""
    for row in db.query(AIProvider).order_by(AIProvider.id.desc()).all():
        live = row.name in ai_engine.SPECS
        ok = ai_engine.configured(row.name) if live else False
        badge = ('<span class="badge" style="background:#27ae60">在池中</span>' if ok
                 else '<span class="badge" style="background:#e67e22">未生效</span>')
        ver = row.verified_at.strftime("%m-%d %H:%M") if row.verified_at else "还没测过"
        prov_rows += (f'<tr><td><b>{esc(row.display or row.name)}</b><br>'
                      f'<span class="muted">{esc(row.name)}</span></td>'
                      f'<td><span class="muted" style="word-break:break-all">{esc(row.base_url)}</span><br>'
                      f'<span class="muted">模型 {esc(row.model)}</span></td>'
                      f'<td>{badge}<br><span class="muted">密钥尾号 {esc(row.key_tail or "-")}</span></td>'
                      f'<td><span class="muted">验证 {esc(ver)}</span>'
                      f'{("<br><span style=color:#c0392b;font-size:12px>" + esc(row.last_error[:100]) + "</span>") if row.last_error else ""}'
                      f'</td>'
                      f'<td style="white-space:nowrap">'
                      f'<form method="post" action="/admin/ai-providers/{row.id}/toggle" style="display:inline">'
                      f'<button class="btn btn-sm btn-ghost">{"停用" if row.enabled else "启用"}</button></form> '
                      f'<form method="post" action="/admin/ai-providers/{row.id}/delete" style="display:inline" '
                      f'onsubmit="return confirm(\'删除这家引擎？密钥会一起清掉。\')">'
                      f'<button class="btn btn-sm btn-ghost">删除</button></form>'
                      f'</td></tr>'
                      f'<tr><td colspan="5" style="border-top:none;padding-top:0">'
                      f'<details><summary style="cursor:pointer;font-size:13px;color:#2980b9">'
                      f'＋ 用同一把密钥再挂一个模型（换模型不换 Key）</summary>'
                      f'<form method="post" action="/admin/ai-providers/{row.id}/add-model" style="margin-top:8px">'
                      f'<p class="muted" style="font-size:12px">接口地址和密钥沿用这一行，只填新模型；'
                      f'新引擎单独进度、单独绑岗位、单独停用，不连带删原来那个。</p>'
                      f'<p><label>新引擎名（小写英文，不能重名）<br>'
                      f'<input name="engine_name" style="width:100%" placeholder="{esc(row.name)}_v2"></label></p>'
                      f'<p><label>显示名<br><input name="display" style="width:100%" '
                      f'placeholder="{esc(row.display or row.name)} · 另一个模型"></label></p>'
                      f'<p><label>模型名<br><input name="model" style="width:100%" '
                      f'placeholder="例如 qwen-plus / deepseek-ai/DeepSeek-V4"></label></p>'
                      f'<p><label>擅长什么（选填）<br><input name="strengths" style="width:100%"></label></p>'
                      f'<button class="btn btn-sm" type="submit">挂上这个模型</button></form></details>'
                      f'</td></tr>')
    prov_box = ('<div class="card"><h3>平台内已接入（' + str(db.query(AIProvider).count()) + '）</h3>'
                + (f'<table class="table"><thead><tr><th>引擎</th><th>接口 / 模型</th>'
                   f'<th>状态</th><th>验证</th><th>操作</th></tr></thead><tbody>{prov_rows}</tbody></table>'
                   if prov_rows else
                   '<p class="muted">还没有自主接入的引擎。已接入的会和内置引擎一起进主备池，'
                   '排在所有内置引擎之后（不影响现有顺序）。</p>')
                + '</div>')

    # ---- 日志
    logs = db.query(AIIntegrationLog).order_by(AIIntegrationLog.id.desc()).limit(20).all()
    log_rows = "".join(
        f'<tr><td class="muted">{esc(l.created_at.strftime("%m-%d %H:%M") if l.created_at else "")}</td>'
        f'<td>{esc(l.step)}</td>'
        f'<td><span class="muted">{esc(l.status)}</span></td>'
        f'<td class="muted" style="word-break:break-word">{esc((l.detail or "")[:220])}</td></tr>'
        for l in logs)
    log_box = ('<div class="card"><h3>接入日志（最近 20 条）</h3>'
               + (f'<table class="table"><thead><tr><th style="width:16%">时间</th><th style="width:16%">步骤</th>'
                  f'<th style="width:12%">结果</th><th>详情</th></tr></thead><tbody>{log_rows}</tbody></table>'
                  if log_rows else '<p class="muted">还没有记录。</p>')
               + '</div>')

    add_box = """
<div class="card"><h3>登记一个候选</h3>
<p class="muted">只有「名称」必填。文档地址可以不填——填了平台会去读文档自动提出接口地址和模型；
不填就跳过解析，后面在「接入这一家」里用「常见服务一键预置」直接选厂商，一样能接上。</p>
<form method="post" action="/admin/ai-radar/add">
  <p><label>名称<br><input name="name" style="width:100%" placeholder="Cursor"></label></p>
  <p><label>厂商（选填）<br><input name="vendor" style="width:100%" placeholder="Anysphere"></label></p>
  <p><label>常用文档（点这里选，手机上不用打字）<br>
  <select onchange="fillDoc(this)" style="width:100%">
    <option value="">（自己填下面的地址）</option>
    __DOC_OPTIONS__
  </select></label></p>
  <p><label>文档地址<br><input name="doc_url" id="docUrl" style="width:100%" placeholder="https://cursor.com/docs/api"></label></p>
  <p><label>备注（选填，为什么想接它）<br><input name="notes" style="width:100%" placeholder="听说代码能力强"></label></p>
  <button class="btn" type="submit">加入雷达</button>
</form>
<details style="margin-top:14px;border-top:1px solid #eceef4;padding-top:12px">
  <summary style="cursor:pointer;font-weight:600;color:#2c3e50">已经拿到好几家 Key，一次全接上（点开）</summary>
  <p class="muted" style="font-size:13px">每行一家，用竖线分隔，顺序固定：<br>
  <b>引擎名 | 接口地址 | 模型名 | API Key</b><br>
  想自定义显示名就写成 5 段：引擎名 | 显示名 | 接口地址 | 模型名 | API Key。<br>
  引擎名用小写英文，不能和内置 17 家重名；一次最多 20 家。</p>
  <form method="post" action="/admin/ai-radar/bulk">
    <p><label>一行一家<br>
    <textarea name="lines" rows="6" style="width:100%;font-family:monospace;font-size:13px"
      placeholder="siliconflow | https://api.siliconflow.cn/v1 | deepseek-ai/DeepSeek-V4-Flash | sk-xxx&#10;deepseek | https://api.deepseek.com/v1 | deepseek-chat | sk-yyy"></textarea></label></p>
    <button class="btn" type="submit">批量登记并加密保存</button>
  </form>
</details>
</div>
"""

    body = (f'<h2>AI 雷达 / 自主接入</h2>'
            f'<p class="muted">平台自己读文档、自己注册、自己验证；密钥加密入库，页面不回显明文。</p>'
            f'{add_box.replace("__DOC_OPTIONS__", _doc_options())}'
            f'{cand_box}{prov_box}{RADAR_HELP}{log_box}{PRESET_JS}{DOC_JS}{PASTE_JS}')
    return HTMLResponse(render("AI 雷达", body, me, notice_from(request), "/admin/ai-radar",
                               unread=unread_count(db, me)))


@app.post("/admin/ai-radar/add")
async def ai_radar_add(request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    form = await request.form()
    name = (form.get("name") or "").strip()
    if not name:
        return RedirectResponse(url="/admin/ai-radar?err=名称不能为空", status_code=303)
    c = AIDiscovery(name=name[:60], vendor=(form.get("vendor") or "")[:60],
                    doc_url=(form.get("doc_url") or "")[:400],
                    notes=(form.get("notes") or "")[:400], status="待评估")
    db.add(c)
    db.flush()
    _radar_log(db, c.id, "登记候选", "ok", f"{name} / {c.doc_url or '无文档地址'}")
    log_message(db, "AI 雷达", f"加入候选「{name}」，等待读取文档。", me)
    audit(db, me, "登记AI候选", "ai_discovery", c.id, name, request)
    db.commit()
    return RedirectResponse(url=f"/admin/ai-radar?ok={url_quote('已加入候选：' + name)}", status_code=303)


@app.post("/admin/ai-radar/{cid}/parse")
async def ai_radar_parse(cid: int, request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    c = db.query(AIDiscovery).filter(AIDiscovery.id == cid).first()
    if not c:
        return RedirectResponse(url="/admin/ai-radar?err=候选不存在", status_code=303)
    if not (c.doc_url or "").startswith("http"):
        return RedirectResponse(url="/admin/ai-radar?err=这条候选没有可抓的文档地址", status_code=303)
    prov, _ = ai_engine.pick("")
    if not prov:
        return RedirectResponse(url="/admin/ai-radar?err=平台还没有可用引擎，先在「引擎密钥」里配一家",
                                status_code=303)
    try:
        title, text = await _fetch_doc_text(c.doc_url)
        c.doc_title = title or c.doc_title
        prompt = (
            "下面是一家 AI 服务的官方文档正文。只做一件事：判断它能不能被 OpenAI 兼容协议调用，"
            "并抽出接入参数。严格只输出一个 JSON 对象，不要别的话，格式：\n"
            '{"openai_compatible": true/false, "base_url": "以 /v1 结尾的接口根地址", '
            '"model": "文档里给的默认模型名", "auth": "bearer/api_key/oauth/unknown", '
            '"models": ["模型1","模型2"], "note": "一句提醒，比如需要海外网络/需要企业认证"}\n'
            "文档里没写清楚的字段填 null，不要猜。\n\n文档正文：\n" + text)
        raw = await ai_engine.chat(prov, prompt, "你只输出 JSON，不做解释。")
        parsed = _parse_json_block(raw)
        c.parsed = json.dumps(parsed, ensure_ascii=False)
        c.status = "已评估"
        c.updated_at = datetime.now()
        _radar_log(db, c.id, "读文档解析", "ok", json.dumps(parsed, ensure_ascii=False)[:800])
        log_message(db, "AI 雷达", f"「{c.name}」文档已解析（用 {prov}）：{c.parsed[:160]}", me)
        audit(db, me, "解析AI文档", "ai_discovery", c.id, c.doc_url, request)
        db.commit()
        return RedirectResponse(url=f"/admin/ai-radar?ok={url_quote('解析完成：' + c.name)}", status_code=303)
    except (ValueError, ai_engine.AIError) as e:
        c.updated_at = datetime.now()
        _radar_log(db, c.id, "读文档解析", "failed", str(e)[:800])
        log_message(db, "AI 雷达", f"「{c.name}」文档解析失败：{str(e)[:160]}", me)
        db.commit()
        return RedirectResponse(url=f"/admin/ai-radar?err={url_quote('解析失败：' + str(e)[:150])}",
                                status_code=303)


@app.post("/admin/ai-radar/{cid}/integrate")
async def ai_radar_integrate(cid: int, request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    c = db.query(AIDiscovery).filter(AIDiscovery.id == cid).first()
    if not c:
        return RedirectResponse(url="/admin/ai-radar?err=候选不存在", status_code=303)
    form = await request.form()
    engine_name = (form.get("engine_name") or "").strip().lower()
    display = (form.get("display") or c.name or engine_name).strip()
    base = (form.get("base_url") or "").strip().rstrip("/")
    model = (form.get("model") or "").strip()
    api_key = (form.get("api_key") or "").strip()
    strengths = (form.get("strengths") or "").strip()
    bind_role = (form.get("bind_role") or "").strip()
    try:
        ai_engine.register_dynamic(engine_name, {"display": display, "base": base,
                                                "model": model, "strengths": strengths}, key=api_key)
        key_enc, key_tail = "", ""
        if api_key:
            key_enc = enc_secret(api_key)
            key_tail = api_key[-4:]
        row = db.query(AIProvider).filter(AIProvider.name == engine_name).first()
        if not row:
            row = AIProvider(name=engine_name)
            db.add(row)
        row.display, row.base_url, row.model = display, base, model
        row.key_enc, row.key_tail = key_enc, key_tail
        row.strengths, row.enabled, row.last_error = strengths, True, ""
        row.source = "radar"
        c.status, c.provider_name, c.updated_at = "已接入", engine_name, datetime.now()
        if bind_role:
            ag = db.query(Agent).filter(Agent.role == bind_role).first()
            if ag:
                ag.provider = engine_name
                log_message(db, "引擎绑定",
                            f"「{ag.name}」的主选引擎改为 {display}（{engine_name}）。", me)
        _radar_log(db, c.id, "接入", "ok",
                   f"{engine_name} → {base} / {model} / 密钥尾号 {key_tail or '无'}"
                   + (f" / 绑定 {bind_role}" if bind_role else ""))
        log_message(db, "AI 接入", f"已接入引擎「{display}」（{engine_name}），地址 {base}，模型 {model}。", me)
        audit(db, me, "接入AI引擎", "ai_provider", row.id, f"{engine_name} {base}", request)
        db.commit()
        tip = f"已接入 {display}（{engine_name}）"
        if api_key:
            ok, msg = await _probe_engine(engine_name, timeout=25.0)
            row.verified_at = datetime.now()
            row.last_error = "" if ok else f"自动试调失败：{msg}"
            _radar_log(db, c.id, "接入后自动试调", "ok" if ok else "failed", msg)
            db.commit()
            tip += "，已经试调通了" if ok else f"，但试调没通：{msg[:80]}"
        else:
            tip += "（没填密钥，不会进主备池）"
        return RedirectResponse(url=f"/admin/ai-radar?ok={url_quote(tip)}", status_code=303)
    except (ai_engine.AIError, ValueError) as e:
        _radar_log(db, c.id, "接入", "failed", str(e)[:800])
        log_message(db, "AI 接入", f"「{c.name}」接入失败：{str(e)[:160]}", me)
        db.commit()
        return RedirectResponse(url=f"/admin/ai-radar?err={url_quote('接入失败：' + str(e)[:150])}",
                                status_code=303)


@app.post("/admin/ai-radar/bulk")
async def ai_radar_bulk(request: Request, db: Session = Depends(get_db)):
    """v3.50：一次粘多行接入多家，省得在手机上一家一家点。只做登记+加密落库，验证仍靠「测一次」。"""
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    form = await request.form()
    raw = (form.get("lines") or "").replace("\r", "")
    rows = [ln.strip() for ln in raw.split("\n") if ln.strip() and not ln.strip().startswith("#")]
    if not rows:
        return RedirectResponse("/admin/ai-radar?err=没有可接入的行", status_code=303)
    if len(rows) > 20:
        return RedirectResponse("/admin/ai-radar?err=一次最多 20 家，请分批粘", status_code=303)
    done, bad = [], []
    for idx, line in enumerate(rows, 1):
        parts = [x.strip() for x in line.split("|")]
        if len(parts) == 4:
            name, disp, base, model, key = parts[0], parts[0], parts[1], parts[2], parts[3]
        elif len(parts) == 5:
            name, disp, base, model, key = parts
        else:
            bad.append(f"第{idx}行分段数 {len(parts)}（应为 4 或 5）")
            continue
        name = name.lower()
        if not key:
            bad.append(f"第{idx}行缺 API Key")
            continue
        try:
            spec0 = ai_engine.SPECS.get(name)
            builtin = bool(spec0) and not spec0.get("dynamic")
            row = db.query(AIProvider).filter(AIProvider.name == name).first()
            if not row:
                row = AIProvider(name=name)
                db.add(row)
            if builtin:                        # v3.51：内置 17 家只能用 Key，地址模型固定
                env_name = spec0.get("key_env") or ""
                if env_name and (os.getenv(env_name) or "").strip():
                    raise ai_engine.AIError(f"用的是环境变量 {env_name}，环境变量优先，跳过去 Railway 改")
                ai_engine.bind_key(name, key)
                row.display, row.base_url = spec0["display"], spec0.get("base") or ""
                row.model = spec0.get("model") or ""
                row.source = "builtin-key"
                done.append(f"{spec0['display']}（内置，只填了 Key）")
            else:
                ai_engine.register_dynamic(name, {"display": disp or name, "base": base.rstrip("/"),
                                                 "model": model, "strengths": ""}, key=key)
                row.display, row.base_url, row.model = disp or name, base.rstrip("/"), model
                row.source = "bulk"
                done.append(f"{disp or name}（{name}）")
            row.key_enc, row.key_tail = enc_secret(key), key[-4:]
            row.strengths, row.enabled = "", True
            row.last_error, row.verified_at = "", None
            db.add(AIIntegrationLog(discovery_id=None, step="批量接入", status="ok",
                                    detail=f"{name} / 尾号 {key[-4:]}"))
        except (ai_engine.AIError, ValueError) as e:
            bad.append(f"第{idx}行 {name}：{str(e)[:60]}")
            db.add(AIIntegrationLog(discovery_id=None, step="批量接入", status="failed",
                                    detail=f"{name}：{str(e)[:300]}"))
    if done:
        _radar_log(db, None, "批量接入", "ok", "；".join(done)[:800])
        log_message(db, "AI 接入", f"批量接入 {len(done)} 家：{'、'.join(done)[:200]}。尚未验证。", me)
        audit(db, me, "批量接入AI", "ai_provider", None, "、".join(done)[:200], request)
    db.commit()
    if done and not bad:
        tip = f"已登记 {len(done)} 家，密钥已加密；去「已接入」列表点「测一次」逐个验证"
    elif done:
        tip = f"接入 {len(done)} 家，跳过 {len(bad)} 行：{'；'.join(bad)[:120]}"
    else:
        return RedirectResponse(url=f"/admin/ai-radar?err={url_quote('全部没接上：' + '；'.join(bad)[:150])}",
                                status_code=303)
    return RedirectResponse(url=f"/admin/ai-radar?ok={url_quote(tip)}", status_code=303)


@app.post("/admin/ai-radar/{cid}/test")
async def ai_radar_test(cid: int, request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    c = db.query(AIDiscovery).filter(AIDiscovery.id == cid).first()
    name = (c.provider_name if c else "") or ""
    row = db.query(AIProvider).filter(AIProvider.name == name).first()
    if not row:
        return RedirectResponse(url="/admin/ai-radar?err=这条候选还没有接入引擎", status_code=303)
    try:
        text = await ai_engine.chat(row.name, "只回四个字：连接正常", "你是连通性测试助手。")
        row.verified_at, row.last_error = datetime.now(), ""
        _radar_log(db, c.id, "真调用验证", "ok", f"{row.name} 返回：{text.strip()[:60]}")
        log_message(db, "AI 测试", f"平台内引擎「{row.display or row.name}」验证通过：{text.strip()[:40]}", me)
        db.commit()
        return RedirectResponse(url=f"/admin/ai-radar?ok={url_quote('调通了：' + (row.display or row.name))}",
                                status_code=303)
    except ai_engine.AIError as e:
        row.last_error = str(e)[:400]
        row.verified_at = datetime.now()
        _radar_log(db, c.id, "真调用验证", "failed", str(e)[:800])
        log_message(db, "AI 测试", f"平台内引擎「{row.display or row.name}」验证失败：{str(e)[:140]}", me)
        db.commit()
        return RedirectResponse(url=f"/admin/ai-radar?err={url_quote('不通：' + str(e)[:150])}", status_code=303)


@app.post("/admin/ai-radar/{cid}/reject")
async def ai_radar_reject(cid: int, request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    c = db.query(AIDiscovery).filter(AIDiscovery.id == cid).first()
    if not c:
        return RedirectResponse(url="/admin/ai-radar?err=候选不存在", status_code=303)
    c.status, c.updated_at = "已拒绝", datetime.now()
    _radar_log(db, c.id, "拒绝", "ok", "人工标记为不接")
    db.commit()
    return RedirectResponse(url=f"/admin/ai-radar?ok={url_quote('已标记拒绝：' + c.name)}", status_code=303)


@app.post("/admin/ai-radar/{cid}/delete")
async def ai_radar_delete(cid: int, request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    c = db.query(AIDiscovery).filter(AIDiscovery.id == cid).first()
    if not c:
        return RedirectResponse(url="/admin/ai-radar?err=候选不存在", status_code=303)
    name = c.name
    db.query(AIIntegrationLog).filter(AIIntegrationLog.discovery_id == cid).delete(synchronize_session=False)
    db.delete(c)
    log_message(db, "AI 雷达", f"删除候选「{name}」。", me)
    db.commit()
    return RedirectResponse(url=f"/admin/ai-radar?ok={url_quote('已删除候选：' + name)}", status_code=303)


@app.post("/admin/agents/unbind-unconfigured")
async def admin_agents_unbind_unconfigured(request: Request, db: Session = Depends(get_db)):
    """v3.54：把「绑了一个没配密钥的引擎」的岗位一键改成未绑定，改走主备池。
    只动这一类，已配置的绑定一个都不碰；幂等，点两次第二次是 0 条。"""
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    changed = []
    for a in db.query(Agent).order_by(Agent.id).all():
        cur = (a.provider or "").strip()
        if cur and not ai_engine.configured(cur):
            a.provider = None
            changed.append(a.name)
    if changed:
        log_message(db, "引擎绑定", "以下岗位绑的引擎没有密钥，已改为未绑定（走主备池）：" + "、".join(changed), me)
        audit(db, me, "清理未配置绑定", "agent", None, "、".join(changed)[:200], request)
        db.commit()
    tip = ("已把 " + "、".join(changed) + " 改为未绑定，改走主备池") if changed else "没有「绑了但没配密钥」的岗位，不用改"
    return RedirectResponse(url="/admin/providers?ok=" + url_quote(tip), status_code=303)


@app.post("/admin/engines/{name}/mute")
async def admin_engine_mute(name: str, request: Request, db: Session = Depends(get_db)):
    """v3.55：停用但保留密钥。停用只挡路由，密钥（环境变量里的、库里存的）一个字都不动。
    典型用途：手上有份旧 Key 想停掉，又不想回 Railway 删变量、等重启。"""
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    name = (name or "").strip().lower()
    if name not in ai_engine.SPECS:
        return RedirectResponse(url=f"/admin/providers?err={url_quote('没有这个引擎：' + name)}", status_code=303)
    form = await request.form()
    on = (form.get("on") or "1").strip() == "1"
    reason = (form.get("reason") or "").strip()[:200]
    row = db.query(AIEngineMute).filter(AIEngineMute.name == name).first()
    if on:
        ai_engine.mute(name, reason)
        if not row:
            row = AIEngineMute(name=name)
            db.add(row)
        row.reason = reason
        log_message(db, "引擎停用", f"已停用「{name}」（密钥保留，不再参与选路与回退）：{reason or '未填原因'}", me)
        audit(db, me, "停用引擎", "ai_provider", None, name, request)
        tip = f"已停用「{name}」，密钥仍然保留；要用回来点「重新启用」"
    else:
        ai_engine.unmute(name)
        if row:
            db.delete(row)
        log_message(db, "引擎停用", f"已重新启用「{name}」", me)
        audit(db, me, "启用引擎", "ai_provider", None, name, request)
        now = ai_engine.configured(name)
        tip = (f"已重新启用「{name}」" if now else
               f"已重新启用「{name}」，但它还是没有可用密钥/地址，等于没用上")
    db.commit()
    return RedirectResponse(url="/admin/providers?ok=" + url_quote(tip), status_code=303)


@app.post("/admin/providers/{name}/key")
async def admin_provider_key(name: str, request: Request, db: Session = Depends(get_db)):
    """v3.51：内置引擎也能在页面里填 Key，省掉回 Railway 改环境变量、等重启。
    环境变量优先：某家已经有环境变量密钥时，这里填了也不会生效，直接挡住并说清楚。"""
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    name = (name or "").strip().lower()
    if name not in ai_engine.SPECS:
        return RedirectResponse(url=f"/admin/providers?err={url_quote('没有这个引擎：' + name)}", status_code=303)
    spec = ai_engine.SPECS[name]
    env_name = spec.get("key_env") or ""
    if env_name and (os.getenv(env_name) or "").strip():
        return RedirectResponse(url=f"/admin/providers?err={url_quote(
            f'这家用的是环境变量 {env_name}，环境变量优先，页面里填了不生效；要换只能去 Railway 改 {env_name}')}",
            status_code=303)
    form = await request.form()
    key = (form.get("api_key") or "").strip()
    if len(key) < 8:
        return RedirectResponse(url=f"/admin/providers?err={url_quote('密钥太短，看起来不像完整的 Key')}",
                                status_code=303)
    try:
        ai_engine.bind_key(name, key)
    except ai_engine.AIError as e:
        return RedirectResponse(url=f"/admin/providers?err={url_quote(str(e)[:150])}", status_code=303)
    row = db.query(AIProvider).filter(AIProvider.name == name).first()
    if not row:
        row = AIProvider(name=name)
        db.add(row)
    row.display = spec["display"]
    row.base_url = spec.get("base") or row.base_url or ""
    row.model = spec.get("model") or row.model or ""
    row.key_enc, row.key_tail = enc_secret(key), key[-4:]
    row.enabled, row.source, row.last_error, row.verified_at = True, "builtin-key", "", None
    _radar_log(db, None, "平台内填 Key", "ok", f"{name} 尾号 {key[-4:]}")
    log_message(db, "AI 引擎", f"平台内为「{spec['display']}」填了密钥（尾号 {key[-4:]}），已加密入库。", me)
    audit(db, me, "平台内填引擎密钥", "ai_provider", row.id, name, request)
    db.commit()
    ok, msg = await _probe_engine(name, timeout=25.0)
    row.verified_at, row.last_error = datetime.now(), "" if ok else f"试调失败：{msg}"[:400]
    _radar_log(db, None, "填 Key 后试调", "ok" if ok else "failed", msg)
    db.commit()
    if ok:
        return RedirectResponse(url=f"/admin/providers?ok={url_quote(spec['display'] + ' 已保存并试通了')}",
                                status_code=303)
    return RedirectResponse(url=f"/admin/providers?err={url_quote('Key 已存下，但试调没通：' + msg[:120])}",
                            status_code=303)


@app.post("/admin/ai-providers/{pid}/add-model")
async def ai_provider_add_model(pid: int, request: Request, db: Session = Depends(get_db)):
    """用同一把已加密的密钥再挂一个模型：不重新解密、不让用户再粘一次 Key。"""
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    row = db.query(AIProvider).filter(AIProvider.id == pid).first()
    if not row:
        return RedirectResponse(url="/admin/ai-radar?err=这家引擎不存在", status_code=303)
    form = await request.form()
    engine_name = (form.get("engine_name") or "").strip().lower()
    display = (form.get("display") or "").strip()
    model = (form.get("model") or "").strip()
    strengths = (form.get("strengths") or "").strip()
    if not model:
        return RedirectResponse(url=f"/admin/ai-radar?err={url_quote('模型名不能为空')}", status_code=303)
    try:
        key = dec_secret(row.key_enc) if row.key_enc else ""
        ai_engine.register_dynamic(
            engine_name,
            {"display": display or f"{row.display or row.name} · {model}",
             "base": row.base_url, "model": model, "strengths": strengths or row.strengths or ""},
            key=key)
        exists = db.query(AIProvider).filter(AIProvider.name == engine_name).first()
        if exists and exists.id != row.id:
            ai_engine.unregister_dynamic(engine_name)
            return RedirectResponse(url=f"/admin/ai-radar?err={url_quote('引擎名已存在：' + engine_name)}",
                                    status_code=303)
        new = AIProvider(name=engine_name, display=display or f"{row.display or row.name} · {model}",
                         base_url=row.base_url, model=model, strengths=strengths,
                         key_enc=row.key_enc, key_tail=row.key_tail, enabled=True,
                         source="radar-model", last_error="")
        db.add(new)
        db.flush()
        _radar_log(db, None, "挂同 Key 新模型", "ok",
                   f"{engine_name} ← {row.name} 的密钥，模型 {model}（{row.base_url}）")
        log_message(db, "AI 接入",
                    f"用「{row.display or row.name}」的同一把密钥挂上新模型 {model}（引擎 {engine_name}）。", me)
        audit(db, me, "挂同Key新模型", "ai_provider", new.id, f"{engine_name} {model}", request)
        db.commit()
        ok, msg = await _probe_engine(engine_name, timeout=25.0)
        if ok:
            new.verified_at = datetime.now()
            db.commit()
        return RedirectResponse(
            url=f"/admin/ai-radar?ok={url_quote('已挂上 ' + model + '；' + ('试调通了' if ok else '试调未通：' + msg[:80]))}",
            status_code=303)
    except (ai_engine.AIError, ValueError) as e:
        db.rollback()
        _radar_log(db, None, "挂同 Key 新模型", "failed", str(e)[:800])
        db.commit()
        return RedirectResponse(url=f"/admin/ai-radar?err={url_quote('挂模型失败：' + str(e)[:150])}",
                                status_code=303)


@app.post("/admin/ai-providers/{pid}/toggle")
async def ai_provider_toggle(pid: int, request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    row = db.query(AIProvider).filter(AIProvider.id == pid).first()
    if not row:
        return RedirectResponse(url="/admin/ai-radar?err=引擎不存在", status_code=303)
    row.enabled = not bool(row.enabled)
    if row.enabled:
        try:
            _provider_bind(row, dec_secret(row.key_enc))
        except Exception as e:
            row.enabled = False
            row.last_error = str(e)[:400]
            db.commit()
            return RedirectResponse(url=f"/admin/ai-radar?err={url_quote('启用失败：' + str(e)[:140])}",
                                    status_code=303)
    else:
        _provider_drop(row)
    log_message(db, "AI 引擎", f"平台内引擎「{row.display or row.name}」已{'启用' if row.enabled else '停用'}。", me)
    db.commit()
    return RedirectResponse(url=f"/admin/ai-radar?ok={url_quote((row.display or row.name) + ('已启用' if row.enabled else '已停用，从主备池摘掉'))}",
                            status_code=303)


@app.post("/admin/ai-providers/{pid}/delete")
async def ai_provider_delete(pid: int, request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    row = db.query(AIProvider).filter(AIProvider.id == pid).first()
    if not row:
        return RedirectResponse(url="/admin/ai-radar?err=引擎不存在", status_code=303)
    name, display = row.name, row.display or row.name
    _provider_drop(row)
    db.query(Agent).filter(Agent.provider == name).update({Agent.provider: None}, synchronize_session=False)
    db.delete(row)
    log_message(db, "AI 引擎", f"删除平台内引擎「{display}」（绑过它的岗位已置为未绑定）。", me)
    audit(db, me, "删除AI引擎", "ai_provider", pid, name, request)
    db.commit()
    return RedirectResponse(url=f"/admin/ai-radar?ok={url_quote('已删除引擎：' + display)}", status_code=303)


@app.get("/admin/users", response_class=HTMLResponse)
async def admin_users(request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    users = db.query(User).order_by(User.id).all()
    rows = ""
    for u in users:
        n_tasks = db.query(Task).filter(Task.created_by == u.id).count()
        tags = f'<span class="badge" style="background:{"#e74c3c" if u.role == "admin" else "#667eea"}">{esc(u.role or "user")}</span>'
        if u.id in DEFAULT_PW_USERS:
            tags += ' <span class="badge" style="background:#f39c12">默认口令</span>'
        if u.id == me.id:
            tags += ' <span class="badge" style="background:#2ecc71">当前登录</span>'
        ops = ""
        if u.id != me.id:
            ops = f"""
            <form method="post" action="/admin/users/{u.id}/reset" style="display:inline"
                  onsubmit="return confirm('把「{esc(u.username)}」的密码重置为随机密码？该账号其他设备会立即掉线。')">
              <button class="btn" style="background:#f39c12;padding:6px 12px;font-size:13px">重置密码</button>
            </form>
            <form method="post" action="/admin/users/{u.id}/delete" style="display:inline"
                  onsubmit="return confirm('删除账号「{esc(u.username)}」？此操作不可恢复。')">
              <button class="btn" style="background:#e74c3c;padding:6px 12px;font-size:13px">删除</button>
            </form>
            """
        else:
            ops = '<span class="muted">—（不能删自己）</span>'
        rows += f"""
        <tr>
          <td>{u.id}</td>
          <td><strong>{esc(u.username)}</strong><br>{tags}</td>
          <td>{u.created_at.strftime('%Y-%m-%d %H:%M') if u.created_at else '-'}</td>
          <td>{n_tasks}</td>
          <td>{ops}</td>
        </tr>
        """
    body = f"""
    <h2 style="margin-bottom:8px;color:#2c3e50">用户管理</h2>
    <p class="muted">共 {len(users)} 个账号。重置密码后旧登录立即失效，随机密码只在此处显示一次。</p>
    <table class="table">
      <thead><tr><th>ID</th><th>账号</th><th>注册时间</th><th>任务数</th><th>操作</th></tr></thead>
      <tbody>{rows}</tbody>
    </table>
    """
    return render("用户管理", body, me, notice_from(request), "/admin/users")


@app.post("/admin/users/{uid}/reset")
async def admin_reset_password(uid: int, request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    target = db.query(User).filter(User.id == uid).first()
    if not target:
        return RedirectResponse(url="/admin/users?err=账号不存在", status_code=303)
    temp = secrets.token_urlsafe(9)[:12]
    target.hashed_password = get_password_hash(temp)
    target.token_version = int(target.token_version or 0) + 1
    DEFAULT_PW_USERS.discard(target.id)
    clear_login_fails(target.username)   # 管理员重置 = 顺手解锁，别把人锁在门外
    log_message(db, "安全", f"管理员「{me.username}」重置了「{target.username}」的密码。", me)
    audit(db, me, "重置密码", "user", target.id, f"目标 {target.username}", request)
    db.commit()
    return RedirectResponse(
        url=f"/admin/users?ok=已重置：{url_quote(target.username)} 新密码 {url_quote(temp)}（仅显示一次，请立即记录）",
        status_code=303)


@app.post("/admin/users/{uid}/delete")
async def admin_delete_user(uid: int, request: Request, db: Session = Depends(get_db)):
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    target = db.query(User).filter(User.id == uid).first()
    if not target:
        return RedirectResponse(url="/admin/users?err=账号不存在", status_code=303)
    if target.id == me.id:
        return RedirectResponse(url="/admin/users?err=不能删除当前登录的账号", status_code=303)
    if target.role == "admin" and count_admins(db) <= 1:
        return RedirectResponse(url="/admin/users?err=至少要保留一个管理员", status_code=303)
    n_tasks = db.query(Task).filter(Task.created_by == target.id).count()
    if n_tasks:
        return RedirectResponse(url=f"/admin/users?err=该账号名下还有 {n_tasks} 个任务，先转移或删除任务再删账号", status_code=303)
    name = target.username
    # 消息里保留流水内容，但不留悬空外键（Postgres 会直接报错）
    db.query(Message).filter(Message.sender_id == target.id).update({Message.sender_id: None})
    db.query(Message).filter(Message.receiver_id == target.id).update({Message.receiver_id: None})
    db.delete(target)
    log_message(db, "安全", f"管理员「{me.username}」删除了账号「{name}」。", me)
    audit(db, me, "删除账号", "user", None, f"目标 {name}", request)
    db.commit()
    return RedirectResponse(url=f"/admin/users?ok=已删除账号「{url_quote(name)}」", status_code=303)


# --------------------------------------------------------------------------- 错误页
@app.post("/admin/timeouts/sweep")
async def admin_sweep_timeouts(request: Request, db: Session = Depends(get_db)):
    """手动扫一次超时（排障用）。不传参数就按环境变量里的阈值。"""
    me, gate = admin_gate(request, db)
    if gate:
        return gate
    raw_sub = (request.query_params.get("sub_minutes") or "").strip()
    raw_task = (request.query_params.get("task_minutes") or "").strip()
    try:
        sub_v = int(raw_sub) if raw_sub else None
        task_v = int(raw_task) if raw_task else None
    except ValueError:
        return JSONResponse({"ok": False, "error": "sub_minutes / task_minutes 必须是整数"}, status_code=400)
    n = sweep_timeouts(sub_minutes=sub_v, task_minutes=task_v)
    audit(db, me, "超时扫描", "system", None, f"手动扫描，新增 {n} 条提醒", request)
    db.commit()
    return JSONResponse({"ok": True, "created": n,
                         "sub_minutes": TIMEOUT_SUB_MIN if sub_v is None else sub_v,
                         "task_minutes": TIMEOUT_TASK_MIN if task_v is None else task_v})


# --------------------------------------------------------------------------- v3.8 项目
PRIMARY_BADGE = ('<span style="background:#6366f1;color:#fff;padding:2px 8px;'
                 'border-radius:999px;font-size:12px;vertical-align:middle">主项目</span>')


def import_project_payload(db: Session, payload: dict):
    """把一份项目包写进库（幂等：同 code 覆盖）。返回 (项目, 资料条数)。"""
    pj = payload.get("project") or {}
    code = (pj.get("code") or "").strip()
    if not code:
        raise ValueError("项目包缺少 project.code")
    p = db.query(Project).filter(Project.code == code).first()
    if not p:
        p = Project(code=code, name=code)
        db.add(p)
        db.flush()
    p.name = (pj.get("name") or code)[:120]
    p.brief = pj.get("brief") or ""
    p.rules = pj.get("rules") or ""
    p.source_path = (pj.get("source_path") or "")[:400]
    p.status = pj.get("status") or "active"
    p.updated_at = datetime.now()
    if payload.get("make_primary"):
        db.query(Project).update({Project.is_primary: False}, synchronize_session=False)
        p.is_primary = True
    docs = payload.get("docs") or []
    if payload.get("replace_docs", True):
        db.query(ProjectDoc).filter(ProjectDoc.project_id == p.id).delete(synchronize_session=False)
    n = 0
    for d in docs:
        if not isinstance(d, dict):
            continue
        db.add(ProjectDoc(
            project_id=p.id,
            title=(d.get("title") or "(无标题)")[:200],
            category=(d.get("category") or "文档")[:20],
            path=(d.get("path") or "")[:400],
            ext=(d.get("ext") or "")[:10],
            size=int(d.get("size") or 0),
            excerpt=(d.get("excerpt") or "")[:PROJECT_EXCERPT_LIMIT],
        ))
        n += 1
    rn = 0
    for rt in (payload.get("routines") or []):
        if not isinstance(rt, dict) or not (rt.get("code") or "").strip():
            continue
        obj = db.query(Routine).filter(Routine.code == rt["code"]).first()
        if not obj:
            obj = Routine(code=rt["code"][:40])
            db.add(obj)
        obj.project_id = p.id
        obj.name = (rt.get("name") or rt["code"])[:80]
        obj.at_time = (rt.get("at_time") or "09:00")[:5]
        obj.weekdays = rt.get("weekdays") or "1,2,3,4,5"
        obj.checklist = rt.get("checklist") or ""
        try:
            obj.grace_minutes = int(rt.get("grace_minutes") or 15)
        except (TypeError, ValueError):
            obj.grace_minutes = 15
        obj.status = rt.get("status") or "active"
        obj.executor = (rt.get("executor") or "")[:20]     # v3.10：空=外部脚本回填
        db.flush()
        rn += 1

    # v3.10：盯盘清单随项目包进来
    wl = payload.get("watchlist")
    if wl is not None:
        db.query(WatchItem).filter(WatchItem.project_id == p.id).delete(synchronize_session=False)
        for it in wl:
            if not isinstance(it, dict) or not (it.get("symbol") or "").strip():
                if isinstance(it, str) and it.strip():
                    it = {"symbol": it.strip()}
                else:
                    continue
            db.add(WatchItem(project_id=p.id,
                             symbol=it["symbol"].strip()[:16],
                             name=(it.get("name") or "")[:40],
                             enabled=bool(it.get("enabled", True))))
    _ensure_project_token(db, p)
    db.commit()
    return p, n, rn


@app.get("/projects")
def projects_page(request: Request, db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not me:
        return RedirectResponse("/login", status_code=303)
    rows = (db.query(Project)
            .order_by(Project.is_primary.desc(), Project.status, Project.id).all())
    cards = ""
    for p in rows:
        docs_n, tasks_n = _project_stats(db, p.id)
        badge = " " + PRIMARY_BADGE if p.is_primary else ""
        muted = ' <span class="muted">（已归档）</span>' if p.status != "active" else ""
        cards += (
            f'<div class="card" style="border-left:4px solid '
            f'{"#6366f1" if p.is_primary else "#cbd5e1"}">'
            f'<h3 style="margin-top:0"><a href="/projects/{p.id}">{esc(p.name)}</a>{badge}{muted}</h3>'
            f'<p class="muted">代号 {esc(p.code)} · 资料 {docs_n} 篇 · 任务 {tasks_n} 条</p>'
            f'<p>{esc((p.brief or "（还没有背景说明）")[:180])}</p>'
        )
        if is_admin(me) and not p.is_primary and p.status == "active":
            cards += (f'<form method="post" action="/projects/{p.id}/primary" style="display:inline">'
                      f'<button class="btn" type="submit">设为主项目</button></form>')
        cards += '</div>'
    if not rows:
        cards = ('<div class="card"><p>还没有项目。</p>'
                 '<p class="muted">把项目包 JSON 传上来就能建；或者直接问我要一个。</p></div>')
    admin_box = ""
    if is_admin(me):
        tpl_opts = "".join(
            f'<option value="{esc(t.code)}">{esc(t.name)} — {esc((t.desc or "")[:40])}</option>'
            for t in db.query(ProjectTemplate).all())
        admin_box = (
            '<div class="card"><h3>从模板新建（管理员）</h3>'
            '<p class="muted">模板自带 brief、纪律与例程，建完就能派活。</p>'
            '<form method="post" action="/projects/from-template">'
            '<select name="template" style="width:100%;padding:10px;border:1px solid #ccd;border-radius:8px">'
            + (tpl_opts or '<option value="">（没有模板）</option>') +
            '</select>'
            '<input name="name" required placeholder="项目名，如 我的第二个 App" '
            'style="width:100%;padding:10px;margin-top:8px;border:1px solid #ccd;border-radius:8px">'
            '<input name="code" placeholder="代号（留空自动生成）" '
            'style="width:100%;padding:10px;margin-top:8px;border:1px solid #ccd;border-radius:8px">'
            '<button class="btn btn-green" type="submit" style="width:100%;margin-top:10px">用这个模板建</button>'
            '</form></div>'
            '<div class="card"><h3>导入项目包（管理员）</h3>'
            '<p class="muted">选一个 .json 项目包，同代号会整包覆盖（含资料）。上限 20MB。</p>'
            '<form method="post" action="/admin/projects/import" enctype="multipart/form-data">'
            '<input type="file" name="file" accept=".json,application/json" required> '
            '<button class="btn" type="submit">导入</button></form>'
            '<p class="muted" style="margin-top:14px">手机上找不到下载的文件？直接把项目包的链接粘进来，'
            '服务端自己去下载（只允许公网 http/https）。</p>'
            '<form method="post" action="/admin/projects/import-url">'
            '<input name="url" placeholder="https://…/项目包.json" required '
            'style="width:100%;padding:10px;border:1px solid #ccd;border-radius:8px">'
            '<button class="btn" type="submit" style="width:100%;margin-top:8px">从链接导入</button>'
            '</form></div>'
        )
    notice = ""
    q = request.query_params
    if q.get("imported"):
        notice = f'<div class="flash ok">已导入「{esc(q.get("imported"))}」的资料 {esc(q.get("docs", "0"))} 篇。</div>'
    if q.get("urlerr"):
        notice = f'<div class="flash err">从链接导入失败：{esc(q.get("urlerr"))}</div>'
    body = f'<h2>项目</h2><p class="muted">任务挂在项目下；没指定项目的任务按主项目算，AI 每一步都会带上项目背景与纪律。</p>{notice}{cards}{admin_box}'
    return HTMLResponse(render("项目", body, me, active="/projects", unread=unread_count(db, me)))


@app.get("/projects/{project_id}")
def project_detail(project_id: int, request: Request, db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not me:
        return RedirectResponse("/login", status_code=303)
    p = db.query(Project).filter(Project.id == project_id).first()
    if not p:
        raise HTTPException(status_code=404, detail="项目不存在")
    docs = (db.query(ProjectDoc).filter(ProjectDoc.project_id == p.id)
            .order_by(ProjectDoc.category, ProjectDoc.title).all())
    groups: dict = {}
    for d in docs:
        groups.setdefault(d.category or "文档", []).append(d)
    # v3.18：611 篇资料一次性渲染会把首屏 HTML 撑到几 MB，手机上直接卡死。
    # 默认每类只展开前 8 篇，其余给「展开全部」；正文摘要也截断，别整篇塞进 DOM。
    show_all = request.query_params.get("all") == "1"
    per_cat = 8
    doc_html = ""
    for cat, items in groups.items():
        shown = items if show_all else items[:per_cat]
        doc_html += (f'<h4>{esc(cat)}（{len(items)}）'
                     + ("" if show_all or len(items) <= per_cat else
                        f' <span class="muted" style="font-size:13px;font-weight:400">'
                        f'· 只显示前 {per_cat} 篇，<a href="/projects/{p.id}?all=1">展开全部 {len(items)} 篇</a></span>')
                     + '</h4>')
        for d in shown:
            size_kb = f"{d.size / 1024:.0f} KB" if d.size else ""
            excerpt = (d.excerpt or "")
            if len(excerpt) > 1200 and not show_all:
                excerpt = excerpt[:1200] + "…（展开全部后可看完整正文）"
            if excerpt:
                inner = (f'<pre style="white-space:pre-wrap;word-break:break-word;max-height:380px;'
                         f'overflow:auto;margin:8px 0 0">{esc(excerpt)}</pre>')
            else:
                inner = '<p class="muted" style="margin:8px 0 0">（只登记了位置，未收录正文）</p>'
            doc_html += (
                f'<details style="margin:6px 0;padding:6px 10px;border-left:2px solid #cbd5e1">'
                f'<summary style="cursor:pointer">{esc(d.title)}'
                f' <span class="muted">· {esc(d.ext)} {size_kb}</span></summary>'
                f'<p class="muted" style="margin:6px 0 0;font-size:12px">{esc(d.path)}</p>{inner}'
                '</details>'
            )
    if not docs:
        doc_html = '<p class="muted">还没有资料。管理员可以导入项目包。</p>'
    task_rows = ""
    for t in (db.query(Task).filter(Task.project_id == p.id)
              .order_by(Task.id.desc()).limit(20).all()):
        task_rows += (f'<tr><td>#{t.id}</td><td><a href="/tasks/{t.id}">{esc(t.title)}</a></td>'
                      f'<td>{esc(TASK_STATUS_TEXT.get(t.status, t.status))}</td>'
                      f'<td class="muted">{t.created_at.strftime("%m-%d %H:%M") if t.created_at else ""}</td>'
                      f'<td>{"✅ 有" if (t.result or "").strip() else "—"}</td></tr>')
    task_box = (f'<table><tr><th>#</th><th>任务</th><th>状态</th><th>建单</th><th>产出</th></tr>{task_rows}</table>'
                if task_rows else '<p class="muted">这个项目下还没有任务。</p>')

    # v3.20：任务产物落在项目里 —— 已完成任务的最终产出在这里汇总，不用一个个点进去找
    done_tasks = (db.query(Task).filter(Task.project_id == p.id, Task.status == "completed")
                  .order_by(Task.id.desc()).limit(10).all())
    if done_tasks:
        out = ""
        for t in done_tasks:
            stamp = t.completed_at.strftime("%m-%d %H:%M") if t.completed_at else ""
            body_txt = (t.result or "").strip()
            preview = body_txt[:300] + ("…" if len(body_txt) > 300 else "") if body_txt else "（这单没有留存汇总正文）"
            out += (f'<details style="margin:8px 0;padding:8px 10px;border-left:2px solid #27ae60">'
                    f'<summary style="cursor:pointer"><b>{esc(t.title)}</b> '
                    f'<span class="muted">· {stamp} · <a href="/tasks/{t.id}">看完整产出</a></span></summary>'
                    f'<pre style="white-space:pre-wrap;word-break:break-word;margin:8px 0 0;'
                    f'max-height:340px;overflow:auto">{esc(preview)}</pre></details>')
        result_box = (f'<div class="card"><h3>项目成果（{len(done_tasks)} 个已完成任务）</h3>'
                      f'<p class="muted">任务最终产出直接归档在项目里，按完成时间倒序。'
                      f'项目归档时这些还会沉淀成「项目记忆」。</p>{out}</div>')
    else:
        result_box = ('<div class="card"><h3>项目成果</h3>'
                      '<p class="muted">这个项目还没有已完成的任务。任务跑完后，最终产出会自动出现在这里。</p></div>')
    admin_ops = ""
    if is_admin(me) and not p.is_primary:
        admin_ops = (f'<form method="post" action="/projects/{p.id}/primary" style="display:inline">'
                     f'<button class="btn" type="submit">设为主项目</button></form> ')
    if is_admin(me) and p.status == "active":
        admin_ops += (f'<form method="post" action="/projects/{p.id}/archive" style="display:inline"'
                      f' onsubmit="return confirm(\'归档会把已完成任务的结论沉淀成一条项目记忆，之后不再出现在活跃列表。继续？\')">'
                      f'<button class="btn btn-ghost" type="submit">归档并沉淀经验</button></form>')
    sugg = suggest_knowledge(db, p.name + " " + (p.brief or ""), project_id=p.id, limit=4)
    if sugg:
        lih = "".join(
            f'<li style="margin:6px 0"><b>{esc(x["title"])}</b>'
            f' <span class="muted">（{esc(SOURCE_TEXT.get(x["source"], x["source"]))} · 命中 {x["matched"]}）</span><br>'
            f'<span class="muted" style="font-size:13px">{esc((x["content"] or "")[:160])}</span></li>'
            for x in sugg)
        exp_box = f'<div class="card" style="border-left:4px solid #2980b9"><h3>相关经验</h3><ul style="margin:0;padding-left:20px">{lih}</ul></div>'
    else:
        exp_box = ('<div class="card"><h3>相关经验</h3>'
                   '<p class="muted">还没有可推荐的记忆。项目归档或人工写一条后会出现在这里。</p></div>')
    rs = (db.query(Routine).filter(Routine.project_id == p.id)
          .order_by(Routine.at_time.asc()).all())
    rt_box = ("".join(
        f'<p style="margin:6px 0"><b>{esc(r.at_time)}</b> {esc(r.name)}'
        f' <span class="muted">· {esc(("平台自算" if r.executor else "等外部回填"))}'
        f' · 宽限 {r.grace_minutes} 分</span></p>' for r in rs)
        if rs else '<p class="muted">这个项目还没有例程。</p>')
    n_scripts = len(_local_scripts(db, p.id))
    body = (
        f'<h2>{esc(p.name)} {" " + PRIMARY_BADGE if p.is_primary else ""}</h2>'
        f'<p class="muted">代号 {esc(p.code)} · {"启用" if p.status == "active" else "已归档"}'
        f' · 资料 {len(docs)} 篇 · <a href="/projects/{p.id}/local-scripts">本机脚本登记（{n_scripts}）</a> · 建于 {p.created_at.strftime("%Y-%m-%d") if p.created_at else ""}</p>'
        f'{("<p class=muted style=font-size:12px>原资料位置：" + esc(p.source_path) + "（平台只读登记，不访问该路径）</p>") if p.source_path else ""}'
        f'<div class="card"><h3>背景与目标</h3>'
        f'<pre style="white-space:pre-wrap;word-break:break-word;margin:0">{esc(p.brief or "（未填写）")}</pre></div>'
        f'<div class="card"><h3>纪律与约束</h3>'
        f'<pre style="white-space:pre-wrap;word-break:break-word;margin:0">{esc(p.rules or "（未填写）")}</pre></div>'
        f'{admin_ops}'
        f'{exp_box}'
        f'<div class="card"><h3>资料（{len(docs)}）</h3>{doc_html}</div>'
        f'<div class="card"><h3>项目下的任务</h3>{task_box}</div>'
        f'{result_box}'
        f'<div class="card"><h3>例程（{len(rs)}）</h3>{rt_box}</div>'
    )
    return HTMLResponse(render(p.name, body, me, active="/projects", unread=unread_count(db, me)))


# --------------------------------------------------------------------------- v3.46 本机脚本登记
LOCAL_SCRIPT_CAT = "本机脚本"
LOCAL_SCRIPT_EXCERPT = 20000      # 单份脚本正文入库上限（字符）；超出只存前段并标注截断


def _local_scripts(db: Session, project_id: int):
    return (db.query(ProjectDoc)
            .filter(ProjectDoc.project_id == project_id,
                    ProjectDoc.category == LOCAL_SCRIPT_CAT)
            .order_by(ProjectDoc.created_at.desc()).all())


def _script_funcs(body: str, limit: int = 10) -> str:
    """从正文里挑出函数/类名，给 AI 一个"这脚本能干什么"的抓手，不用它去猜。"""
    names = re.findall(r"(?m)^\s*(?:async\s+)?(?:def|class)\s+([A-Za-z_][A-Za-z0-9_]*)", body or "")
    return "、".join(names[:limit]) + ("…" if len(names) > limit else "")


def _save_local_script(db: Session, project_id: int, path: str, body: str,
                       purpose: str = "", name: str = "") -> ProjectDoc:
    """同一路径重复登记就覆盖正文（不新增一堆同名的旧版本）。"""
    path = (path or "").strip()[:400]
    body = (body or "").replace("\r\n", "\n").strip()
    full = len(body)
    store = body[:LOCAL_SCRIPT_EXCERPT]
    if full > LOCAL_SCRIPT_EXCERPT:
        store += f"\n…（正文共 {full} 字，平台只存前 {LOCAL_SCRIPT_EXCERPT} 字，后面没存）"
    title = (name or os.path.basename(path) or "本机脚本").strip()[:200]
    if purpose.strip():
        title = f"{title} · {purpose.strip()[:40]}"
    doc = None
    if path:
        doc = (db.query(ProjectDoc)
               .filter(ProjectDoc.project_id == project_id,
                       ProjectDoc.category == LOCAL_SCRIPT_CAT,
                       ProjectDoc.path == path).first())
    if not doc:
        doc = ProjectDoc(project_id=project_id, category=LOCAL_SCRIPT_CAT, path=path)
        db.add(doc)
    doc.title = title
    doc.ext = (os.path.splitext(path or title)[1] or "")[:10]
    doc.size = full
    doc.excerpt = store
    doc.created_at = datetime.now()
    return doc


@app.get("/projects/{project_id}/local-scripts")
def local_scripts_page(project_id: int, request: Request, db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not me:
        return RedirectResponse("/login", status_code=303)
    p = db.query(Project).filter(Project.id == project_id).first()
    if not p:
        raise HTTPException(status_code=404, detail="项目不存在")
    rows = _local_scripts(db, p.id)
    notice = ""
    if request.query_params.get("ok"):
        notice = f'<p style="color:#27ae60">{esc(request.query_params.get("ok"))}</p>'
    if request.query_params.get("err"):
        notice = f'<p style="color:#c0392b">{esc(request.query_params.get("err"))}</p>'

    lis = ""
    for d in rows:
        funcs = _script_funcs(d.excerpt or "")
        lis += (f'<details style="margin:8px 0;padding:8px 10px;border-left:2px solid #6366f1">'
                f'<summary style="cursor:pointer"><b>{esc(d.title)}</b> '
                f'<span class="muted">· {d.size or 0} 字 · {d.created_at.strftime("%m-%d %H:%M") if d.created_at else ""}</span></summary>'
                f'<p class="muted" style="margin:6px 0;font-size:12px;word-break:break-all">'
                f'{esc(d.path or "（没填路径）")}</p>'
                f'{"<p class=muted style=font-size:12px>函数/类：" + esc(funcs) + "</p>" if funcs else ""}'
                f'<pre style="white-space:pre-wrap;word-break:break-word;max-height:300px;overflow:auto;'
                f'margin:6px 0 0;font-size:12px">{esc((d.excerpt or "")[:2000])}</pre>'
                + (f'<form method="post" action="/projects/{p.id}/local-scripts/{d.id}/delete" style="margin-top:6px">'
                   f'<button class="btn btn-ghost" type="submit">删除这条登记</button></form>'
                   if is_admin(me) else "")
                + '</details>')
    list_box = (f'<div class="card"><h3>已登记（{len(rows)}）</h3>'
                f'<p class="muted">这些脚本本体在你本机（Termux / 电脑），平台跑不到那些路径；'
                f'但正文已经存在这里，AI 第 4 步可以引用，引用时会写清是哪一条。</p>{lis}</div>'
                if rows else
                '<div class="card"><h3>已登记（0）</h3><p class="muted">还没有登记任何本机脚本。'
                '第 4 步现在只能说「本机脚本我看不到」，登记之后才能真引用里面的函数和参数。</p></div>')

    form_box = ""
    if is_admin(me):
        form_box = f'''
<div class="card"><h3>登记一份脚本（粘贴正文）</h3>
<p class="muted">打开 Termux 里的脚本，全选复制，粘到下面。路径尽量写全，平台按路径去重——同一路径再登记会覆盖旧版。</p>
<form method="post" action="/projects/{p.id}/local-scripts/paste">
  <p><label>本机路径<br><input name="path" style="width:100%" placeholder="/home/user/Doubao/chats/38462644801309186/scripts/rt_push.py"></label></p>
  <p><label>一句话用途（选填）<br><input name="purpose" style="width:100%" placeholder="推行情与纪律值到 App"></label></p>
  <p><label>正文<br><textarea name="body" rows="10" style="width:100%;font-family:monospace" placeholder="把脚本内容粘进来"></textarea></label></p>
  <button class="btn" type="submit">登记</button>
</form></div>
<div class="card"><h3>登记脚本文件（可多选）</h3>
<p class="muted">手机上「文件」里能选到的脚本可以直接传，一次可传多个；文件名会当标题，路径留在你填的目录前缀下。</p>
<form method="post" action="/projects/{p.id}/local-scripts/upload" enctype="multipart/form-data">
  <p><label>目录前缀（选填）<br><input name="path_prefix" style="width:100%" placeholder="/home/user/Doubao/chats/38462644801309186"></label></p>
  <p><label>一句话用途（选填）<br><input name="purpose" style="width:100%" placeholder="交易脚本"></label></p>
  <p><label>选文件<br><input type="file" name="files" multiple accept=".py,.sh,.js,.json,.md,.txt,.csv"></label></p>
  <button class="btn" type="submit">上传并登记</button>
</form></div>
<div class="card"><h3>为什么要在平台里存一份</h3>
<p class="muted">平台在 Railway 上，读不到你手机的 Termux，也读不到 /home/user/Doubao/chats/…。
不登记，AI 写第 4 步时只能凭猜测说「会调用某脚本」，却不知道它真实的参数、门槛和退出码。
登记后第 4 步会拿到脚本正文摘录与函数清单，写出来的改动才对得上你本机实际在跑的那份。</p></div>
'''

    body = (f'<h2>{esc(p.name)} · 本机脚本登记</h2>'
            f'<p class="muted"><a href="/projects/{p.id}">← 回项目</a>'
            f' · 这类资料只服务于「执行处理 / 任务执行」两步，其余步骤不会带。</p>'
            f'{notice}{list_box}{form_box}')
    return HTMLResponse(render("本机脚本", body, me, active="/projects", unread=unread_count(db, me)))


@app.post("/projects/{project_id}/local-scripts/paste")
async def local_script_paste(project_id: int, request: Request, db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    p = db.query(Project).filter(Project.id == project_id).first()
    if not p:
        return RedirectResponse(url="/projects?err=项目不存在", status_code=303)
    form = await request.form()
    path = (form.get("path") or "").strip()
    body_txt = (form.get("body") or "").strip()
    purpose = (form.get("purpose") or "").strip()
    if not body_txt:
        return RedirectResponse(url=f"/projects/{p.id}/local-scripts?err=正文是空的，先把脚本内容粘进来", status_code=303)
    doc = _save_local_script(db, p.id, path, body_txt, purpose)
    log_message(db, "本机脚本", f"登记本机脚本「{doc.title}」（{doc.size} 字），路径 {doc.path or '未填'}", me)
    audit(db, me, "登记本机脚本", "project_doc", doc.id, f"{doc.title} {doc.path}", request)
    db.commit()
    return RedirectResponse(url=f"/projects/{p.id}/local-scripts?ok=已登记「{url_quote(doc.title)}」", status_code=303)


@app.post("/projects/{project_id}/local-scripts/upload")
async def local_script_upload(project_id: int, request: Request, db: Session = Depends(get_db),
                              files: List[UploadFile] = File(default=[]),
                              path_prefix: str = Form(""), purpose: str = Form("")):
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    p = db.query(Project).filter(Project.id == project_id).first()
    if not p:
        return RedirectResponse(url="/projects?err=项目不存在", status_code=303)
    prefix = (path_prefix or "").strip().rstrip("/")
    n, skipped = 0, []
    for f in files or []:
        raw = await f.read()
        if not raw:
            skipped.append(f.filename or "(无名)")
            continue
        if len(raw) > 2 * 1024 * 1024:
            skipped.append((f.filename or "(无名)") + " 太大(>2MB)")
            continue
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            text = raw.decode("utf-8", "replace")
        path = f"{prefix}/{(f.filename or '')}" if prefix else (f.filename or "")
        path = path.replace("//", "/")
        _save_local_script(db, p.id, path, text, purpose, name=f.filename or "")
        n += 1
    if n:
        log_message(db, "本机脚本", f"上传登记 {n} 份本机脚本到「{p.name}」（{prefix or '无目录前缀'}）", me)
        audit(db, me, "上传本机脚本", "project", p.id, f"{n} 份", request)
        db.commit()
    tail = f"；跳过 {'、'.join(skipped[:3])}" if skipped else ""
    if n:
        url = f"/projects/{p.id}/local-scripts?ok={url_quote(f'已登记 {n} 份脚本' + tail)}"
    else:
        url = f"/projects/{p.id}/local-scripts?err={url_quote('没有可登记的文件' + tail)}"
    return RedirectResponse(url=url, status_code=303)


@app.post("/projects/{project_id}/local-scripts/{doc_id}/delete")
def local_script_delete(project_id: int, doc_id: int, request: Request, db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    d = (db.query(ProjectDoc)
         .filter(ProjectDoc.id == doc_id, ProjectDoc.project_id == project_id,
                 ProjectDoc.category == LOCAL_SCRIPT_CAT).first())
    if not d:
        return RedirectResponse(url=f"/projects/{project_id}/local-scripts?err=这条登记不存在", status_code=303)
    title = d.title
    db.delete(d)
    log_message(db, "本机脚本", f"删除本机脚本登记「{title}」", me)
    audit(db, me, "删除本机脚本", "project_doc", doc_id, title, request)
    db.commit()
    return RedirectResponse(url=f"/projects/{project_id}/local-scripts?ok=已删除「{url_quote(title)}」", status_code=303)


@app.post("/projects/{project_id}/primary")
def set_primary_project(project_id: int, request: Request, db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    p = db.query(Project).filter(Project.id == project_id).first()
    if not p:
        raise HTTPException(status_code=404, detail="项目不存在")
    db.query(Project).update({Project.is_primary: False}, synchronize_session=False)
    p.is_primary = True
    p.updated_at = datetime.now()
    audit(db, me, "设为主项目", "project", p.id, f"{p.name}（{p.code}）", request)
    db.commit()
    return RedirectResponse("/projects", status_code=303)


@app.post("/projects/from-template")
async def project_from_template(request: Request, db: Session = Depends(get_db)):
    """v3.13（6.1）：选个模板、给个名字，项目骨架就出来了 —— 不用每次从空白写纪律。"""
    user = get_user_optional(request, db)
    if not user or not is_admin(user):
        return RedirectResponse("/login", status_code=303)
    form = await request.form()
    tcode = (form.get("template") or "").strip()
    name = (form.get("name") or "").strip()
    pcode = (form.get("code") or "").strip() or "p" + secrets.token_hex(3)
    tpl = db.query(ProjectTemplate).filter(ProjectTemplate.code == tcode).first()
    if not tpl:
        return RedirectResponse("/projects?err=模板不存在", status_code=303)
    if not name:
        return RedirectResponse("/projects?err=项目名不能为空", status_code=303)
    p = create_project_from_template(db, tpl, name, pcode)
    audit(db, user, "从模板建项目", "project", p.id, f"{tpl.name} → {name}", request)
    log_message(db, "项目", f"按模板「{tpl.name}」新建项目「{name}」（代号 {pcode}），纪律与例程已就位。", user)
    db.commit()
    return RedirectResponse(f"/projects/{p.id}", status_code=303)


@app.post("/projects/{project_id}/archive")
async def project_archive(request: Request, project_id: int, db: Session = Depends(get_db)):
    """归档项目并沉淀一条项目记忆（6.2）。归档 = 这个项目的事暂时结束，但经验要留下。"""
    user = get_user_optional(request, db)
    if not user or not is_admin(user):
        return RedirectResponse("/login", status_code=303)
    p = db.query(Project).filter(Project.id == project_id).first()
    if not p:
        raise HTTPException(status_code=404, detail="项目不存在")
    p.status = "archived"
    p.is_primary = False
    db.commit()
    n = settle_project_memory(db, p)
    audit(db, user, "归档项目", "project", p.id, f"{p.name}，沉淀 {n} 条记忆", request)
    db.commit()
    return RedirectResponse("/knowledge?ok=已归档并沉淀", status_code=303)


@app.post("/admin/projects/import-url")
async def import_project_url(request: Request, db: Session = Depends(get_db)):
    """服务端去下载项目包再导入：手机上找不到下载文件时的替代路径（v3.15）。"""
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    form = await request.form()
    url = (form.get("url") or "").strip()
    bad = _http_url_safe(url)
    if bad:
        return RedirectResponse(f"/projects?urlerr={url_quote('链接不可用：' + bad)}", status_code=303)
    try:
        import httpx
        async with httpx.AsyncClient(timeout=120, follow_redirects=True) as c:
            r = await c.get(url)
        if r.status_code != 200:
            raise ValueError(f"下载失败，对方返回 HTTP {r.status_code}")
        raw = r.content
        if len(raw) > PROJECT_IMPORT_LIMIT:
            raise ValueError(f"项目包超过 20MB（下载到 {len(raw) // 1024}KB）")
        payload = json.loads(raw.decode("utf-8", errors="replace"))
        if not isinstance(payload, dict):
            raise ValueError("项目包必须是 JSON 对象")
        p, n, rn = import_project_payload(db, payload)
    except ValueError as e:
        return RedirectResponse(f"/projects?urlerr={url_quote(str(e)[:140])}", status_code=303)
    except Exception as e:
        return RedirectResponse(f"/projects?urlerr={url_quote(type(e).__name__ + '：' + str(e)[:120])}", status_code=303)
    audit(db, me, "从链接导入项目包", "project", p.id, f"{p.name}：资料 {n} 篇、例程 {rn} 条", request)
    db.commit()
    return RedirectResponse(f"/projects?imported={p.name}&docs={n}", status_code=303)


@app.post("/admin/projects/import")
async def import_project(request: Request, db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    form = await request.form()
    up = form.get("file")
    if up is None or not getattr(up, "filename", ""):
        return RedirectResponse("/projects", status_code=303)
    raw = await up.read()
    if len(raw) > PROJECT_IMPORT_LIMIT:
        raise HTTPException(status_code=413, detail="项目包超过 20MB")
    try:
        payload = json.loads(raw.decode("utf-8", errors="replace"))
        if not isinstance(payload, dict):
            raise ValueError("项目包必须是 JSON 对象")
        p, n, rn = import_project_payload(db, payload)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    audit(db, me, "导入项目包", "project", p.id, f"{p.name}：资料 {n} 篇、例程 {rn} 条", request)
    db.commit()
    return RedirectResponse(f"/projects?imported={p.name}&docs={n}", status_code=303)


# --------------------------------------------------------------------------- v3.9 例程页面与回填接口
_WEEKDAY_CN = {"1": "周一", "2": "周二", "3": "周三", "4": "周四", "5": "周五", "6": "周六", "7": "周日"}
ROUTINE_STATE_TEXT = {"": "未到点", "pending": "已建单·待回填", "ok": "已回填·通过",
                      "fail": "已回填·失败", "timeout": "超时未回填", "skipped": "今日跳过"}
ROUTINE_STATE_COLOR = {"": "#95a5a6", "pending": "#f39c12", "ok": "#27ae60",
                       "fail": "#e74c3c", "timeout": "#e67e22", "skipped": "#7f8c8d"}


def _routine_state_today(r: Routine, today: str) -> str:
    if (r.last_run_date or "") != today:
        return ""
    return r.last_status or "pending"


def _egress_text() -> str:
    e = EGRESS_STATE
    if not e.get("at"):
        return "还没探过（进程刚起，几秒后再看）"
    if e.get("ok"):
        return ("<b style='color:#27ae60'>通</b>（" + esc(e.get('host', '')) + "，HTTP "
                + str(e.get('http')) + "，" + str(e.get('rows')) + " 根K线，"
                + str(e.get('ms')) + "ms，探于 " + esc(e.get('at', '')) + "）")
    return ("<b style='color:#e74c3c'>不通</b>（" + esc(e.get('host', '')) + "，HTTP "
            + str(e.get('http')) + "，" + str(e.get('ms')) + "ms，"
            + esc(e.get('err', '')) + "，探于 " + esc(e.get('at', '')) + "）")


def _selfcompute_panel(rows, admin: bool) -> str:
    """把「还没交给平台」的例程分成两拨：能接的（给按钮）和接不了的（给理由）。"""
    can, cannot = [], []
    for r in rows:
        if (r.executor or "").strip():
            continue
        sug, why = suggest_selfcompute(r)
        blocks, notes = coverage_info(r)
        if blocks:
            cannot.append((r, sug, "平台替不了：" + blocks[0]))
        elif sug and notes:                     # 复合动作：只能代一环，不算「能接」
            cannot.append((r, sug, "复合动作，只能代「" + sug + "」一环；还有：" + notes[0]))
        elif sug:
            can.append((r, sug, why))
        else:
            cannot.append((r, sug, why))
    if not can and not cannot:
        return ""
    head = (f'<div class="card"><h3 style="margin-top:0">平台能接的手动活</h3>'
            f'<p class="muted">现在还等外部回填的有 <b>{len(can) + len(cannot)}</b> 条：'
            f'其中 <b style="color:#8e44ad">{len(can)}</b> 条平台有对应代码、能改成自算；'
            f'<b style="color:#e67e22">{len(cannot)}</b> 条替不了或只能代一环（下面逐条写原因）。</p>'
            f'<p class="muted">口径：只有「整条都能由平台做完」的才给紫色按钮；'
            f'复合动作（如「全链路自检」「开盘刷新」）平台只代其中一环，给按钮会让你误以为整条完成了。</p>')
    items = ""
    for r, sug, why in can:
        items += (f'<li>{esc(r.at_time)} <b>{esc(r.name)}</b> → 可改 <code>{esc(sug)}</code>'
                  f'<span class="muted">（{esc(why)}）</span></li>')
    if items:
        head += f'<p style="margin:8px 0 4px"><b>能接的</b>（在表格里点「改成平台自算」即可）：</p><ul>{items}</ul>'
    items2 = ""
    for r, sug, why in cannot:
        items2 += f'<li>{esc(r.at_time)} <b>{esc(r.name)}</b><span class="muted">：{esc(why)}</span></li>'
    if items2:
        head += (f'<p style="margin:8px 0 4px"><b>接不了的</b>（平台不假装能做）：</p>'
                 f'<ul class="muted">{items2}</ul>')
    return head + '</div>'


@app.get("/routines/dashboard", response_class=HTMLResponse)
def routines_dashboard(request: Request, db: Session = Depends(get_db)):
    """v3.53：例程执行器看板 —— 哪些是平台自己在跑的、哪些只是等外面回填，一眼看清。
    只报能查证的数：耗时一律写清口径（建单→回填的间隔，不是计算耗时）。"""
    me = get_user_optional(request, db)
    if not me:
        return RedirectResponse("/login", status_code=303)
    now = now_bj()
    today = now.strftime("%Y-%m-%d")
    rows = db.query(Routine).order_by(Routine.at_time, Routine.id).all()

    weekdays_today = str(now.isoweekday())
    stat = {"auto": [0, 0], "ext": [0, 0], "timeout": 0}     # [该跑, 已完成]
    body_rows, week_rows = "", ""
    for r in rows:
        ex = (r.executor or "").strip()
        kind = "auto" if ex else "ext"
        due_today = r.status == "active" and weekdays_today in (r.weekdays or "")
        task = (db.query(Task).filter(Task.routine_id == r.id, Task.run_date == today)
                .order_by(Task.id.desc()).first())
        st = _routine_state_today(r, today) if r.status == "active" else "paused"
        state_text = ROUTINE_STATE_TEXT.get(st, "已暂停")
        state_color = ROUTINE_STATE_COLOR.get(st, "#95a5a6")
        if r.status == "active" and (r.weekdays or "") and weekdays_today not in r.weekdays:
            state_text, state_color = "今日不排（" + _WEEKDAY_CN.get(weekdays_today, "") + "）", "#95a5a6"
        if due_today:
            stat[kind][0] += 1
            if st in ("ok", "fail", "skipped"):
                stat[kind][1] += 1
            if st == "timeout":
                stat["timeout"] += 1

        # 耗时口径：建单 → 回填/完成的间隔
        dur = "—"
        if task and task.completed_at and task.created_at:
            secs = int((task.completed_at - task.created_at).total_seconds())
            dur = f"{secs}s（建单→回填）" if secs < 3600 else f"{secs // 60}min（建单→回填）"
        elif task and st in ("pending", "timeout"):
            mins = int((datetime.now() - task.created_at).total_seconds() // 60) if task.created_at else 0
            dur = f"已等 {mins}min（建单→此刻）"

        result = (r.last_report or "").strip().replace("\n", " ")
        if len(result) > 90:
            result = result[:90] + "…"
        if not result:
            result = ("最近回填 " + r.last_report_at.strftime("%m-%d %H:%M")) if r.last_report_at else "还没回填过"
        ops = ""
        # v3.56：给「还没交给平台」的例程一条明确判定 —— 能接的给按钮，不能接的说清为什么
        adv = ""
        blocks, notes = coverage_info(r)
        warn_style = "color:#b9770e;font-size:12px;margin-top:4px"
        if not ex:
            sug, why = suggest_selfcompute(r)
            if blocks:
                adv = (f'<div style="{warn_style}">⚠️ 平台替不了：{esc(blocks[0])}'
                       + (f'<br>另有：{esc("；".join(notes[:1]))}' if notes else '') + '</div>')
            elif sug and notes:
                # 复合动作：平台只能代其中一环 —— 不给「一键改成自算」，改了就成假绿
                adv = (f'<div style="{warn_style}">⚠️ 复合动作，平台只能代其中一环（{esc(sug)}）：'
                       f'{esc(why)}<br>这条还有 —— {esc("；".join(notes[:2]))}。'
                       f'改成自算会让本行显示「完成」而其它环节没人做。真要改，用左边的「指定执行器」。</div>')
            elif sug and is_admin(me) and r.status == "active":
                adv = (f'<div style="margin-top:4px"><form method="post" '
                       f'action="/routines/{r.id}/selfcompute" style="display:inline">'
                       f'<button class="btn btn-sm" style="background:#8e44ad">改成平台自算（{esc(sug)}）</button>'
                       f'</form><div class="muted" style="font-size:12px;margin-top:2px">'
                       f'{esc(why)}</div></div>')
            elif sug:
                adv = (f'<div class="muted" style="font-size:12px;margin-top:4px">'
                       f'可改平台自算（{esc(sug)}）：{esc(why)}</div>')
            else:
                adv = (f'<div class="muted" style="font-size:12px;margin-top:4px">'
                       f'平台替不了：{esc(why)}</div>')
        elif blocks or notes:
            extra = (blocks + notes)[:2]
            adv = (f'<div style="{warn_style}">⚠️ 平台只做「{esc(ex)}」这一环；这条还包括 —— '
                   f'{esc("；".join(extra))}。别把本行「完成」当整条完成。</div>')
        if is_admin(me) and r.status == "active":
            if ex and st not in ("ok", "fail", "skipped"):
                ops += (f'<form method="post" action="/routines/{r.id}/run-now" style="display:inline">'
                        f'<button class="btn btn-sm" style="background:#27ae60">立即跑</button></form> ')
            if not ex and st in ("pending", "timeout"):
                ops += (f'<form method="post" action="/routines/{r.id}/nudge" style="display:inline">'
                        f'<button class="btn btn-ghost btn-sm">催办</button></form> ')
        if task:
            ops += f'<a class="muted" style="font-size:13px" href="/tasks/{task.id}">详情</a> '
        # v3.57：关键词判不出来时的手动出口 —— 每条例程都能自己指定执行器 / 改回等外部回填
        if is_admin(me):
            opts = ""
            for val, label in (("", "等外部回填（外面跑完再回填）"),
                               ("fetch_daily", "fetch_daily · 抓日线并写库"),
                               ("gate_calc", "gate_calc · 算池等权 20 日闸门"),
                               ("quote_fresh", "quote_fresh · 查行情新鲜度")):
                opts += (f'<option value="{val}"'
                         f'{" selected" if (r.executor or "") == val else ""}>{esc(label)}</option>')
            ops += (
                f'<details style="display:inline-block;margin-left:6px">'
                f'<summary style="cursor:pointer;font-size:12px;color:#2c3e50">指定执行器</summary>'
                f'<form method="post" action="/routines/{r.id}/executor" style="margin-top:4px">'
                f'<select name="executor" style="padding:6px;border-radius:8px;border:1px solid #ddd">'
                f'{opts}</select> '
                f'<button class="btn btn-sm" style="background:#3498db">保存</button></form>'
                f'<div class="muted" style="font-size:12px;max-width:220px">'
                f'手动指定优先于上面的自动判定；选「等外部回填」就是改回去。</div>'
                f'</details>')

        # 近 7 天：该跑几天、真完成几天
        d_need = d_done = 0
        for i in range(7):
            d = (now - timedelta(days=i))
            if str(d.isoweekday()) not in (r.weekdays or ""):
                continue
            if r.status != "active" and i == 0:
                continue
            d_need += 1
            t2 = (db.query(Task).filter(Task.routine_id == r.id,
                                        Task.run_date == d.strftime("%Y-%m-%d")).first())
            if t2 and t2.status == "completed":
                d_done += 1
        body_rows += (
            f'<tr><td style="white-space:nowrap">{esc(r.at_time)}</td>'
            f'<td>{esc(r.name)}<div class="muted" style="font-size:12px">'
            f'{"平台自算 · " + esc(ex) if ex else "等外部回填"}</div></td>'
            f'<td><span class="badge" style="background:{state_color}">'
            f'{esc(state_text)}</span></td>'
            f'<td class="muted" style="font-size:12px">{esc(dur)}</td>'
            f'<td style="font-size:13px">{esc(result) or "—"}</td>'
            f'<td class="muted" style="font-size:12px">{d_done}/{d_need}</td>'
            f'<td>{ops}{adv}</td></tr>'
        )
    if not rows:
        body_rows = '<tr><td colspan="7" class="muted">还没有例程。</td></tr>'

    def _bar(done: int, need: int, color: str) -> str:
        pct = int(done / need * 100) if need else 0
        return (f'<div class="progress"><i style="width:{pct}%;background:{color}"></i></div>'
                f'<span class="muted">{done}/{need}（{pct}%）</span>')

    notice = ""
    if request.query_params.get("ok"):
        notice = f'<div class="flash ok">{esc(request.query_params.get("ok"))}</div>'
    if request.query_params.get("err"):
        notice += f'<div class="flash err">{esc(request.query_params.get("err"))}</div>'

    off_day = all(str(weekdays_today) not in (r.weekdays or "") for r in rows) if rows else False
    body = (
        f'<h2>例程执行器看板</h2>{notice}'
        + (f'<div class="flash ok">今天是{_WEEKDAY_CN.get(weekdays_today, "")}，'
           f'不在任何例程的排班星期里（多数是周一至周五）。下表是每条最近一次的情况，'
           f'想补跑就点「立即跑」（仅平台自算的能补）。</div>' if off_day else '')
        + f'<p class="muted">只报能查证的数：<b>耗时一律是「建单 → 回填」的间隔</b>，不是脚本计算耗时；'
        f'「近7天」按例程自己的星期设置算该跑几天、真完成几天。北京时间 {now.strftime("%Y-%m-%d %H:%M")}。</p>'
        f'<div class="card"><h3 style="margin-top:0">今天（{esc(today)}）</h3>'
        f'<p style="margin:6px 0"><b style="color:#27ae60">平台自算</b>：{stat["auto"][1]}/{stat["auto"][0]} 条完成</p>'
        + _bar(stat["auto"][1], stat["auto"][0], "linear-gradient(90deg,#27ae60,#2ecc71)")
        + f'<p style="margin:12px 0 6px"><b style="color:#e67e22">等外部回填</b>：'
          f'{stat["ext"][1]}/{stat["ext"][0]} 条完成，超时 {stat["timeout"]} 条</p>'
        + _bar(stat["ext"][1], stat["ext"][0], "linear-gradient(90deg,#e67e22,#f39c12)")
        + '</div>'
        f'<div class="card"><table>'
        f'<tr><th>时间</th><th>例程 / 执行器</th><th>今天状态</th><th>耗时</th>'
        f'<th>结果</th><th>近7天</th><th>操作</th></tr>{body_rows}</table></div>'
        f'<p class="muted">说明：「立即跑」只在平台自算的例程上出现，点了会真的再跑一次并回填；'
        f'「催办」只写平台内提醒与流水，<b>不会替你发飞书</b>——平台没有你外部的推送凭据。</p>'
        + _selfcompute_panel(rows, is_admin(me))
        + f'<p class="muted">行情源出网探针：{_egress_text()}</p>'
        f'<p><a class="btn btn-ghost btn-sm" href="/routines">← 回例程列表</a></p>'
    )
    return HTMLResponse(render("例程看板", body, me, active="/routines", unread=unread_count(db, me)))


@app.post("/routines/{rid}/run-now")
async def routine_run_now(rid: int, request: Request, db: Session = Depends(get_db)):
    """v3.53：平台自算的例程可以在这里补跑一次（外部回填的替不了，明说）。"""
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    r = db.query(Routine).filter(Routine.id == rid).first()
    if not r:
        return RedirectResponse("/routines/dashboard?err=例程不存在", status_code=303)
    if not (r.executor or "").strip():
        return RedirectResponse(
            url="/routines/dashboard?err=" + url_quote("这条是等外部回填的，平台替它跑不了；只能在平台外跑完再回填"),
            status_code=303)
    now = now_bj()
    st = _routine_state_today(r, now.strftime("%Y-%m-%d"))
    if st in ("ok", "fail", "skipped"):
        return RedirectResponse(
            url="/routines/dashboard?err=" + url_quote(f"今天已经是「{ROUTINE_STATE_TEXT.get(st, st)}」，不重复跑"),
            status_code=303)
    t = create_task_for_routine(db, r, now)
    log_message(db, "例程自算", f"「{r.name}」被 {me.username} 手动补跑一次。", me, t.id)
    db.commit()
    asyncio.create_task(_exec_routine_async(r.id))
    return RedirectResponse(url="/routines/dashboard?ok=" + url_quote(f"「{r.name}」已开始跑，几秒后刷新本页看结果"),
                            status_code=303)


@app.post("/routines/{rid}/selfcompute")
def routine_selfcompute(rid: int, request: Request, db: Session = Depends(get_db)):
    """v3.56：把一条等外部回填的例程改成平台自算。
    只认平台真有代码的几类（抓日线 / 闸门 / 行情新鲜度）；替不了的一律拒绝并说清原因。"""
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    r = db.query(Routine).filter(Routine.id == rid).first()
    if not r:
        return RedirectResponse("/routines/dashboard?err=例程不存在", status_code=303)
    if (r.executor or "").strip():
        return RedirectResponse(
            url="/routines/dashboard?ok=" + url_quote(f"「{r.name}」已经是平台自算（{r.executor}），不用改"),
            status_code=303)
    sug, why = suggest_selfcompute(r)
    if not sug:
        return RedirectResponse(
            url="/routines/dashboard?err=" + url_quote(f"平台替不了「{r.name}」：{why}"), status_code=303)
    r.executor = sug
    log_message(db, "例程自算", f"「{r.name}」由 {me.username} 改成平台自算（{sug}）：{why}", me)
    audit(db, me, "例程改自算", "routine", rid, f"{r.name} → {sug}", request)
    db.commit()
    return RedirectResponse(
        url="/routines/dashboard?ok=" + url_quote(
            f"「{r.name}」已改成平台自算（{sug}）。下次到点平台自己跑；想马上试就点「立即跑」"),
        status_code=303)


ROUTINE_EXECUTORS = ("", "fetch_daily", "gate_calc", "quote_fresh")


@app.post("/routines/{rid}/executor")
async def routine_set_executor(rid: int, request: Request, db: Session = Depends(get_db)):
    """v3.57：手动指定执行器（或改回等外部回填）。
    为什么要有这个：自动判定是按名字+清单文字猜的，猜不中时不能让你无路可走。"""
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    r = db.query(Routine).filter(Routine.id == rid).first()
    if not r:
        return RedirectResponse("/routines/dashboard?err=例程不存在", status_code=303)
    form = await request.form()
    want = (form.get("executor") or "").strip()
    if want not in ROUTINE_EXECUTORS:
        return RedirectResponse(
            url="/routines/dashboard?err=" + url_quote(f"没有这个执行器：{want or '（空）'}"),
            status_code=303)
    before = (r.executor or "").strip()
    if before == want:
        return RedirectResponse(
            url="/routines/dashboard?ok=" + url_quote(f"「{r.name}」本来就是「{want or '等外部回填'}」，没改"),
            status_code=303)
    r.executor = want or None
    log_message(db, "例程自算",
                f"「{r.name}」执行器由 {me.username} 手动改为「{want or '等外部回填'}」（原：{before or '等外部回填'}）", me)
    audit(db, me, "例程改执行器", "routine", rid, f"{before or '外部'} → {want or '外部'}", request)
    db.commit()
    tip = (f"「{r.name}」改为平台自算（{want}），下次到点平台自己跑" if want else
           f"「{r.name}」改回等外部回填")
    return RedirectResponse(url="/routines/dashboard?ok=" + url_quote(tip), status_code=303)


@app.post("/routines/{rid}/nudge")
def routine_nudge(rid: int, request: Request, db: Session = Depends(get_db)):
    """v3.53：催办只写平台内提醒与流水 —— 平台没有外部推送凭据，不假装发了飞书。"""
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    r = db.query(Routine).filter(Routine.id == rid).first()
    if not r:
        return RedirectResponse("/routines/dashboard?err=例程不存在", status_code=303)
    today = now_bj().strftime("%Y-%m-%d")
    task = (db.query(Task).filter(Task.routine_id == r.id, Task.run_date == today)
            .order_by(Task.id.desc()).first())
    log_message(db, "例程催办",
                f"「{r.name}」到点还没回填，已催办（平台内提醒；外部脚本要你自己去跑）。", me,
                task.id if task else None)
    db.commit()
    return RedirectResponse(url="/routines/dashboard?ok=" + url_quote(f"已催办「{r.name}」：写了平台提醒，快去外部环境跑完回填"),
                            status_code=303)


@app.get("/routines")
def routines_page(request: Request, db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not me:
        return RedirectResponse("/login", status_code=303)
    now = now_bj()
    today = now.strftime("%Y-%m-%d")
    rows = db.query(Routine).order_by(Routine.at_time, Routine.id).all()
    done = sum(1 for r in rows if _routine_state_today(r, today) in ("ok", "fail", "skipped"))
    body_rows = ""
    for r in rows:
        st = _routine_state_today(r, today) if r.status == "active" else "paused"
        text = ROUTINE_STATE_TEXT.get(st, "已暂停")
        color = ROUTINE_STATE_COLOR.get(st, "#95a5a6")
        proj = db.query(Project).filter(Project.id == r.project_id).first()
        last = r.last_report_at.strftime("%m-%d %H:%M") if r.last_report_at else "—"
        ops = ""
        if is_admin(me):
            if r.status == "active":
                ops += (f'<form method="post" action="/routines/{r.id}/run" style="display:inline">'
                        f'<button class="btn btn-sm" type="submit">立即建单</button></form> '
                        f'<form method="post" action="/routines/{r.id}/skip" style="display:inline">'
                        f'<button class="btn btn-ghost btn-sm" type="submit">今日跳过</button></form> '
                        f'<form method="post" action="/routines/{r.id}/toggle" style="display:inline">'
                        f'<button class="btn btn-ghost btn-sm" type="submit">暂停</button></form>')
            else:
                ops += (f'<form method="post" action="/routines/{r.id}/toggle" style="display:inline">'
                        f'<button class="btn btn-sm" type="submit">恢复</button></form>')
        body_rows += (
            f'<tr><td style="white-space:nowrap">{esc(r.at_time)}</td>'
            f'<td>{esc(r.name)}<div class="muted" style="font-size:12px">'
            f'{esc(proj.name) if proj else "—"} · {esc(r.code)}'
            f'{(" · <b>平台自算</b>" if (r.executor or "").strip() else " · 等外部回填")}</div></td>'
            f'<td><span class="badge" style="background:{color}">{esc(text)}</span></td>'
            f'<td class="muted" style="font-size:12px">{esc(last)}</td><td>{ops}</td></tr>'
        )
    if not rows:
        body_rows = ('<tr><td colspan="5" class="muted">还没有例程。'
                     '导入项目包时会一起带进来。</td></tr>')
    token_box = ""
    p = _primary_project(db)
    if is_admin(me) and p:
        tok = _ensure_project_token(db, p)
        base = str(request.base_url).rstrip("/")
        token_box = (
            f'<div class="card"><h3>回填令牌（{esc(p.name)}）</h3>'
            f'<p class="muted">外部脚本跑完后用这个令牌回填。别发到群里。</p>'
            f'<pre style="white-space:pre-wrap;word-break:break-all;margin:8px 0">'
            f'X-Project-Token: {esc(tok)}</pre>'
            f'<pre style="white-space:pre-wrap;word-break:break-all;margin:0;font-size:12px">'
            f'curl -X POST \'{base}/api/routines/CODE/report\' \\\n'
            f'  -H "X-Project-Token: {esc(tok)}" -H "Content-Type: application/json" \\\n'
            f'  -d \'{{"status":"ok","summary":"09:00 自检通过，闸门 7/7","asof":"2026-12-31 09:03"}}\'</pre>'
            f'</div>'
        )
    notice = ""
    q = request.query_params
    if q.get("ok"):
        notice = f'<div class="flash ok">{esc(q.get("ok"))}</div>'
    body = (
        f'<h2>例程</h2>'
        f'<p class="muted">到点自动建单。标「平台自算」的例程由平台自己抓行情、算完直接回填；'
        f'标「等外部回填」的仍由你原来那套环境跑完回填。北京时间 {now.strftime("%Y-%m-%d %H:%M")}，'
        f'今天已完成 {done}/{len(rows)}。</p>'
        f'{notice}'
        f'<p><a class="btn btn-sm" style="background:#3498db" href="/routines/dashboard">'
        f'📊 执行器看板（哪些在跑、哪些只是等回填）</a></p>'
        f'<div class="card"><table>'
        f'<tr><th>时间</th><th>作业</th><th>今日状态</th><th>最近回填</th><th>操作</th></tr>'
        f'{body_rows}</table></div>{token_box}'
    )
    return HTMLResponse(render("例程", body, me, active="/routines", unread=unread_count(db, me)))


@app.post("/routines/{rid}/toggle")
def routine_toggle(rid: int, request: Request, db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    r = db.query(Routine).filter(Routine.id == rid).first()
    if not r:
        raise HTTPException(status_code=404, detail="例程不存在")
    r.status = "paused" if r.status == "active" else "active"
    audit(db, me, "切换例程", "routine", r.id, f"{r.name} → {r.status}", request)
    db.commit()
    on_off = "已暂停" if r.status == "paused" else "已恢复"
    return RedirectResponse(f"/routines?ok={r.name} {on_off}", status_code=303)


@app.post("/routines/{rid}/run")
async def routine_run(rid: int, request: Request, bg: BackgroundTasks,
                      db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    r = db.query(Routine).filter(Routine.id == rid).first()
    if not r:
        raise HTTPException(status_code=404, detail="例程不存在")
    today = now_bj().strftime("%Y-%m-%d")
    if (r.last_run_date or "") == today:
        return RedirectResponse(f"/routines?ok={r.name} 今天已经建过单了", status_code=303)
    t = create_task_for_routine(db, r)
    audit(db, me, "手动建单", "routine", r.id, f"{r.name} → 任务 #{t.id}", request)
    db.commit()
    rid_exec = r.executor or ""
    if rid_exec:
        bg.add_task(execute_routine_sync, r.id)   # v3.10：自算例程建单即跑
    tip = "，平台正在自算" if rid_exec else "，等外部脚本回填"
    return RedirectResponse(f"/routines?ok={r.name} 已建单，任务 #{t.id}{tip}", status_code=303)


@app.post("/routines/{rid}/skip")
def routine_skip(rid: int, request: Request, db: Session = Depends(get_db)):
    me = get_user_optional(request, db)
    if not is_admin(me):
        return RedirectResponse("/login", status_code=303)
    r = db.query(Routine).filter(Routine.id == rid).first()
    if not r:
        raise HTTPException(status_code=404, detail="例程不存在")
    r.last_run_date = now_bj().strftime("%Y-%m-%d")
    r.last_status = "skipped"
    audit(db, me, "跳过例程", "routine", r.id, f"{r.name} 今日跳过", request)
    db.commit()
    return RedirectResponse(f"/routines?ok={r.name} 今日已标记跳过", status_code=303)


@app.get("/api/routines")
def api_routines(request: Request, db: Session = Depends(get_db)):
    """只读状态接口：手机上想看一眼今天各步跑成什么样，不用翻页面。"""
    me = get_user_optional(request, db)
    if not me:
        return JSONResponse({"ok": False, "error": "请先登录"}, status_code=401)
    rows = db.query(Routine).order_by(Routine.at_time).all()
    return JSONResponse({"ok": True, "routines": [{
        "id": r.id, "code": r.code, "name": r.name, "at_time": r.at_time,
        "executor": r.executor or "", "status": r.last_status or "",
        "run_date": r.last_run_date or "", "report": r.last_report or "",
        "report_at": r.last_report_at.isoformat() if r.last_report_at else "",
    } for r in rows]})


@app.post("/api/routines/{code}/report")
async def routine_report(code: str, request: Request, db: Session = Depends(get_db)):
    """外部脚本回填入口。用项目令牌鉴权，不依赖登录 Cookie。"""
    tok = (request.headers.get("x-project-token") or "").strip()
    r = db.query(Routine).filter(Routine.code == code).first()
    if not r:
        return JSONResponse({"ok": False, "error": "没有这条例程"}, status_code=404)
    p = db.query(Project).filter(Project.id == r.project_id).first()
    if not tok or not p or tok != (p.webhook_token or "x"):
        return JSONResponse({"ok": False, "error": "回填令牌不对"}, status_code=403)
    try:
        body = await request.json()
    except Exception:
        body = {}
    if not isinstance(body, dict):
        body = {}
    task = apply_routine_report(db, r, body.get("status", "ok"),
                                str(body.get("summary") or ""), str(body.get("asof") or ""))
    return JSONResponse({"ok": True, "routine": r.code, "status": r.last_status,
                         "task_id": task.id if task else None})


@app.exception_handler(404)
async def not_found(request: Request, exc):
    body = f'<div class="card"><h2>404 · 看着不像有这个页面</h2><p class="muted">{esc(str(exc.detail) if hasattr(exc, "detail") else "")}</p><a class="btn" href="/">回首页</a></div>'
    return HTMLResponse(render("页面不存在", body, None), status_code=404)


@app.exception_handler(500)
async def server_error(request: Request, exc):
    body = '<div class="card"><h2>500 · 服务器出错了</h2><p class="muted">已记录到平台日志，请重试一次；持续失败请查看 Railway 的 Deploy Logs。</p><a class="btn" href="/">回首页</a></div>'
    return HTMLResponse(render("服务器错误", body, None), status_code=500)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("PORT", "8000")))
