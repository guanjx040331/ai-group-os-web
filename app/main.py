from fastapi import FastAPI, Request, Form, HTTPException, Depends
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import create_engine, Column, Integer, String, Text, DateTime, ForeignKey
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session, relationship
from datetime import datetime, timedelta
from typing import Optional, List
import os
import httpx
from jose import JWTError, jwt
from passlib.context import CryptContext
from pydantic import BaseModel

# 数据库配置
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./ai_group_os.db")
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# 密码哈希
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")

# JWT 配置
SECRET_KEY = os.getenv("JWT_SECRET", "your-secret-key-here-change-in-production")
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 60 * 24  # 24 小时

# FastAPI 应用
app = FastAPI(title="AI Group OS")

# 依赖项
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# 数据库模型
class User(Base):
    __tablename__ = "users"
    
    id = Column(Integer, primary_key=True, index=True)
    username = Column(String, unique=True, index=True)
    hashed_password = Column(String)
    role = Column(String, default="user")
    created_at = Column(DateTime, default=datetime.utcnow)
    
    tasks = relationship("Task", back_populates="creator")

class Agent(Base):
    __tablename__ = "agents"
    
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, index=True)
    role = Column(String, index=True)
    capability_profile = Column(Text)
    status = Column(String, default="active")
    created_at = Column(DateTime, default=datetime.utcnow)
    
    subtasks = relationship("SubTask", back_populates="agent")

class Task(Base):
    __tablename__ = "tasks"
    
    id = Column(Integer, primary_key=True, index=True)
    title = Column(String, index=True)
    description = Column(Text)
    status = Column(String, default="pending")
    priority = Column(Integer, default=1)
    created_by = Column(Integer, ForeignKey("users.id"))
    created_at = Column(DateTime, default=datetime.utcnow)
    
    creator = relationship("User", back_populates="tasks")
    subtasks = relationship("SubTask", back_populates="task", cascade="all, delete-orphan")

class SubTask(Base):
    __tablename__ = "subtasks"
    
    id = Column(Integer, primary_key=True, index=True)
    task_id = Column(Integer, ForeignKey("tasks.id"))
    title = Column(String)
    description = Column(Text)
    assigned_to = Column(Integer, ForeignKey("agents.id"), nullable=True)
    status = Column(String, default="pending")
    result = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    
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
    created_at = Column(DateTime, default=datetime.utcnow)

# Pydantic 模型
class UserCreate(BaseModel):
    username: str
    password: str

class UserLogin(BaseModel):
    username: str
    password: str

class AgentCreate(BaseModel):
    name: str
    role: str
    capability_profile: str

class TaskCreate(BaseModel):
    title: str
    description: str
    priority: int = 1

class SubTaskCreate(BaseModel):
    title: str
    description: str
    assigned_to: Optional[int] = None

# 工具函数
def verify_password(plain_password, hashed_password):
    return pwd_context.verify(plain_password, hashed_password)

def get_password_hash(password):
    return pwd_context.hash(password)

def create_access_token(data: dict):
    to_encode = data.copy()
    expire = datetime.utcnow() + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    to_encode.update({"exp": expire})
    encoded_jwt = jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)
    return encoded_jwt

def get_current_user(request: Request, db: Session):
    token = request.cookies.get("token")
    if not token:
        raise HTTPException(status_code=401, detail="Not authenticated")
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        username: str = payload.get("sub")
        if username is None:
            raise HTTPException(status_code=401, detail="Invalid token")
    except JWTError:
        raise HTTPException(status_code=401, detail="Invalid token")
    user = db.query(User).filter(User.username == username).first()
    if user is None:
        raise HTTPException(status_code=401, detail="User not found")
    return user

# 启动事件
@app.on_event("startup")
def startup_event():
    Base.metadata.create_all(bind=engine)
    db = SessionLocal()
    try:
        # 创建默认管理员用户
        admin = db.query(User).filter(User.username == "admin").first()
        if not admin:
            admin = User(
                username="admin",
                hashed_password=get_password_hash("admin123"),
                role="admin"
            )
            db.add(admin)
            db.commit()
            print("✅ Created default admin user: admin/admin123")
        
        # 创建默认 AI 员工
        agents = [
            {"name": "产品经理", "role": "product_manager", "capability_profile": "需求分析、用户调研、PRD撰写"},
            {"name": "架构师", "role": "architect", "capability_profile": "系统设计、技术选型、架构评审"},
            {"name": "开发工程师", "role": "developer", "capability_profile": "代码实现、单元测试、Bug修复"},
            {"name": "测试工程师", "role": "tester", "capability_profile": "测试用例、集成测试、质量报告"}
        ]
        
        for agent_data in agents:
            existing = db.query(Agent).filter(Agent.role == agent_data["role"]).first()
            if not existing:
                agent = Agent(**agent_data)
                db.add(agent)
                db.commit()
                print(f"✅ Created agent: {agent_data['name']}")
    finally:
        db.close()

# 首页
@app.get("/", response_class=HTMLResponse)
async def home(request: Request, db: Session = Depends(get_db)):
    try:
        user = get_current_user(request, db)
        welcome_html = f'<p>欢迎回来，{user.username}！</p><a href="/tasks" class="btn">进入任务管理</a>'
    except:
        welcome_html = '<a href="/login" class="btn">立即登录</a>'
    
    return """

    
    <!DOCTYPE html>
    <html>
    <head>
        <title>AI Group OS</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            * { margin: 0; padding: 0; box-sizing: border-box; }
            body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); min-height: 100vh; display: flex; align-items: center; justify-content: center; }
            .container { background: white; border-radius: 20px; box-shadow: 0 20px 60px rgba(0,0,0,0.3); padding: 40px; max-width: 500px; width: 90%; text-align: center; }
            h1 { color: #333; margin-bottom: 20px; font-size: 2.5em; }
            p { color: #666; margin-bottom: 30px; font-size: 1.1em; line-height: 1.6; }
            .btn { display: inline-block; background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); color: white; padding: 15px 40px; border-radius: 30px; text-decoration: none; font-weight: bold; margin: 10px; transition: transform 0.2s; }
            .btn:hover { transform: translateY(-2px); }
            .features { text-align: left; margin: 30px 0; }
            .feature { padding: 15px; margin: 10px 0; background: #f8f9fa; border-radius: 10px; border-left: 4px solid #667eea; }
        </style>
    </head>
    <body>
        <div class="container">
            <h1>🤖 AI Group OS</h1>
            <p>AI 集团公司管理系统<br>让多个 AI 协同工作，为你完成任务</p>
            
            <div class="features">
                <div class="feature">📋 智能任务分解 - 自动将任务拆分为可执行的子任务</div>
                <div class="feature">👥 AI 员工管理 - 4 个专业 AI 角色协同工作</div>
                <div class="feature">📊 实时进度跟踪 - 随时查看任务执行状态</div>
                <div class="feature">💬 消息通知系统 - 及时了解任务进展</div>
            </div>
            
            <a href="/login" class="btn">立即登录</a>

        </div>
    </body>
    </html>
    """
# 登录页面
@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    return """
    <!DOCTYPE html>
    <html>
    <head>
        <title>登录 - AI Group OS</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            * { margin: 0; padding: 0; box-sizing: border-box; }
            body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); min-height: 100vh; display: flex; align-items: center; justify-content: center; }
            .container { background: white; border-radius: 20px; box-shadow: 0 20px 60px rgba(0,0,0,0.3); padding: 40px; max-width: 400px; width: 90%; }
            h1 { color: #333; margin-bottom: 10px; text-align: center; }
            .subtitle { color: #666; text-align: center; margin-bottom: 30px; }
            .form-group { margin-bottom: 20px; }
            label { display: block; color: #333; margin-bottom: 8px; font-weight: 500; }
            input { width: 100%; padding: 15px; border: 2px solid #e0e0e0; border-radius: 10px; font-size: 16px; transition: border-color 0.3s; }
            input:focus { outline: none; border-color: #667eea; }
            button { width: 100%; padding: 15px; background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); color: white; border: none; border-radius: 10px; font-size: 16px; font-weight: bold; cursor: pointer; transition: transform 0.2s; }
            button:hover { transform: translateY(-2px); }
            .error { color: #e74c3c; text-align: center; margin-top: 15px; display: none; }
            .back { text-align: center; margin-top: 20px; }
            .back a { color: #667eea; text-decoration: none; }
        </style>
    </head>
    <body>
        <div class="container">
            <h1>🤖 AI Group OS</h1>
            <p class="subtitle">登录到管理系统</p>
            
            <form id="loginForm">
                <div class="form-group">
                    <label>用户名</label>
                    <input type="text" id="username" name="username" required placeholder="输入用户名">
                </div>
                <div class="form-group">
                    <label>密码</label>
                    <input type="password" id="password" name="password" required placeholder="输入密码">
                </div>
                <button type="submit">登 录</button>
            </form>
            
            <div class="error" id="errorMsg">用户名或密码错误</div>
            
            <div class="back">
                <a href="/">← 返回首页</a>
            </div>
        </div>
        
        <script>
            document.getElementById('loginForm').addEventListener('submit', async (e) => {
                e.preventDefault();
                
                const formData = new FormData();
                formData.append('username', document.getElementById('username').value);
                formData.append('password', document.getElementById('password').value);
                
                try {
                    const response = await fetch('/login', {
                        method: 'POST',
                        body: formData
                    });
                    
                    if (response.ok) {
                        window.location.href = '/tasks';
                    } else {
                        document.getElementById('errorMsg').style.display = 'block';
                    }
                } catch (error) {
                    console.error('Login error:', error);
                    document.getElementById('errorMsg').style.display = 'block';
                }
            });
        </script>
    </body>
    </html>
    """

# 登录处理
@app.post("/login")
async def login(request: Request, db: Session = Depends(get_db)):
    form = await request.form()
    username = form.get("username")
    password = form.get("password")
    
    user = db.query(User).filter(User.username == username).first()
    if not user or not verify_password(password, user.hashed_password):
        raise HTTPException(status_code=401, detail="Incorrect username or password")
    
    access_token = create_access_token(data={"sub": user.username})
    
    response = RedirectResponse(url="/tasks", status_code=303)
    response.set_cookie(
        key="token",
        value=access_token,
        max_age=86400,  # 24 小时
        httponly=True,
        samesite="lax"
    )
    return response

# AI 员工列表
@app.get("/agents", response_class=HTMLResponse)
async def agents_page(request: Request, db: Session = Depends(get_db)):
    try:
        user = get_current_user(request, db)
    except:
        return RedirectResponse(url="/login")
    
    agents = db.query(Agent).all()
    
    agents_html = ""
    for agent in agents:
        status_color = "#27ae60" if agent.status == "active" else "#e74c3c"
        agents_html += f"""
        <div class="agent-card">
            <div class="agent-header">
                <h3>{agent.name}</h3>
                <span class="status-badge" style="background: {status_color}">{agent.status}</span>
            </div>
            <p><strong>角色:</strong> {agent.role}</p>
            <p><strong>能力:</strong> {agent.capability_profile}</p>
        </div>
        """
    
    return f"""
    <!DOCTYPE html>
    <html>
    <head>
        <title>AI 员工 - AI Group OS</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            * {{ margin: 0; padding: 0; box-sizing: border-box; }}
            body {{ font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: #f5f7fa; }}
            .header {{ background: white; padding: 20px; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }}
            .header h1 {{ color: #333; font-size: 1.8em; }}
            .nav {{ background: #2c3e50; padding: 15px 20px; }}
            .nav a {{ color: white; text-decoration: none; margin-right: 20px; font-weight: 500; }}
            .nav a:hover {{ color: #3498db; }}
            .container {{ max-width: 800px; margin: 30px auto; padding: 0 20px; }}
            .agent-card {{ background: white; border-radius: 15px; padding: 25px; margin-bottom: 20px; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }}
            .agent-header {{ display: flex; justify-content: space-between; align-items: center; margin-bottom: 15px; }}
            .agent-card h3 {{ color: #2c3e50; font-size: 1.5em; }}
            .agent-card p {{ color: #666; margin: 10px 0; line-height: 1.6; }}
            .status-badge {{ padding: 5px 15px; border-radius: 20px; color: white; font-size: 0.9em; }}
        </style>
    </head>
    <body>
        <div class="header">
            <h1>🤖 AI Group OS</h1>
        </div>
        <div class="nav">
            <a href="/">首页</a>
            <a href="/agents">AI 员工</a>
            <a href="/tasks">任务</a>
            <a href="/messages">消息</a>
            <a href="/logout">退出</a>
        </div>
        <div class="container">
            <h2 style="margin-bottom: 20px; color: #2c3e50;">AI 员工列表</h2>
            {agents_html}
        </div>
    </body>
    </html>
    """

# 任务列表
@app.get("/tasks", response_class=HTMLResponse)
async def tasks_page(request: Request, db: Session = Depends(get_db)):
    try:
        user = get_current_user(request, db)
    except:
        return RedirectResponse(url="/login")
    
    tasks = db.query(Task).order_by(Task.created_at.desc()).all()
    
    tasks_html = ""
    for task in tasks:
        status_colors = {
            "pending": "#f39c12",
            "dispatched": "#3498db",
            "completed": "#27ae60"
        }
        status_color = status_colors.get(task.status, "#95a5a6")
        status_text = {
            "pending": "待处理",
            "dispatched": "已派发",
            "completed": "已完成"
        }.get(task.status, task.status)
        
        tasks_html += f"""
        <div class="task-card">
            <div class="task-header">
                <h3>{task.title}</h3>
                <span class="status-badge" style="background: {status_color}">{status_text}</span>
            </div>
            <p class="task-desc">{task.description}</p>
            <div class="task-meta">
                <span>优先级: {'⭐' * task.priority}</span>
                <span>创建时间: {task.created_at.strftime('%Y-%m-%d %H:%M')}</span>
            </div>
            <a href="/tasks/{task.id}" class="btn-view">查看详情</a>
        </div>
        """
    
    if not tasks_html:
        tasks_html = '<div class="empty">暂无任务，点击上方按钮创建新任务</div>'
    
    return f"""
    <!DOCTYPE html>
    <html>
    <head>
        <title>任务 - AI Group OS</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            * {{ margin: 0; padding: 0; box-sizing: border-box; }}
            body {{ font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: #f5f7fa; }}
            .header {{ background: white; padding: 20px; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }}
            .header h1 {{ color: #333; font-size: 1.8em; }}
            .nav {{ background: #2c3e50; padding: 15px 20px; }}
            .nav a {{ color: white; text-decoration: none; margin-right: 20px; font-weight: 500; }}
            .nav a:hover {{ color: #3498db; }}
            .container {{ max-width: 800px; margin: 30px auto; padding: 0 20px; }}
            .btn-create {{ display: inline-block; background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); color: white; padding: 12px 30px; border-radius: 25px; text-decoration: none; font-weight: bold; margin-bottom: 25px; }}
            .task-card {{ background: white; border-radius: 15px; padding: 25px; margin-bottom: 20px; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }}
            .task-header {{ display: flex; justify-content: space-between; align-items: center; margin-bottom: 15px; }}
            .task-card h3 {{ color: #2c3e50; font-size: 1.3em; }}
            .task-desc {{ color: #666; margin: 15px 0; line-height: 1.6; }}
            .task-meta {{ display: flex; gap: 20px; color: #999; font-size: 0.9em; margin-bottom: 15px; }}
            .status-badge {{ padding: 5px 15px; border-radius: 20px; color: white; font-size: 0.85em; }}
            .btn-view {{ display: inline-block; background: #3498db; color: white; padding: 10px 20px; border-radius: 20px; text-decoration: none; font-size: 0.9em; }}
            .empty {{ text-align: center; color: #999; padding: 60px 20px; background: white; border-radius: 15px; }}
        </style>
    </head>
    <body>
        <div class="header">
            <h1>🤖 AI Group OS</h1>
        </div>
        <div class="nav">
            <a href="/">首页</a>
            <a href="/agents">AI 员工</a>
            <a href="/tasks">任务</a>
            <a href="/messages">消息</a>
            <a href="/logout">退出</a>
        </div>
        <div class="container">
            <h2 style="margin-bottom: 20px; color: #2c3e50;">任务列表</h2>
            <a href="/tasks/create" class="btn-create">+ 创建新任务</a>
            {tasks_html}
        </div>
    </body>
    </html>
    """
# 创建任务页面
@app.get("/tasks/create", response_class=HTMLResponse)
async def create_task_page(request: Request, db: Session = Depends(get_db)):
    try:
        user = get_current_user(request, db)
    except:
        return RedirectResponse(url="/login")
    
    return """
    <!DOCTYPE html>
    <html>
    <head>
        <title>创建任务 - AI Group OS</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            * { margin: 0; padding: 0; box-sizing: border-box; }
            body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: #f5f7fa; }
            .header { background: white; padding: 20px; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }
            .header h1 { color: #333; font-size: 1.8em; }
            .nav { background: #2c3e50; padding: 15px 20px; }
            .nav a { color: white; text-decoration: none; margin-right: 20px; font-weight: 500; }
            .container { max-width: 600px; margin: 30px auto; padding: 0 20px; }
            .form-card { background: white; border-radius: 15px; padding: 30px; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }
            .form-group { margin-bottom: 20px; }
            label { display: block; color: #333; margin-bottom: 8px; font-weight: 500; }
            input, textarea, select { width: 100%; padding: 12px; border: 2px solid #e0e0e0; border-radius: 10px; font-size: 16px; }
            input:focus, textarea:focus, select:focus { outline: none; border-color: #667eea; }
            textarea { min-height: 120px; resize: vertical; }
            button { width: 100%; padding: 15px; background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); color: white; border: none; border-radius: 10px; font-size: 16px; font-weight: bold; cursor: pointer; }
            button:hover { opacity: 0.9; }
        </style>
    </head>
    <body>
        <div class="header">
            <h1>🤖 AI Group OS</h1>
        </div>
        <div class="nav">
            <a href="/">首页</a>
            <a href="/agents">AI 员工</a>
            <a href="/tasks">任务</a>
            <a href="/messages">消息</a>
            <a href="/logout">退出</a>
        </div>
        <div class="container">
            <div class="form-card">
                <h2 style="margin-bottom: 20px; color: #2c3e50;">创建新任务</h2>
                <form id="taskForm">
                    <div class="form-group">
                        <label>任务标题</label>
                        <input type="text" id="title" name="title" required placeholder="输入任务标题">
                    </div>
                    <div class="form-group">
                        <label>任务描述</label>
                        <textarea id="description" name="description" required placeholder="详细描述任务内容..."></textarea>
                    </div>
                    <div class="form-group">
                        <label>优先级</label>
                        <select id="priority" name="priority">
                            <option value="1">⭐ 低</option>
                            <option value="2">⭐⭐ 中</option>
                            <option value="3">⭐⭐⭐ 高</option>
                        </select>
                    </div>
                    <button type="submit">创建任务</button>
                </form>
            </div>
        </div>
        
        <script>
            document.getElementById('taskForm').addEventListener('submit', async (e) => {
                e.preventDefault();
                
                const formData = new FormData();
                formData.append('title', document.getElementById('title').value);
                formData.append('description', document.getElementById('description').value);
                formData.append('priority', document.getElementById('priority').value);
                
                try {
                    const response = await fetch('/tasks/create', {
                        method: 'POST',
                        body: formData
                    });
                    
                    if (response.ok) {
                        window.location.href = '/tasks';
                    } else {
                        alert('创建失败，请重试');
                    }
                } catch (error) {
                    console.error('Error:', error);
                    alert('创建失败，请重试');
                }
            });
        </script>
    </body>
    </html>
    """

# 创建任务处理
@app.post("/tasks/create")
async def create_task(request: Request, db: Session = Depends(get_db)):
    try:
        user = get_current_user(request, db)
    except:
        raise HTTPException(status_code=401, detail="Not authenticated")
    
    form = await request.form()
    title = form.get("title")
    description = form.get("description")
    priority = int(form.get("priority", 1))
    
    task = Task(
        title=title,
        description=description,
        priority=priority,
        created_by=user.id,
        status="pending"
    )
    db.add(task)
    db.commit()
    db.refresh(task)
    
    return RedirectResponse(url=f"/tasks/{task.id}", status_code=303)

# 任务详情
@app.get("/tasks/{task_id}", response_class=HTMLResponse)
async def task_detail(request: Request, task_id: int, db: Session = Depends(get_db)):
    try:
        user = get_current_user(request, db)
    except:
        return RedirectResponse(url="/login")
    
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    subtasks = db.query(SubTask).filter(SubTask.task_id == task_id).all()
    
    subtasks_html = ""
    for subtask in subtasks:
        status_color = {
            "pending": "#f39c12",
            "in_progress": "#3498db",
            "completed": "#27ae60"
        }.get(subtask.status, "#95a5a6")
        
        status_text = {
            "pending": "待处理",
            "in_progress": "进行中",
            "completed": "已完成"
        }.get(subtask.status, subtask.status)
        
        agent_name = subtask.agent.name if subtask.agent else "未分配"
        
        subtasks_html += f"""
        <div class="subtask-card">
            <div class="subtask-header">
                <h4>{subtask.title}</h4>
                <span class="status-badge" style="background: {status_color}">{status_text}</span>
            </div>
            <p>{subtask.description}</p>
            <p class="agent-info">👤 负责: {agent_name}</p>
        </div>
        """
    
    if not subtasks_html:
        subtasks_html = '<p style="color: #999; text-align: center; padding: 20px;">暂无子任务</p>'
    
    dispatch_btn = ""
    if task.status == "pending":
        dispatch_btn = '<button onclick="dispatchTask()" class="btn-dispatch">🚀 分发给 AI 执行</button>'
    elif task.status == "dispatched":
        dispatch_btn = '<div class="alert-info">✅ 任务已派发，AI 正在执行中...</div>'
    
    delete_btn = f'<button onclick="deleteTask({task.id})" class="btn-delete">🗑️ 删除任务</button>'
    
    return f"""
    <!DOCTYPE html>
    <html>
    <head>
        <title>{task.title} - AI Group OS</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            * {{ margin: 0; padding: 0; box-sizing: border-box; }}
            body {{ font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: #f5f7fa; }}
            .header {{ background: white; padding: 20px; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }}
            .header h1 {{ color: #333; font-size: 1.8em; }}
            .nav {{ background: #2c3e50; padding: 15px 20px; }}
            .nav a {{ color: white; text-decoration: none; margin-right: 20px; font-weight: 500; }}
            .container {{ max-width: 800px; margin: 30px auto; padding: 0 20px; }}
            .task-detail {{ background: white; border-radius: 15px; padding: 30px; margin-bottom: 20px; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }}
            .task-detail h2 {{ color: #2c3e50; margin-bottom: 15px; }}
            .task-detail p {{ color: #666; line-height: 1.8; margin-bottom: 15px; }}
            .task-meta {{ display: flex; gap: 20px; color: #999; font-size: 0.9em; margin-bottom: 20px; }}
            .subtask-card {{ background: #f8f9fa; border-left: 4px solid #667eea; padding: 20px; margin-bottom: 15px; border-radius: 0 10px 10px 0; }}
            .subtask-header {{ display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px; }}
            .subtask-card h4 {{ color: #2c3e50; }}
            .subtask-card p {{ color: #666; margin: 8px 0; }}
            .agent-info {{ color: #667eea; font-weight: 500; }}
            .status-badge {{ padding: 5px 15px; border-radius: 20px; color: white; font-size: 0.85em; }}
            .btn-dispatch {{ width: 100%; padding: 15px; background: linear-gradient(135deg, #27ae60 0%, #2ecc71 100%); color: white; border: none; border-radius: 10px; font-size: 16px; font-weight: bold; cursor: pointer; margin-bottom: 10px; }}
            .btn-delete {{ width: 100%; padding: 12px; background: #e74c3c; color: white; border: none; border-radius: 10px; font-size: 14px; cursor: pointer; }}
            .alert-info {{ background: #d4edda; color: #155724; padding: 15px; border-radius: 10px; text-align: center; }}
        </style>
    </head>
    <body>
        <div class="header">
            <h1>🤖 AI Group OS</h1>
        </div>
        <div class="nav">
            <a href="/">首页</a>
            <a href="/agents">AI 员工</a>
            <a href="/tasks">任务</a>
            <a href="/messages">消息</a>
            <a href="/logout">退出</a>
        </div>
        <div class="container">
            <div class="task-detail">
                <h2>{task.title}</h2>
                <p>{task.description}</p>
                <div class="task-meta">
                    <span>优先级: {'⭐' * task.priority}</span>
                    <span>状态: {task.status}</span>
                    <span>创建: {task.created_at.strftime('%Y-%m-%d %H:%M')}</span>
                </div>
                {dispatch_btn}
                {delete_btn}
            </div>
            
            <h3 style="margin-bottom: 15px; color: #2c3e50;">子任务</h3>
            {subtasks_html}
        </div>
        
        <script>
            async function dispatchTask() {{
                if (!confirm('确定要分发任务给 AI 执行吗？')) return;
                
                try {{
                    const response = await fetch('/tasks/{task.id}/dispatch', {{ method: 'POST' }});
                    if (response.ok) {{
                        alert('✅ 任务已成功派发！');
                        location.reload();
                    }} else {{
                        alert('❌ 派发失败，请重试');
                    }}
                }} catch (error) {{
                    alert('❌ 发生错误：' + error.message);
                }}
            }}
            
            async function deleteTask(id) {{
                if (!confirm('确定要删除这个任务吗？此操作不可恢复！')) return;
                
                try {{
                    const response = await fetch('/tasks/' + id + '/delete', {{ method: 'POST' }});
                    if (response.ok) {{
                        window.location.href = '/tasks';
                    }} else {{
                        alert('❌ 删除失败');
                    }}
                }} catch (error) {{
                    alert('❌ 发生错误：' + error.message);
                }}
            }}
        </script>
    </body>
    </html>
    """

# 派发任务
@app.post("/tasks/{task_id}/dispatch")
async def dispatch_task(task_id: int, request: Request, db: Session = Depends(get_db)):
    try:
        user = get_current_user(request, db)
    except:
        raise HTTPException(status_code=401, detail="Not authenticated")
    
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    # 检查是否已派发
    if task.status == "dispatched":
        raise HTTPException(status_code=400, detail="Task already dispatched")
    
    # 检查是否已有子任务
    existing_subtasks = db.query(SubTask).filter(SubTask.task_id == task_id).count()
    if existing_subtasks > 0:
        task.status = "dispatched"
        db.commit()
        return {"message": "Task already has subtasks"}
    
    # 获取 AI 员工
    agents = db.query(Agent).filter(Agent.status == "active").all()
    if len(agents) < 4:
        raise HTTPException(status_code=400, detail="Not enough active agents")
    
    # 创建 4 个子任务
    subtasks_data = [
        {"title": "需求分析", "description": "分析任务需求", "agent": agents[0]},
        {"title": "方案设计", "description": "设计解决方案", "agent": agents[1]},
        {"title": "执行处理", "description": "执行具体工作", "agent": agents[2]},
        {"title": "检查总结", "description": "检查结果并总结", "agent": agents[3]}
    ]
    
    for data in subtasks_data:
        subtask = SubTask(
            task_id=task_id,
            title=data["title"],
            description=data["description"],
            assigned_to=data["agent"].id,
            status="pending"
        )
        db.add(subtask)
    
    task.status = "dispatched"
    db.commit()
    
    return {"message": "Task dispatched successfully"}

# 删除任务
@app.post("/tasks/{task_id}/delete")
async def delete_task(task_id: int, request: Request, db: Session = Depends(get_db)):
    try:
        user = get_current_user(request, db)
    except:
        raise HTTPException(status_code=401, detail="Not authenticated")
    
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    db.delete(task)
    db.commit()
    
    return RedirectResponse(url="/tasks", status_code=303)

# 消息页面
@app.get("/messages", response_class=HTMLResponse)
async def messages_page(request: Request, db: Session = Depends(get_db)):
    try:
        user = get_current_user(request, db)
    except:
        return RedirectResponse(url="/login")
    
    messages = db.query(Message).order_by(Message.created_at.desc()).limit(50).all()
    
    messages_html = ""
    for msg in messages:
        messages_html += f"""
        <div class="message-card">
            <div class="message-type">{msg.message_type}</div>
            <p>{msg.content}</p>
            <small>{msg.created_at.strftime('%Y-%m-%d %H:%M:%S')}</small>
        </div>
        """
    
    if not messages_html:
        messages_html = '<div class="empty">暂无消息</div>'
    
    return f"""
    <!DOCTYPE html>
    <html>
    <head>
        <title>消息 - AI Group OS</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            * {{ margin: 0; padding: 0; box-sizing: border-box; }}
            body {{ font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: #f5f7fa; }}
            .header {{ background: white; padding: 20px; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }}
            .header h1 {{ color: #333; font-size: 1.8em; }}
            .nav {{ background: #2c3e50; padding: 15px 20px; }}
            .nav a {{ color: white; text-decoration: none; margin-right: 20px; font-weight: 500; }}
            .container {{ max-width: 800px; margin: 30px auto; padding: 0 20px; }}
            .message-card {{ background: white; border-radius: 10px; padding: 20px; margin-bottom: 15px; box-shadow: 0 2px 5px rgba(0,0,0,0.1); }}
            .message-type {{ display: inline-block; background: #667eea; color: white; padding: 5px 15px; border-radius: 15px; font-size: 0.85em; margin-bottom: 10px; }}
            .message-card p {{ color: #333; line-height: 1.6; margin: 10px 0; }}
            .message-card small {{ color: #999; }}
            .empty {{ text-align: center; color: #999; padding: 60px 20px; background: white; border-radius: 15px; }}
        </style>
    </head>
    <body>
        <div class="header">
            <h1>🤖 AI Group OS</h1>
        </div>
        <div class="nav">
            <a href="/">首页</a>
            <a href="/agents">AI 员工</a>
            <a href="/tasks">任务</a>
            <a href="/messages">消息</a>
            <a href="/logout">退出</a>
        </div>
        <div class="container">
            <h2 style="margin-bottom: 20px; color: #2c3e50;">消息记录</h2>
            {messages_html}
        </div>
    </body>
    </html>
    """

# 退出登录
@app.get("/logout")
async def logout():
    response = RedirectResponse(url="/")
    response.delete_cookie("token")
    return response

# 启动服务器
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
