from fastapi import FastAPI, Request, Form, HTTPException, Depends
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import create_engine, Column, Integer, String, Text, DateTime, ForeignKey
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session, relationship
from datetime import datetime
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
SECRET_KEY = os.getenv("JWT_SECRET", "your-secret-key-here")
ALGORITHM = "HS256"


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
    role = Column(String, default="admin")
    created_at = Column(DateTime, default=datetime.utcnow)

class Agent(Base):
    __tablename__ = "agents"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, index=True)
    role = Column(String)
    capability_profile = Column(Text)
    status = Column(String, default="active")
    created_at = Column(DateTime, default=datetime.utcnow)
    tasks = relationship("Task", back_populates="agent")

class Task(Base):
    __tablename__ = "tasks"
    id = Column(Integer, primary_key=True, index=True)
    title = Column(String, index=True)
    description = Column(Text)
    status = Column(String, default="pending")
    priority = Column(Integer, default=1)
    created_by = Column(Integer, ForeignKey("users.id"))
    assigned_to = Column(Integer, ForeignKey("agents.id"), nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    agent = relationship("Agent", back_populates="tasks")
    subtasks = relationship("SubTask", back_populates="task")

class SubTask(Base):
    __tablename__ = "subtasks"
    id = Column(Integer, primary_key=True, index=True)
    task_id = Column(Integer, ForeignKey("tasks.id"))
    title = Column(String)
    description = Column(Text)
    status = Column(String, default="pending")
    order = Column(Integer)
    created_at = Column(DateTime, default=datetime.utcnow)
    task = relationship("Task", back_populates="subtasks")

class Message(Base):
    __tablename__ = "messages"
    id = Column(Integer, primary_key=True, index=True)
    sender_id = Column(Integer, ForeignKey("agents.id"))
    receiver_id = Column(Integer, ForeignKey("agents.id"), nullable=True)
    content = Column(Text)
    message_type = Column(String, default="task_update")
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
    order: int

# 工具函数
def verify_password(plain_password, hashed_password):
    return pwd_context.verify(plain_password, hashed_password)

def get_password_hash(password):
    return pwd_context.hash(password)

def create_access_token(data: dict):
    to_encode = data.copy()
    encoded_jwt = jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)
    return encoded_jwt

def get_current_user(request: Request, db: Session = Depends(get_db)):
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

# 种子数据初始化
@app.on_event("startup")
async def startup_event():
    db = SessionLocal()
    # 创建默认管理员
    admin = db.query(User).filter(User.username == "admin").first()
    if not admin:
        admin = User(
            username="admin",
            hashed_password=get_password_hash("admin123"),
            role="admin"
        )
        db.add(admin)
        db.commit()
    
    # 创建默认 AI 员工
    agents = [
        {"name": "产品经理", "role": "product_manager", "capability_profile": "需求分析,产品设计,用户调研"},
        {"name": "架构师", "role": "architect", "capability_profile": "系统设计,技术选型,架构设计"},
        {"name": "开发工程师", "role": "developer", "capability_profile": "代码编写,功能实现,bug修复"},
        {"name": "测试工程师", "role": "tester", "capability_profile": "测试用例,质量保障,问题追踪"}
    ]
    
    for agent_data in agents:
        agent = db.query(Agent).filter(Agent.role == agent_data["role"]).first()
        if not agent:
            agent = Agent(**agent_data)
            db.add(agent)
    
    db.commit()
    db.close()

# 页面路由
@app.get("/", response_class=HTMLResponse)
async def home(request: Request):
    return """
    <!DOCTYPE html>
    <html>
    <head>
        <title>AI Group OS</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            body { font-family: Arial, sans-serif; max-width: 800px; margin: 0 auto; padding: 20px; }
            .header { background: #f4f4f4; padding: 20px; text-align: center; }
            .nav { background: #333; color: white; padding: 10px; }
            .nav a { color: white; margin: 0 10px; text-decoration: none; }
            .content { padding: 20px; }
            .button { background: #007bff; color: white; padding: 10px 20px; border: none; cursor: pointer; }
        </style>
    </head>
    <body>
        <div class="header">
            <h1>AI Group OS</h1>
            <p>AI 集团公司管理系统</p>
        </div>
        <div class="nav">
            <a href="/">首页</a>
            <a href="/login">登录</a>
            <a href="/agents">AI 员工</a>
            <a href="/tasks">任务</a>
        </div>
        <div class="content">
            <h2>欢迎使用 AI Group OS</h2>
            <p>这是一个 AI 集团公司管理系统，可以：</p>
            <ul>
                <li>管理 AI 员工（角色、能力）</li>
                <li>创建和分配任务</li>
                <li>自动分解任务给 AI 执行</li>
                <li>查看 AI 之间的消息</li>
            </ul>
            <p>请先 <a href="/login">登录</a> 开始使用。</p>
        </div>
    </body>
    </html>
    """

@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    return """
    <!DOCTYPE html>
    <html>
    <head>
        <title>登录 - AI Group OS</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            body { font-family: Arial, sans-serif; max-width: 400px; margin: 50px auto; padding: 20px; }
            .form-group { margin-bottom: 15px; }
            label { display: block; margin-bottom: 5px; }
            input { width: 100%; padding: 8px; border: 1px solid #ddd; border-radius: 4px; }
            button { width: 100%; padding: 10px; background: #007bff; color: white; border: none; border-radius: 4px; cursor: pointer; }
            .error { color: red; margin-bottom: 10px; }
        </style>
    </head>
    <body>
        <h2>登录 AI Group OS</h2>
        <div id="error" class="error"></div>
        <form id="loginForm">
            <div class="form-group">
                <label>用户名</label>
                <input type="text" name="username" required>
            </div>
            <div class="form-group">
                <label>密码</label>
                <input type="password" name="password" required>
            </div>
            <button type="submit">登录</button>
        </form>
        <script>
            document.getElementById('loginForm').onsubmit = async (e) => {
                e.preventDefault();
                const formData = new FormData(e.target);
                const response = await fetch('/login', {
                    method: 'POST',
                    body: formData
                });
                if (response.ok) {
                    window.location.href = '/agents';
                } else {
                    document.getElementById('error').textContent = '登录失败，请检查用户名和密码';
                }
            };
        </script>
    </body>
    </html>
    """
@app.post("/login")
async def login(request: Request, db: Session = Depends(get_db)):
    form = await request.form()
    username = form.get("username")
    password = form.get("password")
    
    user = db.query(User).filter(User.username == username).first()
    if not user or not verify_password(password, user.hashed_password):
        raise HTTPException(status_code=401, detail="Incorrect username or password")
    
    access_token = create_access_token(data={"sub": user.username})
    response = RedirectResponse(url="/agents", status_code=303)
    response.set_cookie(key="token", value=access_token, httponly=True)
    return response

@app.get("/agents", response_class=HTMLResponse)
async def agents_page(request: Request, db: Session = Depends(get_db)):
    try:
        user = get_current_user(request, db)
    except:
        return RedirectResponse(url="/login")
    
    agents = db.query(Agent).all()
    agents_html = ""
    for agent in agents:
        agents_html += f"""
        <div style="border: 1px solid #ddd; padding: 15px; margin: 10px 0; border-radius: 5px;">
            <h3>{agent.name}</h3>
            <p><strong>角色:</strong> {agent.role}</p>
            <p><strong>能力:</strong> {agent.capability_profile}</p>
            <p><strong>状态:</strong> {agent.status}</p>
        </div>
        """
    
    return f"""
    <!DOCTYPE html>
    <html>
    <head>
        <title>AI 员工 - AI Group OS</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            body {{ font-family: Arial, sans-serif; max-width: 800px; margin: 0 auto; padding: 20px; }}
            .header {{ background: #f4f4f4; padding: 20px; text-align: center; }}
            .nav {{ background: #333; color: white; padding: 10px; }}
            .nav a {{ color: white; margin: 0 10px; text-decoration: none; }}
            .content {{ padding: 20px; }}
        </style>
    </head>
    <body>
        <div class="header">
            <h1>AI Group OS</h1>
        </div>
        <div class="nav">
            <a href="/">首页</a>
            <a href="/agents">AI 员工</a>
            <a href="/tasks">任务</a>
            <a href="/messages">消息</a>
            <a href="/logout">退出</a>
        </div>
        <div class="content">
            <h2>AI 员工列表</h2>
            {agents_html}
        </div>
    </body>
    </html>
    """

@app.get("/tasks", response_class=HTMLResponse)
async def tasks_page(request: Request, db: Session = Depends(get_db)):
    try:
        user = get_current_user(request, db)
    except:
        return RedirectResponse(url="/login")
    
    tasks = db.query(Task).all()
    tasks_html = ""
    for task in tasks:
        status_color = "orange" if task.status == "pending" else "green" if task.status == "completed" else "blue"
        tasks_html += f"""
        <div style="border: 1px solid #ddd; padding: 15px; margin: 10px 0; border-radius: 5px;">
            <h3>{task.title}</h3>
            <p>{task.description}</p>
            <p><strong>状态:</strong> <span style="color: {status_color};">{task.status}</span></p>
            <p><strong>优先级:</strong> {task.priority}</p>
            <a href="/tasks/{task.id}">查看详情</a>
        </div>
        """
    
    return f"""
    <!DOCTYPE html>
    <html>
    <head>
        <title>任务 - AI Group OS</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            body {{ font-family: Arial, sans-serif; max-width: 800px; margin: 0 auto; padding: 20px; }}
            .header {{ background: #f4f4f4; padding: 20px; text-align: center; }}
            .nav {{ background: #333; color: white; padding: 10px; }}
            .nav a {{ color: white; margin: 0 10px; text-decoration: none; }}
            .content {{ padding: 20px; }}
            .button {{ background: #007bff; color: white; padding: 10px 20px; border: none; cursor: pointer; text-decoration: none; display: inline-block; margin: 10px 0; }}
        </style>
    </head>
    <body>
        <div class="header">
            <h1>AI Group OS</h1>
        </div>
        <div class="nav">
            <a href="/">首页</a>
            <a href="/agents">AI 员工</a>
            <a href="/tasks">任务</a>
            <a href="/messages">消息</a>
            <a href="/logout">退出</a>
        </div>
        <div class="content">
            <h2>任务列表</h2>
            <a href="/tasks/create" class="button">创建新任务</a>
            {tasks_html}
        </div>
    </body>
    </html>
    """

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
            body { font-family: Arial, sans-serif; max-width: 600px; margin: 0 auto; padding: 20px; }
            .form-group { margin-bottom: 15px; }
            label { display: block; margin-bottom: 5px; }
            input, textarea, select { width: 100%; padding: 8px; border: 1px solid #ddd; border-radius: 4px; }
            button { background: #007bff; color: white; padding: 10px 20px; border: none; border-radius: 4px; cursor: pointer; }
        </style>
    </head>
    <body>
        <h2>创建新任务</h2>
        <form id="taskForm">
            <div class="form-group">
                <label>任务标题</label>
                <input type="text" name="title" required>
            </div>
            <div class="form-group">
                <label>任务描述</label>
                <textarea name="description" rows="5" required></textarea>
            </div>
            <div class="form-group">
                <label>优先级</label>
                <select name="priority">
                    <option value="1">低</option>
                    <option value="2">中</option>
                    <option value="3">高</option>
                </select>
            </div>
            <button type="submit">创建任务</button>
        </form>
        <script>
            document.getElementById('taskForm').onsubmit = async (e) => {
                e.preventDefault();
                const formData = new FormData(e.target);
                const response = await fetch('/tasks/create', {
                    method: 'POST',
                    body: formData
                });
                if (response.ok) {
                    window.location.href = '/tasks';
                } else {
                    alert('创建失败');
                }
            };
        </script>
    </body>
    </html>
    """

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
    
    return RedirectResponse(url="/tasks", status_code=303)

@app.get("/tasks/{task_id}", response_class=HTMLResponse)
async def task_detail(task_id: int, request: Request, db: Session = Depends(get_db)):
    try:
        user = get_current_user(request, db)
    except:
        return RedirectResponse(url="/login")
    
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    subtasks = db.query(SubTask).filter(SubTask.task_id == task_id).order_by(SubTask.order).all()
    subtasks_html = ""
    for st in subtasks:
        subtasks_html += f"""
        <div style="border-left: 3px solid #007bff; padding-left: 15px; margin: 10px 0;">
            <h4>{st.title}</h4>
            <p>{st.description}</p>
            <p><strong>状态:</strong> {st.status}</p>
        </div>
        """
    
    return f"""
    <!DOCTYPE html>
    <html>
    <head>
        <title>任务详情 - AI Group OS</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            body {{ font-family: Arial, sans-serif; max-width: 800px; margin: 0 auto; padding: 20px; }}
            .header {{ background: #f4f4f4; padding: 20px; text-align: center; }}
            .nav {{ background: #333; color: white; padding: 10px; }}
            .nav a {{ color: white; margin: 0 10px; text-decoration: none; }}
            .content {{ padding: 20px; }}
            .button {{ background: #28a745; color: white; padding: 10px 20px; border: none; cursor: pointer; text-decoration: none; display: inline-block; margin: 10px 0; }}
        </style>
    </head>
    <body>
        <div class="header">
            <h1>AI Group OS</h1>
        </div>
        <div class="nav">
            <a href="/">首页</a>
            <a href="/agents">AI 员工</a>
            <a href="/tasks">任务</a>
            <a href="/messages">消息</a>
            <a href="/logout">退出</a>
        </div>
        <div class="content">
            <h2>{task.title}</h2>
            <p>{task.description}</p>
            <p><strong>状态:</strong> {task.status}</p>
            <p><strong>优先级:</strong> {task.priority}</p>
            
            <h3>子任务</h3>
            {subtasks_html}
            
            <form action="/tasks/{task.id}/dispatch" method="post" style="margin-top: 20px;">
                <button type="submit" class="button">分发给 AI 执行</button>
            </form>
        </div>
    </body>
    </html>
    """

@app.post("/tasks/{task_id}/dispatch")
async def dispatch_task(task_id: int, request: Request, db: Session = Depends(get_db)):
    try:
        user = get_current_user(request, db)
    except:
        raise HTTPException(status_code=401, detail="Not authenticated")
    
    task = db.query(Task).filter(Task.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    # 创建子任务
    subtasks = [
        {"title": "需求分析", "description": "分析任务需求", "order": 1},
        {"title": "方案设计", "description": "设计解决方案", "order": 2},
        {"title": "执行处理", "description": "执行具体工作", "order": 3},
        {"title": "检查总结", "description": "检查结果并总结", "order": 4}
    ]
    
    for st_data in subtasks:
        subtask = SubTask(
            task_id=task_id,
            title=st_data["title"],
            description=st_data["description"],
            order=st_data["order"],
            status="pending"
        )
        db.add(subtask)
    
    task.status = "dispatched"
    db.commit()
    
    return RedirectResponse(url=f"/tasks/{task_id}", status_code=303)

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
        <div style="border: 1px solid #ddd; padding: 10px; margin: 10px 0; border-radius: 5px;">
            <p><strong>类型:</strong> {msg.message_type}</p>
            <p>{msg.content}</p>
            <p><small>{msg.created_at}</small></p>
        </div>
        """
    
    return f"""
    <!DOCTYPE html>
    <html>
    <head>
        <title>消息 - AI Group OS</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            body {{ font-family: Arial, sans-serif; max-width: 800px; margin: 0 auto; padding: 20px; }}
            .header {{ background: #f4f4f4; padding: 20px; text-align: center; }}
            .nav {{ background: #333; color: white; padding: 10px; }}
            .nav a {{ color: white; margin: 0 10px; text-decoration: none; }}
            .content {{ padding: 20px; }}
        </style>
    </head>
    <body>
        <div class="header">
            <h1>AI Group OS</h1>
        </div>
        <div class="nav">
            <a href="/">首页</a>
            <a href="/agents">AI 员工</a>
            <a href="/tasks">任务</a>
            <a href="/messages">消息</a>
            <a href="/logout">退出</a>
        </div>
        <div class="content">
            <h2>消息记录</h2>
            {messages_html}
        </div>
    </body>
    </html>
    """

@app.get("/logout")
async def logout():
    response = RedirectResponse(url="/")
    response.delete_cookie("token")
    return response

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)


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
            print("Created default admin user: admin/admin123")
        
        # 创建默认 AI 员工
        agents = [
            {"name": "产品经理", "role": "product_manager", "capabilities": "需求分析、用户调研、PRD撰写"},
            {"name": "架构师", "role": "architect", "capabilities": "系统设计、技术选型、架构评审"},
            {"name": "开发工程师", "role": "developer", "capabilities": "代码实现、单元测试、Bug修复"},
            {"name": "测试工程师", "role": "tester", "capabilities": "测试用例、集成测试、质量报告"}
        ]
        
        for agent_data in agents:
            existing = db.query(Agent).filter(Agent.role == agent_data["role"]).first()
            if not existing:
                agent = Agent(**agent_data)
                db.add(agent)
                db.commit()
                print(f"Created agent: {agent_data['name']}")
    finally:
        db.close()
