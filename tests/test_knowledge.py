#!/usr/bin/env python3
"""v3.13 验收：记忆库（项目/岗位分开）+ 项目模板 + 经验推荐。

用法：
    python tests/test_knowledge.py --base-url http://127.0.0.1:8140
模板/记忆/推荐不依赖 AI，只用 HTTP；讨论沉淀那段需要实例带 mock 端点。
"""
import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

PASS = 0
FAIL = 0
BOUNDARY = "----aigosk13"


def check(cond, name, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}")
    else:
        FAIL += 1
        print(f"  ❌ {name}  {extra}")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


OPENER = urllib.request.build_opener(_NoRedirect)


class C:
    def __init__(self, base):
        self.base = base.rstrip("/")
        self.cookie = ""
        self.last_location = ""

    def _send(self, r, raw=False):
        try:
            with OPENER.open(r, timeout=90) as resp:
                sc, ck, loc, payload = resp.status, resp.headers.get("set-cookie"), resp.headers.get("location"), resp.read().decode()
        except urllib.error.HTTPError as e:
            sc, ck, loc, payload = e.code, e.headers.get("set-cookie"), e.headers.get("location"), e.read().decode()
        if ck:
            self.cookie = ck.split(";")[0]
        if loc:
            self.last_location = loc
        if raw:
            return sc, payload
        try:
            return sc, json.loads(payload)
        except ValueError:
            return sc, {"_text": payload[:300]}

    def req(self, method, path, data=None, raw=False):
        headers = {"cookie": self.cookie} if self.cookie else {}
        body = None
        if data is not None:
            body = json.dumps(data).encode()
            headers["content-type"] = "application/json"
        return self._send(urllib.request.Request(self.base + path, data=body, headers=headers, method=method), raw)

    def form(self, path, fields, raw=False):
        body = urllib.parse.urlencode(fields).encode()
        headers = {"content-type": "application/x-www-form-urlencoded"}
        if self.cookie:
            headers["cookie"] = self.cookie
        return self._send(urllib.request.Request(self.base + path, data=body, headers=headers, method="POST"), raw)

    def upload(self, path, filename, content: bytes, raw=False):
        head = (f"--{BOUNDARY}\r\n"
                f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
                "Content-Type: application/json\r\n\r\n").encode()
        body = head + content + f"\r\n--{BOUNDARY}--\r\n".encode()
        headers = {"content-type": f"multipart/form-data; boundary={BOUNDARY}",
                   "content-length": str(len(body))}
        if self.cookie:
            headers["cookie"] = self.cookie
        return self._send(urllib.request.Request(self.base + path, data=body, headers=headers, method="POST"), raw)


def pid_of(loc):
    m = re.search(r"/projects/(\d+)", loc or "")
    return int(m.group(1)) if m else 0


def tid_of(loc):
    m = re.search(r"/tasks/(\d+)", loc or "")
    return int(m.group(1)) if m else 0


def make_pack(code, name, symbol, brief):
    return {"project": {"code": code, "name": name, "brief": brief,
                        "rules": "验证用纪律：不据此下任何结论。"},
            "make_primary": True,
            "docs": [{"title": "说明", "category": "文档", "path": "a.md", "ext": ".md", "size": 5,
                      "excerpt": "验证记忆库与模板。"}],
            "routines": [{"code": f"k_{code}", "name": "09:10 探针", "at_time": "09:10",
                          "weekdays": "1,2,3,4,5", "checklist": "验证", "grace_minutes": 30}],
            "watchlist": [{"symbol": symbol, "name": name}]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", required=True)
    ap.add_argument("--mock", action="store_true", help="实例带 mock 端点，额外验讨论沉淀与防污染")
    a = ap.parse_args()
    c = C(a.base_url)

    print("== 登录与模板 ==")
    sc, _ = c.form("/login", {"username": "admin", "password": "admin123"})
    check(sc == 303, "登录", str(sc))
    sc, hz = c.req("GET", "/healthz")
    check(hz.get("version", "").startswith("v3.13"), "版本 v3.13+", hz.get("version"))
    check(int(hz.get("project_templates") or 0) == 3, "内置 3 个模板", str(hz.get("project_templates")))

    print("== 6.1 从模板建项目 ==")
    sc, _ = c.form("/projects/from-template", {"template": "dev_app", "name": "模板建的 App 项目", "code": "tplapp"})
    p1 = pid_of(c.last_location)
    check(sc == 303 and p1, "建项目成功", f"{sc} {c.last_location}")
    sc, page = c.req("GET", f"/projects/{p1}", raw=True)
    check("模板建的 App 项目" in page, "项目详情页可访问")
    check("先跑通最小闭环" in page, "brief 来自模板")
    check("每一步都要能验收" in page, "纪律来自模板")
    check("每日构建检查" in page, "例程来自模板")
    sc, hz2 = c.req("GET", "/healthz")
    check(int(hz2.get("routines") or 0) >= 1, "模板例程已建", str(hz2.get("routines")))
    sc, _ = c.form("/projects/from-template", {"template": "nope", "name": "x"})
    check(sc == 303 and "err" in (c.last_location or ""), "不存在的模板被拒且有提示", c.last_location)

    print("== 6.2 手动写记忆（两种口径分开）==")
    sc, _ = c.form("/knowledge", {"scope": "project", "project_id": str(p1),
                                  "title": "这个项目踩过的坑", "content": "部署时忘了挂卷，重启丢数据。"})
    check(sc == 303, "写项目记忆", str(sc))
    sc, _ = c.form("/knowledge", {"scope": "role", "role": "developer",
                                  "title": "开发岗擅长的", "content": "擅长把大改拆成可验收的小步。"})
    check(sc == 303, "写岗位记忆", str(sc))
    sc, _ = c.form("/knowledge", {"scope": "project", "project_id": "0", "title": "缺项目", "content": "x"})
    check("err" in (c.last_location or ""), "项目记忆不选项目被拒", c.last_location)
    sc, _ = c.form("/knowledge", {"scope": "role", "role": "", "title": "缺岗位", "content": "x"})
    check("err" in (c.last_location or ""), "岗位记忆不选岗位被拒", c.last_location)

    sc, kl = c.req("GET", "/api/knowledge")
    items = kl.get("items") or []
    check(len(items) >= 2, "两条记忆都在", str(len(items)))
    check({x["scope"] for x in items} == {"project", "role"}, "两种 scope 都在", str([x["scope"] for x in items]))
    check(all(x["source"] == "manual" for x in items), "人工写的标 manual")

    sc, kl2 = c.req("GET", "/api/knowledge?scope=role")
    check(len(kl2.get("items") or []) == 1, "可按 scope 过滤", str(len(kl2.get("items") or [])))

    print("== 6.3 经验推荐 ==")
    sc, sg = c.req("GET", "/api/knowledge/suggest?q=" + urllib.parse.quote("这个项目部署丢数据"))
    hits = [x["title"] for x in (sg.get("items") or [])]
    check(sc == 200 and len(hits) >= 1, "关键词能召回记忆", str(hits))
    check("这个项目踩过的坑" in hits, "召回到了项目那条", str(hits))
    sc, sg2 = c.req("GET", "/api/knowledge/suggest?q=" + urllib.parse.quote("把大改拆成小步验收"))
    check("开发岗擅长的" in [x["title"] for x in (sg2.get("items") or [])], "岗位记忆也能被召回")
    sc, sg3 = c.req("GET", "/api/knowledge/suggest?q=" + urllib.parse.quote("完全不相干的天文望远镜"))
    check(len(sg3.get("items") or []) == 0, "不相干的不硬凑", str(sg3.get("items")))

    print("== 项目页显示相关经验 ==")
    sc, page2 = c.req("GET", f"/projects/{p1}", raw=True)
    check("相关经验" in page2, "项目页有相关经验区块")
    check("这个项目踩过的坑" in page2, "相关经验里列出了那条记忆")

    print("== 归档沉淀 ==")
    sc, _ = c.form(f"/projects/{p1}/archive", {})
    check(sc == 303, "归档成功", str(sc))
    sc, kl3 = c.req("GET", "/api/knowledge?scope=project")
    titles = [x["title"] for x in (kl3.get("items") or [])]
    check(any("归档总结" in t for t in titles), "归档生成了项目总结记忆", str(titles))
    sc, hz3 = c.req("GET", "/healthz")
    check(int(hz3.get("knowledge") or 0) >= 3, "记忆总数增加", str(hz3.get("knowledge")))

    if a.mock:
        print("== 讨论沉淀 + 防污染（需要 mock 端点）==")
        sc, _ = c.upload("/admin/projects/import", "pack.json",
                         json.dumps(make_pack("kmock", "假端点项目", "sh510050", "验证假端点记忆标记"), ensure_ascii=False).encode())
        p2 = pid_of(c.last_location)
        if not p2:                                  # 导入是重定向到列表页，没有 id，从页面里抓
            _, pj = c.req("GET", "/projects", raw=True)
            ids = [int(x) for x in re.findall(r"/projects/(\d+)", pj)]
            p2 = max(ids) if ids else 0
        check(bool(p2), "导入项目包", c.last_location)
        sc, _ = c.form("/tasks/create", {"title": "讨论沉淀探针", "description": "验证岗位记忆来源标记",
                                          "project_id": str(p2)})
        t1 = tid_of(c.last_location)
        check(bool(t1), "建任务", c.last_location)
        sc, r = c.req("POST", f"/tasks/{t1}/discuss")
        check(sc == 200, "启动讨论", f"{sc} {r}")
        for _ in range(40):
            time.sleep(1.2)
            sc, d = c.req("GET", f"/api/discussions?task_id={t1}")
            if any(x["stage"] == "final" for x in (d.get("items") or [])):
                break
        time.sleep(1.0)
        sc, allk = c.req("GET", "/api/knowledge?scope=role&show_mock=1")
        mock_items = [x for x in (allk.get("items") or []) if x["source"] == "mock"]
        check(len(mock_items) >= 5, "五个岗位各沉淀一条且标 mock", str(len(mock_items)))
        sc, vis = c.req("GET", "/api/knowledge?scope=role")
        vis_items = vis.get("items") or []
        check(bool(vis_items) and all(x["source"] != "mock" for x in vis_items),
              "默认视图里看不到 mock 记忆（且确实有别的记忆）",
              str([x["source"] for x in vis_items]))
        sc, sg4 = c.req("GET", "/api/knowledge/suggest?q=" + urllib.parse.quote("讨论沉淀探针"))
        sg4_items = sg4.get("items") or []
        check(all(x["source"] != "mock" for x in sg4_items), "推荐默认不推 mock 记忆",
              str([x["source"] for x in sg4_items]))
        sc, sg5 = c.req("GET", "/api/knowledge/suggest?include_mock=1&q=" + urllib.parse.quote("讨论沉淀探针"))
        check(any(x["source"] == "mock" for x in (sg5.get("items") or [])), "显式要求时才带上 mock", str(len(sg5.get("items") or [])))

    print("== 页面 ==")
    sc, page = c.req("GET", "/knowledge", raw=True)
    check(sc == 200 and "项目记忆" in page, "记忆页可访问", str(sc))
    check("假端点" in page, "记忆页说明了假端点标记")
    sc, page = c.req("GET", "/knowledge?show_mock=1", raw=True)
    check(sc == 200, "含假端点视图可访问")

    print(f"\n通过 {PASS} 项，失败 {FAIL} 项")
    sys.exit(0 if FAIL == 0 else 1)


if __name__ == "__main__":
    main()
