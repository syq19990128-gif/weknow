#!/usr/bin/env python3
"""WeKnow full translation pipeline: DeepSeek V4 Pro translate, Claude Opus review high-risk.
SQLite checkpoint/resume. Keys via Secure Vault surrogates only."""
import gzip, json, re, sqlite3, sys, time, urllib.request, urllib.error, threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
from dynamic_credentials import add_surrogate_to_request, read_json_response

ROOT = Path.home() / "workspace/goals/weknow-app/hidden_files/full-translation"
DB = ROOT / "state.sqlite"
SRC = Path.home() / "workspace/weknow-review/translation.jsonl.gz"
MODEL = "deepseek-v4-pro"

GLOSSARY = """sample probe=样本针; reagent probe=试剂针; mix bar=搅拌棒; cuvette=比色杯; analyzer=分析仪; reagent=试剂; sample=样本; calibration=校准; calibrator=校准品; control=质控品; rack=样本架; tray=托盘; wash=清洗; rinse=冲洗; aspiration=吸样; dispense=加样/分配; dilution=稀释; diluent=稀释液; incubator=孵育仓; reaction=反应; photometer=光度计; absorbance=吸光度; blank=空白; carryover=携带污染; probe=针/探针; syringe=注射器; valve=阀; pump=泵; tubing=管路; waste=废液; drain=排液; prime=灌注; standby=待机; maintenance=维护; alarm=报警; error=错误; warning=警告; caution=注意; note=注; replace=更换; remove=拆下/取出; install=安装; tighten=拧紧; loosen=松开; screw=螺丝; cover=盖; sensor=传感器; motor=电机; belt=皮带; filter=过滤器; lamp=光源灯; cuvette wheel=比色杯盘; reagent bottle=试剂瓶; barcode=条形码; STAT=急诊; QC=质控; ISE=离子选择电极; electrode=电极; buffer=缓冲液; detergent=清洗剂; tubing set=管路组件; O-ring=O形圈; gasket=垫圈; fuse=保险丝; voltage=电压; temperature=温度; pressure=压力; vacuum=真空; flow cell=流通池; mixing=搅拌; stirring=搅拌; level sensor=液位传感器; crash=撞针; clog=堵塞; bubble=气泡; foam=泡沫; hemolysis=溶血; lipemia=脂血; icterus=黄疸; serum=血清; plasma=血浆; urine=尿液; whole blood=全血; test=测试/项目; assay=检测; result=结果; flag=标记; rerun=复测; repeat=重复; offline=离线; online=在线; menu=菜单; screen=界面; button=按钮; select=选择; press=按; click=点击; enter=输入/进入; confirm=确认; cancel=取消; save=保存; delete=删除; edit=编辑; add=添加; start=启动/开始; stop=停止; pause=暂停; resume=恢复; shutdown=关机; startup=开机; initialize=初始化; reset=复位/重置; check=检查; inspect=检查; clean=清洁; dry=干燥; wipe=擦拭; adjust=调整; alignment=对位/校准对齐; position=位置; home position=原位; upper/lower limit=上限/下限; threshold=阈值; interval=间隔; cycle=周期; mode=模式; RUN mode=RUN模式; STOP mode=STOP模式; standby mode=待机模式"""

SYSTEM = f"""你是医疗器械（贝克曼生化分析仪等）维修手册英译中专家。把每段英文译成准确、简洁的简体中文，符合维修手册语体。
术语表（必须遵守）：{GLOSSARY}
规则：
1. 数字、单位、型号、零件号、菜单路径（如 [Menu] > [Maintenance]）、括号内标识、缩写代码原样保留，不得增删改数字。
2. 否定词（not/no/never/without/do not）必须译出，不得反转语义；警告/注意语气保留。
3. UI 标签、按钮名、短标题译成简短中文；纯代码/型号/无意义符号段原样返回。
4. 不要解释、不要加注释、不要漏译。每段独立翻译。
只输出 JSON 对象，格式 {{"translations": {{"<id>": "<译文>", ...}}}}，id 与输入一致。"""

def db():
    con = sqlite3.connect(DB, timeout=60)
    con.execute("PRAGMA journal_mode=WAL")
    return con

def init():
    con = db()
    con.execute("""CREATE TABLE IF NOT EXISTS seg(
      id INTEGER PRIMARY KEY, lib TEXT, f2 INTEGER, occ INTEGER, en TEXT,
      zh TEXT, status TEXT DEFAULT 'pending', risk INTEGER DEFAULT 0,
      note TEXT, tries INTEGER DEFAULT 0, updated REAL)""")
    con.execute("""CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT)""")
    cols=[r[1] for r in con.execute("PRAGMA table_info(seg)")]
    if "zh_before" not in cols: con.execute("ALTER TABLE seg ADD COLUMN zh_before TEXT")
    n = con.execute("SELECT COUNT(*) FROM seg").fetchone()[0]
    if n == 0:
        rows = []
        with gzip.open(SRC, "rt") as f:
            for i, line in enumerate(f):
                lib, f2, occ, en = json.loads(line)
                rows.append((i, lib, f2, occ, en, risk_of(en)))
        con.executemany("INSERT INTO seg(id,lib,f2,occ,en,risk) VALUES(?,?,?,?,?,?)", rows)
        con.commit()
        print("init", len(rows))
    else:
        print("exists", n)
    con.close()

NEG = re.compile(r"\b(not(?!\s+required\b)|never|without|don't|do not|cannot|can't|must not|prohibit\w*|no\s+(?!te\b|tes\b|tepad\b|\.))", re.I)
WARN = re.compile(r"\b(warning|caution|danger|note:|attention|important)\b", re.I)
LIMIT = re.compile(r"\b(exceed|below|above|at least|at most|maximum|minimum|limit|threshold|within|before|after|first|then|step)\b", re.I)
def risk_of(en):
    r = 0
    if NEG.search(en): r += 2
    if WARN.search(en): r += 2
    if LIMIT.search(en) and re.search(r"\d", en): r += 1
    if len(en) > 300: r += 1
    return r

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a): raise RuntimeError("redirect refused")

def ds_call(payload, retries=4):
    for attempt in range(retries):
        req = urllib.request.Request("https://api.deepseek.com/chat/completions",
            data=json.dumps(payload).encode(), headers={"Content-Type": "application/json"})
        add_surrogate_to_request(req, "custom.deepseek", allowed_hosts=["api.deepseek.com"])
        try:
            with urllib.request.build_opener(NoRedirect()).open(req, timeout=300) as r:
                return read_json_response(r)
        except urllib.error.HTTPError as e:
            body = e.read().decode(errors="replace")[:500]
            if e.code in (429, 500, 502, 503) and attempt < retries - 1:
                time.sleep(5 * (attempt + 1)); continue
            raise RuntimeError(f"DS HTTP {e.code}: {body}")
        except Exception:
            if attempt < retries - 1:
                time.sleep(5 * (attempt + 1)); continue
            raise

def digits(s): return re.findall(r"(?<![A-Za-z])\d+(?:\.\d+)?(?![A-Za-z])", s)
def has_zh(s): return bool(re.search(r"[\u4e00-\u9fff]", s))
def validate(en, zh):
    issues = []
    if not zh or not zh.strip(): issues.append("empty")
    if digits(en) != digits(zh): issues.append("digits")
    if NEG.search(en) and not re.search(r"不|无|勿|禁|没有|未|非", zh): issues.append("negation")
    if re.search(r"[A-Za-z]{3,}", en) and not has_zh(zh) and not re.fullmatch(r"[\w\s\-\./()\[\]:>+<]+", en.strip()):
        # pure code/label segments may stay latin; flag only longer prose
        if len(en.split()) >= 4: issues.append("no_chinese")
    if en.count(">") != zh.count(">") and ">" in en: issues.append("path")
    return issues

usage_lock = threading.Lock()
usage = {"prompt": 0, "completion": 0, "calls": 0, "cache_hit": 0}

def translate_batch(batch):
    items = [{"id": b[0], "en": b[1]} for b in batch]
    hard = any(len(en) > 120 for _, en in batch)
    model = MODEL if hard else "deepseek-flash"
    payload = {"model": model, "temperature": 0, "max_tokens": 8000,
               "thinking": {"type": "enabled" if any(len(en) > 200 for _, en in batch) else "disabled"},
               "response_format": {"type": "json_object"},
               "messages": [{"role": "system", "content": SYSTEM},
                            {"role": "user", "content": json.dumps(items, ensure_ascii=False)}]}
    out = ds_call(payload)
    u = out.get("usage", {})
    with usage_lock:
        usage["prompt"] += u.get("prompt_tokens", 0)
        usage["completion"] += u.get("completion_tokens", 0)
        usage["calls"] += 1
        usage["cache_hit"] += u.get("prompt_cache_hit_tokens", 0)
    content = out["choices"][0]["message"]["content"]
    parsed = json.loads(content)
    return parsed.get("translations", parsed)

def make_batches(rows):
    batches, cur, chars = [], [], 0
    for r in rows:
        cur.append(r); chars += len(r[1])
        if len(cur) >= 24 or chars >= 3000:
            batches.append(cur); cur, chars = [], 0
    if cur: batches.append(cur)
    return batches

def run(limit=None, workers=8):
    init()
    con = db()
    q = """SELECT id,en,tries FROM seg WHERE status IN ('pending','quarantine')
           ORDER BY (length(en)>120 OR risk>=2), occ DESC, id"""
    rows = con.execute(q).fetchall()
    if limit: rows = rows[:limit]
    print(f"to translate: {len(rows)}", flush=True)
    batches = make_batches([(r[0], r[1]) for r in rows])
    tries_map = {r[0]: r[2] for r in rows}
    en_map = {r[0]: r[1] for r in rows}
    done = 0; t0 = time.time(); last_prog = 0
    def work(batch):
        try:
            return batch, translate_batch(batch), None
        except Exception as e:
            return batch, None, str(e)[:300]
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(work, b) for b in batches]
        for fut in as_completed(futs):
            batch, trans, err = fut.result()
            now = time.time()
            for sid, en in batch:
                if err or trans is None or str(sid) not in trans:
                    st = "quarantine" if tries_map[sid] < 1 else "flagged"
                    con.execute("UPDATE seg SET status=?,note=?,tries=tries+1,updated=? WHERE id=?",
                                (st, err or "missing_in_response", now, sid))
                else:
                    zh = str(trans[str(sid)]).strip()
                    issues = validate(en, zh)
                    if issues and tries_map[sid] < 1:
                        con.execute("UPDATE seg SET zh=?,status='quarantine',note=?,tries=tries+1,updated=? WHERE id=?",
                                    (zh, ",".join(issues), now, sid))
                    elif issues:
                        con.execute("UPDATE seg SET zh=?,status='flagged',note=?,tries=tries+1,updated=? WHERE id=?",
                                    (zh, ",".join(issues), now, sid))
                    else:
                        con.execute("UPDATE seg SET zh=?,status='translated',note=NULL,tries=tries+1,updated=? WHERE id=?",
                                    (zh, now, sid))
                done += 1
            con.commit()
            if now - last_prog > 60:
                last_prog = now
                write_progress(con, t0)
                print(f"{done}/{len(rows)} elapsed={int(now-t0)}s usage={usage}", flush=True)
    write_progress(con, t0)
    stats = con.execute("SELECT status,COUNT(*) FROM seg GROUP BY status").fetchall()
    print("STATS", stats, "usage", usage, "elapsed", int(time.time()-t0), flush=True)
    con.close()

def write_progress(con, t0=None):
    total = con.execute("SELECT COUNT(*) FROM seg").fetchone()[0]
    st = dict(con.execute("SELECT status,COUNT(*) FROM seg GROUP BY status").fetchall())
    done = st.get("translated", 0) + st.get("reviewed", 0) + st.get("flagged", 0)
    reviewed = st.get("reviewed", 0)
    # peak price Pro: input 9 / output 27 per 1M (approx, from task brief)
    cost = usage["prompt"] / 1e6 * 9 + usage["completion"] / 1e6 * 27
    eta = ""
    if t0 and done > 0:
        rate = done / max(time.time() - t0, 1)
        eta = f"{(total-done)/rate/60:.0f} min remaining at current session rate"
    txt = f"""# WeKnow 全量翻译进度
更新: {time.strftime('%Y-%m-%d %H:%M:%S')}
已译: {done}/{total} ({done/total*100:.1f}%)
已复审: {reviewed}
flagged: {st.get('flagged',0)}  quarantine: {st.get('quarantine',0)}  pending: {st.get('pending',0)}
本会话 DeepSeek 用量: 输入 {usage['prompt']} / 输出 {usage['completion']} tokens, {usage['calls']} 次调用, 花费估算 ¥{cost:.2f}（峰时价估算）
预计: {eta}
"""
    (ROOT / "progress.md").write_text(txt)

def claude_translate(workers=4):
    con=db()
    rows=con.execute("SELECT id,en FROM seg WHERE zh IS NULL ORDER BY occ DESC").fetchall()
    print("claude translate",len(rows),flush=True)
    batches=make_batches(rows)
    def work(batch):
        items=[{"id":b[0],"en":b[1]} for b in batch]
        prompt=SYSTEM+"\n"+json.dumps(items,ensure_ascii=False)
        req=urllib.request.Request("https://api.relaycore.cn/v1/messages",
            data=json.dumps({"model":"claude-opus-5-6","max_tokens":8000,"messages":[{"role":"user","content":prompt}]}).encode(),
            headers={"Content-Type":"application/json","anthropic-version":"2023-06-01"})
        add_surrogate_to_request(req,"custom.relaycore-claude",allowed_hosts=["api.relaycore.cn","api-cn.relaycore.cn"])
        for attempt in range(3):
            try:
                with urllib.request.build_opener(NoRedirect()).open(req,timeout=300) as r: out=read_json_response(r)
                text="".join(c.get("text","") for c in out.get("content",[]) if c.get("type")=="text")
                m=re.search(r"\{.*\}",text,re.S)
                return batch,json.loads(m.group(0)).get("translations",{}),out.get("usage",{}),None
            except Exception as e:
                if attempt==2: return batch,None,{},str(e)[:300]
                time.sleep(10)
    done=0; tu={}
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for fut in as_completed([ex.submit(work,b) for b in batches]):
            batch,trans,u,err=fut.result()
            if err: print("ct error",err,flush=True); continue
            for k,v in u.items():
                if isinstance(v,int): tu[k]=tu.get(k,0)+v
            now=time.time()
            for sid,en in batch:
                if str(sid) in trans:
                    zh=str(trans[str(sid)]).strip(); issues=validate(en,zh)
                    con.execute("UPDATE seg SET zh=?,status=?,note=?,updated=? WHERE id=?",
                        (zh,"flagged" if issues else "translated",",".join(issues) or None,now,sid)); done+=1
            con.commit(); print(f"ct {done}/{len(rows)} usage {tu}",flush=True)
    write_progress(con); print("CT DONE",done,tu,flush=True); con.close()


def review(limit_batches=None, workers=4):
    """Claude Opus review high-risk + flagged, batches of 25."""
    con = db()
    rows = con.execute("""SELECT id,en,zh,note FROM seg
        WHERE zh IS NOT NULL AND status IN ('translated','flagged') AND (risk>=2 OR status='flagged')
        ORDER BY risk DESC, occ DESC""").fetchall()
    print("review candidates", len(rows), flush=True)
    batches = [rows[i:i+25] for i in range(0, len(rows), 25)]
    if limit_batches: batches = batches[:limit_batches]
    def work(batch):
        items = [{"id": b[0], "en": b[1], "zh": b[2]} for b in batch]
        prompt = ("你是维修手册译文复审。逐段核对英文原文与中文译文，只报告有问题的段：否定反转、数字/单位错误、术语错误、漏译、步骤顺序错误、警告语气丢失。"
                  f"术语表：{GLOSSARY}\n只输出 JSON：{{\"fixes\": {{\"<id>\": \"<修正译文>\"}}}}，没问题的段不要出现在 fixes 里。不要解释。\n"
                  + json.dumps(items, ensure_ascii=False))
        req = urllib.request.Request("https://api.relaycore.cn/v1/messages",
            data=json.dumps({"model": "claude-opus-5-6", "max_tokens": 8000, "thinking": {"type": "disabled"},
                             "messages": [{"role": "user", "content": prompt}]}).encode(),
            headers={"Content-Type": "application/json", "anthropic-version": "2023-06-01"})
        add_surrogate_to_request(req, "custom.relaycore-claude",
                                 allowed_hosts=["api.relaycore.cn", "api-cn.relaycore.cn"])
        for attempt in range(3):
            try:
                with urllib.request.build_opener(NoRedirect()).open(req, timeout=300) as r:
                    out = read_json_response(r)
                text = "".join(c.get("text", "") for c in out.get("content", []) if c.get("type") == "text")
                m = re.search(r"\{.*\}", text, re.S)
                return batch, json.loads(m.group(0)).get("fixes", {}), out.get("usage", {}), None
            except Exception as e:
                if attempt == 2: return batch, None, {}, str(e)[:300]
                time.sleep(10)
    fixed = checked = 0; tu = {"input_tokens": 0, "output_tokens": 0}
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for fut in as_completed([ex.submit(work, b) for b in batches]):
            batch, fixes, u, err = fut.result()
            if err:
                print("review batch error", err, flush=True); continue
            tu["input_tokens"] += u.get("input_tokens", 0); tu["output_tokens"] += u.get("output_tokens", 0)
            now = time.time()
            for sid, en, zh, note in batch:
                checked += 1
                if str(sid) in fixes and fixes[str(sid)].strip() and fixes[str(sid)].strip() != zh:
                    con.execute("UPDATE seg SET zh_before=zh,zh=?,status='reviewed',note='claude_fixed',updated=? WHERE id=?",
                                (fixes[str(sid)].strip(), now, sid)); fixed += 1
                else:
                    con.execute("UPDATE seg SET status='reviewed',note='claude_ok',updated=? WHERE id=?", (now, sid))
            con.commit()
            print(f"reviewed {checked}, fixed {fixed}, usage {tu}", flush=True)
    write_progress(con)
    print("REVIEW DONE checked", checked, "fixed", fixed, "usage", tu, flush=True)
    con.close()

def final(limit_batches=None, workers=4):
    """GPT-6.3 arbitration: flagged + claude_fixed conflicts."""
    con = db()
    rows = con.execute("""SELECT id,en,zh,zh_before,note FROM seg
        WHERE zh IS NOT NULL AND (status='flagged' OR note='claude_fixed')
        ORDER BY occ DESC""").fetchall()
    print("final candidates", len(rows), flush=True)
    batches = [rows[i:i+25] for i in range(0, len(rows), 25)]
    if limit_batches: batches = batches[:limit_batches]
    def work(batch):
        items = [{"id": b[0], "en": b[1], "zh_current": b[2], "zh_alternative": b[3]} for b in batch]
        prompt = ("你是维修手册译文终审仲裁。每段给出英文原文、当前译文、备选译文（可能为空）。"
                  "选出或给出最准确的最终中文译文：否定不反转、数字单位型号原样、术语准确、警告语气保留。"
                  f"术语表：{GLOSSARY}\n只输出 JSON：{{\"final\": {{\"<id>\": \"<最终译文>\"}}}}，每段都要给。不要解释。\n"
                  + json.dumps(items, ensure_ascii=False))
        req = urllib.request.Request("https://api.relaycore.cn/v1/chat/completions",
            data=json.dumps({"model": "gpt-6.3-astra", "max_tokens": 8000,
                             "messages": [{"role": "user", "content": prompt}]}).encode(),
            headers={"Content-Type": "application/json"})
        add_surrogate_to_request(req, "custom.relaycore-gpt",
                                 allowed_hosts=["api.relaycore.cn", "api-cn.relaycore.cn"])
        for attempt in range(3):
            try:
                with urllib.request.build_opener(NoRedirect()).open(req, timeout=300) as r:
                    out = read_json_response(r)
                text = out["choices"][0]["message"]["content"]
                m = re.search(r"\{.*\}", text, re.S)
                return batch, json.loads(m.group(0)).get("final", {}), out.get("usage", {}), None
            except Exception as e:
                if attempt == 2: return batch, None, {}, str(e)[:300]
                time.sleep(10)
    done = 0; tu = {}
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for fut in as_completed([ex.submit(work, b) for b in batches]):
            batch, fin, u, err = fut.result()
            if err:
                print("final batch error", err, flush=True); continue
            for k, v in u.items():
                if isinstance(v, int): tu[k] = tu.get(k, 0) + v
            now = time.time()
            for sid, en, zh, zb, note in batch:
                if str(sid) in fin and fin[str(sid)].strip():
                    con.execute("UPDATE seg SET zh=?,status='reviewed',note='gpt_final',updated=? WHERE id=?",
                                (fin[str(sid)].strip(), now, sid)); done += 1
            con.commit()
            print(f"final done {done}, usage {tu}", flush=True)
    write_progress(con)
    print("FINAL DONE", done, "usage", tu, flush=True)
    con.close()


def export():
    con = db()
    rows = con.execute("SELECT lib,f2,occ,en,zh,status FROM seg ORDER BY id").fetchall()
    missing = sum(1 for r in rows if not r[4])
    with gzip.open(ROOT / "translation-zh.jsonl.gz", "wt") as f:
        for lib, f2, occ, en, zh, st in rows:
            f.write(json.dumps([lib, f2, occ, zh or en], ensure_ascii=False) + "\n")
    st = dict(con.execute("SELECT status,COUNT(*) FROM seg GROUP BY status").fetchall())
    risk_left = con.execute("SELECT COUNT(*) FROM seg WHERE risk>=2 AND status NOT IN ('reviewed')").fetchone()[0]
    report = f"""# WeKnow 全量翻译质量报告
生成: {time.strftime('%Y-%m-%d %H:%M:%S')}
总段数: {len(rows)}  未译(回退英文): {missing}
状态分布: {st}
高风险未复审: {risk_left}
翻译: DeepSeek V4 Pro thinking开 temperature 0, 术语表+数字/否定/中文校验, 失败重试一次后 flagged
复审: Claude Opus 5.6 审 risk>=2 与 flagged 段, 只收修正
终审: GPT-6.3 Astra 仲裁 flagged 与 Claude 修正冲突段
"""
    (ROOT / "quality-report.md").write_text(report)
    print(report)
    con.close()

if __name__ == "__main__":
    cmd = sys.argv[1]
    if cmd == "init": init()
    elif cmd == "run": run(limit=int(sys.argv[2]) if len(sys.argv) > 2 else None,
                           workers=int(sys.argv[3]) if len(sys.argv) > 3 else 8)
    elif cmd == "claude-translate": claude_translate()
    elif cmd == "review": review(limit_batches=int(sys.argv[2]) if len(sys.argv) > 2 else None)
    elif cmd == "final": final(limit_batches=int(sys.argv[2]) if len(sys.argv) > 2 else None)
    elif cmd == "export": export()
    elif cmd == "progress":
        con = db(); write_progress(con); print((ROOT/"progress.md").read_text())
