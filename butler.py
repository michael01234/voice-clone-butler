#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
butler.py — 訓練克隆聲音管家（SPEC v1.4：雙引擎＋採樣透傳＋②甲裁口徑＋組裝交付；v1.4.1：耳判 outbox）

Z220 宿主機（fnOS，Debian 系，Python 3.11，僅標準庫）常駐小管家服務：
接收任務單 → GPU 租戶輪換與生成 → 自動量測 → 出件自查（三級漏斗）→ 成品與報告回傳。
綁定位址可由環境變量 VOICE_BUTLER_BIND 設定（逗號分隔，預設 127.0.0.1；可加自己的 Tailscale 位址），埠 8910；每個請求必驗 X-Token。

啟動法（sudo nohup 行）：
    sudo nohup python3 butler.py >> nohup.out 2>&1 &   # 於工作根目錄下執行

curl 下單：
    curl -s -X POST 'http://127.0.0.1:8910/jobs' \
        -H 'X-Token: <token.txt 內容>' -H 'Content-Type: application/json' \
        --data-binary '{"engine":"indextts","ref":"ref_new29.wav","duration_factor":1.0,"throws":3,"segments":[{"id":"s01","text":"你好，這是克隆聲音測試句。"}]}'

curl 查狀態：
    curl -s -H 'X-Token: <token>' 'http://127.0.0.1:8910/jobs/<job_id>'

curl 取檔：
    curl -s -H 'X-Token: <token>' -O \
        'http://127.0.0.1:8910/jobs/<job_id>/files/s01_t1.wav'
"""

import array
import hashlib
import hmac
import json
import math
import os
import queue
import re
import shutil
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid
import wave
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

# ------------------------------------------------------------------ 常量與路徑
WORK_ROOT = os.environ.get("VOICE_BUTLER_WORK_ROOT", "/vol1/1000/ai/voicejobs")  # 工作根目錄（輸出／日誌／token）
LOG_FILE = os.path.join(WORK_ROOT, "service.log")   # 服務日誌（附加寫，帶時間戳）
TOKEN_FILE = os.path.join(WORK_ROOT, "token.txt")   # token 檔（權限 600）
EARCHECK_DIR = os.environ.get("BUTLER_EARCHECK_DIR") or os.path.join(WORK_ROOT, "earcheck")  # v1.4.1 耳判 outbox 根目錄＝WORK_ROOT/earcheck（環境變量 BUTLER_EARCHECK_DIR 可覆蓋）
BIND_ADDRESSES = tuple(a.strip() for a in os.environ.get("VOICE_BUTLER_BIND", "127.0.0.1").split(",") if a.strip())  # 預設只綁本機回環；要隔網下單，把自己的 Tailscale 位址加進 VOICE_BUTLER_BIND
PORT = int(os.environ.get("VOICE_BUTLER_PORT", "8910"))
INDEXTTS_DIR = os.environ.get("VOICE_BUTLER_INDEXTTS_DIR", "/vol1/1000/ai/indextts")             # 參考聲實檔與 runner 腳本所在
COSYVOICE_DIR = os.environ.get("VOICE_BUTLER_COSYVOICE_DIR", "/vol1/1000/ai/cosyvoice")           # CosyVoice 工作根（refs／input／output）
COS_REF_DIRS = (os.path.join(COSYVOICE_DIR, "refs"), COSYVOICE_DIR,
                INDEXTTS_DIR)                       # cos 單參考聲解析序（首個命中為準）
COSYVOICE_API = "http://127.0.0.1:8000"             # 宿主機直達 cosyvoice 容器發布埠
COS_HEALTH_TIMEOUT_S = 300                          # cos 服務 /health 就緒等待窗（秒）
COS_ITEM_TIMEOUT_CAP_S = 600                        # cos 單掷 HTTP 時限上限（秒）
SPEED_MIN, SPEED_MAX = 0.5, 2.0                     # cos speed 欄位範圍
ASR_SCRIPT = "/vol1/1000/ai/asr/asr.py"             # 自查②文本對齊用（宿主機既有）
CONTAINER_INDEXTTS = "indextts"                     # 租戶輪換白名單：僅此兩容器
CONTAINER_COSYVOICE = "cosyvoice"
ENGINE_INDEXTTS = "indextts"                        # 引擎一：容器內 runner 直跑
ENGINE_COSYVOICE = "cosyvoice"                      # 引擎二（v1.1 接線）：宿主機 HTTP 直打服務口
SEGMENT_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")
MAX_TEXT_LEN = 2000
DURATION_FACTOR_MIN, DURATION_FACTOR_MAX = 0.5, 2.0
THROWS_MIN, THROWS_MAX = 1, 12
JOB_TOTAL_TIMEOUT = 3600                            # 單任務生成總時限（秒）
JOB_RETENTION_S = 7 * 24 * 3600                     # 已完成作業保留期（Pi 盲審修復③）
JOB_CLEANUP_INTERVAL_S = 3600                       # 作業清理線程巡檢間隔（秒）
MAX_BODY_BYTES = 8 * 1024 * 1024
STATUS_QUEUED, STATUS_RUNNING = "queued", "running"
STATUS_DONE, STATUS_FAILED = "done", "failed"
FILE_TYPES = {".wav": "audio/wav",
              ".mp3": "audio/mpeg",
              ".json": "application/json; charset=utf-8",
              ".txt": "text/plain; charset=utf-8"}
KIND_GENERATION = "generation"                      # 任務單種類：生成（缺省，v1.3 行為逐字不變）
KIND_ASSEMBLE = "assemble"                          # 任務單種類：組裝交付（v1.4，§12）
GAP_S_DEFAULT, GAP_S_MIN, GAP_S_MAX = 1.2, 0.0, 5.0  # 組裝段間靜音秒數：默認與範圍（§12）
ASSEMBLE_TOTAL_MAX_S = 3600                         # 組裝全本總長上限（秒，以幀數計，§12）
ASSEMBLE_PICKS_MAX = 512                            # 組裝 picks 項數上限（受理成本封頂，v1.4 審計 F5）

# ------------------------------------------------------------------ 服務日誌
_LOG_LOCK = threading.Lock()

def log(message):
    """附加寫服務日誌（帶時間戳）；寫入失敗不影響服務。"""
    line = "%s %s\n" % (time.strftime("%Y-%m-%d %H:%M:%S"), message)
    with _LOG_LOCK:
        try:
            with open(LOG_FILE, "a", encoding="utf-8") as fh:
                fh.write(line)
        except OSError:
            pass

def ensure_runtime_paths():
    """確保工作根目錄存在（日誌、token、任務輸出皆在其下）。"""
    os.makedirs(WORK_ROOT, exist_ok=True)

# ------------------------------------------------------------------ token 鑑權
_TOKEN_LOCK = threading.Lock()

def ensure_token_file():
    """token 檔不存在則自動生成（權限 600）；已存在則不動。"""
    if os.path.exists(TOKEN_FILE):
        return
    fd = os.open(TOKEN_FILE, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, (uuid.uuid4().hex + "\n").encode("ascii"))
    finally:
        os.close(fd)
    os.chmod(TOKEN_FILE, 0o600)
    log("token.txt 不存在，已自動生成 token（權限 600）")

def load_token():
    try:
        with _TOKEN_LOCK:
            with open(TOKEN_FILE, "r", encoding="utf-8") as fh:
                return fh.read().strip()
    except OSError:
        return None

def token_matches(header_value):
    token = load_token()
    if not token or not isinstance(header_value, str):
        return False
    return hmac.compare_digest(token.encode("utf-8"),
                               header_value.strip().encode("utf-8"))

# ------------------------------------------------------------------ 任務儲存
class Job:
    """一張任務單的記錄體；狀態 queued → running → done/failed。"""

    def __init__(self, job_id, spec):
        self.job_id = job_id
        self.spec = spec
        self.status = STATUS_QUEUED
        self.created_ts = time.time()
        self.created_at = time.strftime("%Y-%m-%d %H:%M:%S")
        self.error = None

JOBS = {}
JOBS_LOCK = threading.Lock()
JOB_QUEUE = queue.Queue()        # 單任務佇列（FIFO），背景 worker 逐單執行

def job_dir(job_id):
    return os.path.join(WORK_ROOT, job_id)

def get_job(job_id):
    with JOBS_LOCK:
        return JOBS.get(job_id)

def create_job(spec):
    job_id = "job-%s-%s" % (time.strftime("%Y%m%d-%H%M%S"), uuid.uuid4().hex[:8])
    job = Job(job_id, spec)
    with JOBS_LOCK:
        JOBS[job_id] = job
    JOB_QUEUE.put(job_id)
    return job

def cleanup_finished_jobs():
    """Pi 盲審修復③（2026-12-01）：已完成（done/failed）作業逾保留期 7 天，
    記憶體記錄與磁碟目錄一併清除，防 JOBS 字典永久駐留膨脹。
    排隊中／執行中不動。回傳清除數。"""
    cutoff = time.time() - JOB_RETENTION_S
    with JOBS_LOCK:
        stale = [jid for jid, job in JOBS.items()
                 if job.status in (STATUS_DONE, STATUS_FAILED)
                 and job.created_ts < cutoff]
        for jid in stale:
            del JOBS[jid]
    for jid in stale:
        shutil.rmtree(job_dir(jid), ignore_errors=True)
    if stale:
        log("作業清理：清除 %d 個逾保留期（7 天）的已完成作業" % len(stale))
    return len(stale)

def cleanup_loop():
    """作業清理背景線程：每小時巡檢一次。"""
    while True:
        time.sleep(JOB_CLEANUP_INTERVAL_S)
        try:
            cleanup_finished_jobs()
        except Exception as exc:  # 清理出錯不許拖垮服務
            log("作業清理異常：%r" % (exc,))

# ------------------------------------------------------------------ 任務單校驗（§5）
class JobValidationError(Exception):
    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason

def _is_bare_filename(name):
    """只許裸檔名：非空、非「.」「..」、不含路徑分隔或 NUL。"""
    return (isinstance(name, str) and name not in ("", ".", "..")
            and "/" not in name and "\\" not in name and "\x00" not in name)

SAMPLING_RANGES = {  # v1.2：indextts 採樣透傳白名單（鍵名對齊 infer 的 generation_kwargs）
    "temperature": (0.05, 2.0), "top_p": (0.05, 1.0),
    "top_k": (1, 200), "repetition_penalty": (0.5, 20.0)}

def _validate_sampling(raw):
    """校驗可選 sampling 欄：只許四鍵、逐鍵型別與範圍；回傳正規化 dict
    （未帶欄或空 dict 回空 dict＝不覆寫、沿用模型內部默認）。"""
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise JobValidationError("sampling 必須是對象（只許 temperature／top_p／top_k／repetition_penalty 四鍵）")
    out = {}
    for key, value in raw.items():
        if key not in SAMPLING_RANGES:
            raise JobValidationError("sampling 不許帶白名單外鍵：%s" % key)
        lo, hi = SAMPLING_RANGES[key]
        if key == "top_k":
            if isinstance(value, bool) or not isinstance(value, int):
                raise JobValidationError("sampling.top_k 必須是整數")
        elif isinstance(value, bool) or not isinstance(value, (int, float)):
            raise JobValidationError("sampling.%s 必須是數字" % key)
        if not (lo <= value <= hi):
            raise JobValidationError("sampling.%s 超出 %s–%s，拒收" % (key, lo, hi))
        out[key] = int(value) if key == "top_k" else float(value)
    return out

def _resolve_cos_ref(ref):
    """cos 單參考聲解析：按 COS_REF_DIRS 序找實檔，回傳全路徑或 None。"""
    for base in COS_REF_DIRS:
        path = os.path.join(base, ref)
        if os.path.isfile(path):
            return path
    return None

def _validate_assemble_payload(data):
    """§12 組裝單校驗：picks 非空陣列；逐項 segment 為段號字串、source_job 為
    來源 job id、file 沿用裸檔名判準、ear_verified 必須恰為布林 True
    （§7 人耳驗散件硬閘的受理期機器執行：缺失／False／非布林一律拒收並
    指明哪一項）。受理期即驗 source_job 目錄與每件實檔存在，缺一拒收。
    gap_s 選填默認 1.2、範圍 0–5、須數值。回傳正規化 spec。"""
    gap_s = data.get("gap_s", GAP_S_DEFAULT)
    if isinstance(gap_s, bool) or not isinstance(gap_s, (int, float)):
        raise JobValidationError("gap_s 必須是數字（段間靜音秒數）")
    if not (GAP_S_MIN <= gap_s <= GAP_S_MAX):
        raise JobValidationError("gap_s 超出 0–5，拒收")
    gap_s = float(gap_s)

    picks = data.get("picks")
    if not isinstance(picks, list) or not picks:
        raise JobValidationError(
            "picks 必須是非空陣列 [{segment, source_job, file, ear_verified}]")
    if len(picks) > ASSEMBLE_PICKS_MAX:
        raise JobValidationError(
            "picks 項數 %d 超過上限 %d，拒收" % (len(picks), ASSEMBLE_PICKS_MAX))
    normalized = []
    for index, pick in enumerate(picks):
        where = "picks[%d]" % index
        if not isinstance(pick, dict):
            raise JobValidationError(
                "%s 必須是 {segment, source_job, file, ear_verified} 對象" % where)
        segment = pick.get("segment")
        if not isinstance(segment, str) or not segment.strip():
            raise JobValidationError("%s.segment 必須是非空字串（段號）" % where)
        source_job = pick.get("source_job")
        if not isinstance(source_job, str) or not source_job:
            raise JobValidationError("%s.source_job 必須是來源 job id 字串" % where)
        if ("/" in source_job or "\\" in source_job or "\x00" in source_job
                or source_job in (".", "..")):
            raise JobValidationError(
                "%s.source_job 不得含路徑成分：%s" % (where, source_job))
        fname = pick.get("file")
        if not _is_bare_filename(fname):
            raise JobValidationError("%s.file 必須是裸檔名（不得含路徑）" % where)
        if pick.get("ear_verified") is not True:
            raise JobValidationError(
                "%s.ear_verified 必須恰為 true（§7 人耳驗散件硬閘："
                "散件須先過人耳才准組裝）" % where)
        if not os.path.isdir(job_dir(source_job)):
            raise JobValidationError(
                "%s.source_job 目錄不存在：%s" % (where, source_job))
        if not os.path.isfile(os.path.join(job_dir(source_job), fname)):
            raise JobValidationError(
                "%s 檔案不存在：%s/%s" % (where, source_job, fname))
        normalized.append({"segment": segment, "source_job": source_job,
                           "file": fname, "ear_verified": True})
    return {"kind": KIND_ASSEMBLE, "picks": normalized, "gap_s": gap_s}

def validate_job_payload(data):
    """逐欄校驗任務單；不合規拋 JobValidationError，原因直接回給下單方。
    v1.4：kind 缺省＝generation，舊單校驗路徑逐字不變；kind="assemble"
    走 §12 組裝校驗（_validate_assemble_payload）；未知 kind 拒收。"""
    if not isinstance(data, dict):
        raise JobValidationError("任務單必須是 JSON 對象")

    kind = data.get("kind", KIND_GENERATION)
    if kind == KIND_ASSEMBLE:
        return _validate_assemble_payload(data)
    if kind != KIND_GENERATION:
        raise JobValidationError(
            'kind 只許 "%s"（缺省）或 "%s"，拒收：%r'
            % (KIND_GENERATION, KIND_ASSEMBLE, kind))

    engine = data.get("engine")
    if engine not in (ENGINE_INDEXTTS, ENGINE_COSYVOICE):
        raise JobValidationError('engine 必須是 "indextts" 或 "cosyvoice"')

    ref = data.get("ref")
    if not _is_bare_filename(ref):
        raise JobValidationError("ref 必須是裸檔名（不得含路徑）")

    extra = {}
    if engine == ENGINE_INDEXTTS:
        if not os.path.isfile(os.path.join(INDEXTTS_DIR, ref)):
            raise JobValidationError("參考聲實檔不存在：%s" % ref)
        factor = data.get("duration_factor")
        if isinstance(factor, bool) or not isinstance(factor, (int, float)):
            raise JobValidationError("duration_factor 必須是數字")
        if not (DURATION_FACTOR_MIN <= factor <= DURATION_FACTOR_MAX):
            raise JobValidationError("duration_factor 超出 0.5–2.0，拒收")
        factor = float(factor)
        sampling = _validate_sampling(data.get("sampling"))
        if sampling:
            extra["sampling"] = sampling
    else:
        if data.get("sampling") is not None:
            raise JobValidationError("sampling 僅 indextts 單適用，cosyvoice 單拒收此欄")
        ref_path = _resolve_cos_ref(ref)
        if ref_path is None:
            raise JobValidationError(
                "參考聲實檔不存在（cos 解析序 %s）：%s"
                % ("、".join(COS_REF_DIRS), ref))
        instruct_text = data.get("instruct_text")
        if not isinstance(instruct_text, str) or not instruct_text.strip():
            raise JobValidationError("cosyvoice 單必須帶非空 instruct_text（認定指令）")
        if len(instruct_text) > MAX_TEXT_LEN:
            raise JobValidationError("instruct_text 超過 2000 字")
        prompt_text = data.get("prompt_text")
        if not isinstance(prompt_text, str):
            raise JobValidationError("cosyvoice 單必須帶 prompt_text 欄位（參考聲原文，可空字串）")
        if len(prompt_text) > MAX_TEXT_LEN:
            raise JobValidationError("prompt_text 超過 2000 字")
        speed = data.get("speed", 1.0)
        if isinstance(speed, bool) or not isinstance(speed, (int, float)):
            raise JobValidationError("speed 必須是數字")
        if not (SPEED_MIN <= speed <= SPEED_MAX):
            raise JobValidationError("speed 超出 0.5–2.0，拒收")
        speed = float(speed)
        # 漏斗等值 df：cos 以 speed 控時長，與 df 語義互為倒數（預期時長 ∝ df
        # ∝ 1/speed）；存 1/speed 使①截斷檢查與③字速歸一沿用同一套公式。
        factor = round(1.0 / speed, 4)
        extra = {"ref_path": ref_path, "instruct_text": instruct_text,
                 "prompt_text": prompt_text, "speed": speed}

    throws = data.get("throws")
    if isinstance(throws, bool) or not isinstance(throws, int):
        raise JobValidationError("throws 必須是整數（每段掷數）")
    if not (THROWS_MIN <= throws <= THROWS_MAX):
        raise JobValidationError("throws 超出 1–12，拒收")

    segments = data.get("segments")
    if not isinstance(segments, list) or not segments:
        raise JobValidationError("segments 必須是非空列表 [{id, text}]")
    normalized, seen = [], set()
    for index, seg in enumerate(segments):
        if not isinstance(seg, dict):
            raise JobValidationError("segments[%d] 必須是 {id, text} 對象" % index)
        seg_id = seg.get("id")
        if not isinstance(seg_id, str) or not SEGMENT_ID_RE.match(seg_id):
            raise JobValidationError("segments[%d].id 只許 ^[A-Za-z0-9_-]+$" % index)
        if seg_id in seen:
            raise JobValidationError("segments[%d].id 重複：%s" % (index, seg_id))
        seen.add(seg_id)
        text = seg.get("text")
        if not isinstance(text, str) or not text.strip():
            raise JobValidationError("segments[%d].text 不得為空" % index)
        if len(text) > MAX_TEXT_LEN:
            raise JobValidationError("segments[%d].text 超過 2000 字" % index)
        normalized.append({"id": seg_id, "text": text})

    spec = {"kind": KIND_GENERATION,
            "engine": engine, "ref": ref, "duration_factor": factor,
            "throws": throws, "segments": normalized}
    spec.update(extra)
    return spec

# ------------------------------------------------------------------ HTTP 服務與路由
class ButlerHandler(BaseHTTPRequestHandler):
    server_version = "VoiceButler/1.4.1"
    timeout = 60

    def _send_json(self, status, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authorized(self):
        """每個請求必驗 X-Token；缺失或不符回 401 並記日誌。"""
        header = self.headers.get("X-Token")
        if token_matches(header):
            return True
        reason = "缺 X-Token" if header is None else "X-Token 不符"
        log("401 未授權 remote=%s path=%s 原因=%s"
            % (self.client_address[0], self.path, reason))
        self._send_json(401, {"error": "未授權：" + reason})
        return False

    def log_message(self, fmt, *args):
        pass  # 連線雜訊不落盤；關鍵事件由各處理器自行記錄

    def do_GET(self):
        if not self._authorized():
            return
        path = unquote(urlparse(self.path).path)
        if path == "/health":
            # Pi 盲審可選：版本欄由 server_version 派生，不另寫死第二份
            self._send_json(200, {"ok": True,
                                  "version": self.server_version.split("/", 1)[-1]})
            return
        if path == "/jobs":
            self._list_jobs()
            return
        match = re.match(r"^/jobs/([A-Za-z0-9_-]+)$", path)
        if match:
            self._job_detail(match.group(1))
            return
        match = re.match(r"^/jobs/([A-Za-z0-9_-]+)/files/([^/]+)$", path)
        if match:
            self._job_file(match.group(1), match.group(2))
            return
        self._send_json(404, {"error": "not found"})

    def _list_jobs(self):
        with JOBS_LOCK:
            items = [{"job_id": job.job_id, "status": job.status}
                     for job in sorted(JOBS.values(), key=lambda j: j.created_ts)]
        self._send_json(200, {"jobs": items})

    def _job_detail(self, job_id):
        job = get_job(job_id)
        if job is None:
            self._send_json(404, {"error": "job 不存在：%s" % job_id})
            return
        results = None
        results_path = os.path.join(job_dir(job_id), "results.json")
        if os.path.isfile(results_path):
            try:
                with open(results_path, "r", encoding="utf-8") as fh:
                    results = json.load(fh)
            except (OSError, ValueError):
                results = {"error": "results.json 讀取或解析失敗"}
        detail = {"job_id": job.job_id, "status": job.status,
                  "created_at": job.created_at, "results": results}
        if job.error:
            detail["error"] = job.error
        self._send_json(200, detail)

    def _job_file(self, job_id, name):
        if not _is_bare_filename(name):   # 只許裸檔名，防路徑穿越
            self._send_json(400, {"error": "檔名只許裸檔名"})
            return
        if get_job(job_id) is None:
            self._send_json(404, {"error": "job 不存在：%s" % job_id})
            return
        file_path = os.path.join(job_dir(job_id), name)
        if os.path.basename(file_path) != name or not os.path.isfile(file_path):
            self._send_json(404, {"error": "檔案不存在：%s" % name})
            return
        try:
            size = os.path.getsize(file_path)
            self.send_response(200)
            self.send_header("Content-Type", FILE_TYPES.get(
                os.path.splitext(name)[1].lower(), "application/octet-stream"))
            self.send_header("Content-Length", str(size))
            self.end_headers()
            with open(file_path, "rb") as fh:
                while True:
                    chunk = fh.read(65536)
                    if not chunk:
                        break
                    self.wfile.write(chunk)
        except OSError:
            log("取檔中斷 job=%s name=%s" % (job_id, name))

    def do_POST(self):
        if not self._authorized():
            return
        if unquote(urlparse(self.path).path) != "/jobs":
            self._send_json(404, {"error": "not found"})
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length <= 0:
            self._send_json(400, {"error": "缺少請求體"})
            return
        if length > MAX_BODY_BYTES:
            self.close_connection = True
            self._send_json(413, {"error": "請求體過大"})
            return
        raw = self.rfile.read(length)
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            self._send_json(400, {"error": "請求體不是合法 JSON"})
            return
        try:
            spec = validate_job_payload(data)
        except JobValidationError as exc:
            log("任務單拒收 remote=%s 原因=%s" % (self.client_address[0], exc.reason))
            self._send_json(400, {"error": exc.reason})
            return
        job = create_job(spec)
        if spec.get("kind") == KIND_ASSEMBLE:
            log("接單 job_id=%s kind=assemble 段數=%d gap_s=%s remote=%s"
                % (job.job_id, len(spec["picks"]), spec["gap_s"],
                   self.client_address[0]))
        else:
            log("接單 job_id=%s engine=%s ref=%s 段數=%d 每段掷數=%d remote=%s"
                % (job.job_id, spec["engine"], spec["ref"], len(spec["segments"]),
                   spec["throws"], self.client_address[0]))
        self._send_json(200, {"job_id": job.job_id})

# ------------------------------------------------------------------ HTTP 服務啟動
def run_http_servers():
    """按 BIND_ADDRESSES 逐址起服務線程（預設 127.0.0.1:8910）。"""
    started = []
    for host in BIND_ADDRESSES:
        try:
            httpd = ThreadingHTTPServer((host, PORT), ButlerHandler)
        except OSError as exc:
            log("HTTP 綁定失敗 %s:%d：%s" % (host, PORT, exc))
            continue
        threading.Thread(target=httpd.serve_forever, name="http-" + host,
                         daemon=True).start()
        started.append(httpd)
        log("HTTP 服務已綁定 %s:%d" % (host, PORT))
    if not started:
        raise RuntimeError("無法綁定任何位址：%s" % ", ".join(BIND_ADDRESSES))
    return started

# ------------------------------------------------------------------ 執行引擎常量（§6／§7）
GPU_REVERIFY_WAIT = 90                               # restart 容器後 GPU 再驗等待窗（秒）
GENERATION_TIMEOUT_CAP_S = 2700                      # 單輪生成子程序硬上限（Pi 盲審修復⑤）
ASR_TIMEOUT_S = 180                                  # 單檔 ASR 回讀時限上限（秒）
ASR_CONCURRENCY = 6                                  # ASR 回讀並發數（Pi 盲審修復④，4–8 間取 6）
RUNNER_DIR_CONTAINER = "/workspace/indextts"         # 容器內掛載點（checkpoints 所在）
CONTAINER_OUT_DIR = "/workspace/indextts/.butler_out"
HOST_OUT_DIR = os.path.join(INDEXTTS_DIR, ".butler_out")
SILENCE_DBFS = -45.0                                # 靜默判定閾值（dBFS）
WINDOW_SECONDS = 0.01                               # 量測窗長（10ms）
MIN_INTERNAL_SILENCE = 0.15                          # 字內靜默斷口最小秒數（自查①）

# ------------------------------------------------------------------ 子程序執行紀律（§6：一律參數列表，禁 shell=True）
def run_cmd(args, timeout=60, env=None):
    """一律參數列表呼叫子程序；回傳 (退出碼, stdout, stderr)。env 可選覆寫。"""
    try:
        proc = subprocess.run(args, timeout=timeout, env=env,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except subprocess.TimeoutExpired:
        return 124, "", "子程序逾時（%ss）" % timeout
    except FileNotFoundError:
        return 127, "", "找不到可執行檔：%s" % args[0]
    except OSError as exc:
        return 126, "", "子程序無法執行：%s" % exc
    return (proc.returncode,
            proc.stdout.decode("utf-8", "replace"),
            proc.stderr.decode("utf-8", "replace"))

# ------------------------------------------------------------------ 租戶輪換（只 stop/start 兩容器，永不碰其他容器，永不 prune）
ROTATION_WHITELIST = (CONTAINER_INDEXTTS, CONTAINER_COSYVOICE)

def _guard_container(container):
    """白名單護欄：只有 indextts 與 cosyvoice 可被 stop/start/restart。"""
    if container not in ROTATION_WHITELIST:
        raise RuntimeError("租戶輪換白名單外的容器，拒絕操作：%s" % container)

def container_state(container):
    """回傳容器狀態字串（running 等）；查不到回 None。"""
    _guard_container(container)
    code, out, _ = run_cmd(["docker", "inspect", "-f", "{{.State.Status}}", container], 30)
    return out.strip() if code == 0 else None

def docker_stop(container):
    _guard_container(container)
    code, out, err = run_cmd(["docker", "stop", container], 180)
    return code == 0, (out or err).strip()

def docker_start(container):
    _guard_container(container)
    code, out, err = run_cmd(["docker", "start", container], 180)
    return code == 0, (out or err).strip()

def docker_restart(container):
    _guard_container(container)
    code, out, err = run_cmd(["docker", "restart", container], 240)
    return code == 0, (out or err).strip()

def rotate_gpu_to_indextts(runlog):
    """§6 租戶輪換：先停 cosyvoice 騰出 GPU，再確保 indextts 在跑。
    回傳 (是否就緒, 是否由本管家停掉 cosyvoice, 失敗原因)。"""
    stopped_cosyvoice = False
    if container_state(CONTAINER_COSYVOICE) == "running":
        ok, note = docker_stop(CONTAINER_COSYVOICE)
        stopped_cosyvoice = ok
        runlog.add("租戶輪換：stop cosyvoice " + ("成功" if ok else "失敗：" + note))
        if not ok:
            return False, stopped_cosyvoice, "無法停掉 cosyvoice：%s" % note
    if container_state(CONTAINER_INDEXTTS) == "running":
        runlog.add("租戶輪換：indextts 已在運行，免 start")
    else:
        ok, note = docker_start(CONTAINER_INDEXTTS)
        runlog.add("租戶輪換：start indextts " + ("成功" if ok else "失敗：" + note))
        if not ok:
            return False, stopped_cosyvoice, "indextts 容器無法啟動：%s" % note
    return True, stopped_cosyvoice, None

def release_gpu(runlog, restore_cosyvoice):
    """任務收尾：停 indextts 釋放 GPU；此前由本管家停掉的 cosyvoice 復位 start。
    仍只動白名單兩容器，永不 prune。"""
    ok, note = docker_stop(CONTAINER_INDEXTTS)
    runlog.add("釋放 GPU：stop indextts " + ("成功" if ok else "失敗：" + note))
    if restore_cosyvoice:
        ok, note = docker_start(CONTAINER_COSYVOICE)
        runlog.add("復位租戶：start cosyvoice " + ("成功" if ok else "失敗：" + note))

def rotate_gpu_to_cosyvoice(runlog):
    """v1.1 租戶輪換（cos 單）：先停 indextts 騰出 GPU，再確保 cosyvoice 在跑。
    回傳 (是否就緒, 是否由本管家停掉 indextts, 失敗原因)。"""
    stopped_indextts = False
    if container_state(CONTAINER_INDEXTTS) == "running":
        ok, note = docker_stop(CONTAINER_INDEXTTS)
        stopped_indextts = ok
        runlog.add("租戶輪換：stop indextts " + ("成功" if ok else "失敗：" + note))
        if not ok:
            return False, stopped_indextts, "無法停掉 indextts：%s" % note
    if container_state(CONTAINER_COSYVOICE) == "running":
        runlog.add("租戶輪換：cosyvoice 已在運行，免 start")
    else:
        ok, note = docker_start(CONTAINER_COSYVOICE)
        runlog.add("租戶輪換：start cosyvoice " + ("成功" if ok else "失敗：" + note))
        if not ok:
            return False, stopped_indextts, "cosyvoice 容器無法啟動：%s" % note
    return True, stopped_indextts, None

def release_gpu_cosyvoice(runlog, restore_indextts):
    """cos 單收尾：停 cosyvoice 釋放 GPU；此前由本管家停掉的 indextts 復位 start。
    仍只動白名單兩容器，永不 prune。"""
    ok, note = docker_stop(CONTAINER_COSYVOICE)
    runlog.add("釋放 GPU：stop cosyvoice " + ("成功" if ok else "失敗：" + note))
    if restore_indextts:
        ok, note = docker_start(CONTAINER_INDEXTTS)
        runlog.add("復位租戶：start indextts " + ("成功" if ok else "失敗：" + note))

def wait_cosyvoice_health(runlog):
    """等 cosyvoice 服務 /health 回 200（模型載入需時）；逾時回 (False, 原因)。"""
    deadline = time.time() + COS_HEALTH_TIMEOUT_S
    last = "無回應"
    while time.time() < deadline:
        try:
            req = urllib.request.Request(COSYVOICE_API + "/health")
            with urllib.request.urlopen(req, timeout=5) as resp:
                if resp.status == 200:
                    runlog.add("cosyvoice 服務 /health 200：服務就緒，才開跑")
                    return True, None
                last = "HTTP %s" % resp.status
        except Exception as exc:
            last = repr(exc)[:120]
        time.sleep(3)
    reason = "cosyvoice 服務 /health %ds 內未就緒（最後狀態：%s）" % (
        COS_HEALTH_TIMEOUT_S, last)
    runlog.add(reason)
    return False, reason

# ------------------------------------------------------------------ GPU 直通驗證與宿主機功耗牆（§6）
def probe_container_gpu(container=CONTAINER_INDEXTTS):
    """容器內跑 nvidia-smi：回傳 (GPU 是否在位, 輸出摘記)。"""
    code, out, err = run_cmd(["docker", "exec", container, "nvidia-smi"], 60)
    return (code == 0 and "NVIDIA" in out), (out or err).strip()

def verify_container_gpu(runlog, container=CONTAINER_INDEXTTS):
    """§6：容器內 nvidia-smi 驗 GPU 直通；在位才開跑；失效則 restart 容器
    一次再驗，再敗即任務失敗並記明原因。回傳 (是否在位, 失敗原因)。"""
    ok, detail = probe_container_gpu(container)
    if ok:
        runlog.add("容器內 nvidia-smi 驗證通過：GPU 直通在位，才開跑（%s）" % container)
        return True, None
    runlog.add("容器內 nvidia-smi 首驗失效；restart 容器一次再驗。摘記：%s" % detail[:300])
    restarted, note = docker_restart(container)
    if not restarted:
        runlog.add("restart %s 失敗：%s" % (container, note))
        return False, "GPU 直通失效且 restart 容器失敗：%s" % note
    deadline = time.time() + GPU_REVERIFY_WAIT
    while time.time() < deadline:
        ok, detail = probe_container_gpu(container)
        if ok:
            runlog.add("restart 後容器內 nvidia-smi 再驗通過：GPU 直通在位")
            return True, None
        time.sleep(5)
    reason = "GPU 直通失效：restart 後再驗仍敗，任務判失敗（§6 紀律）"
    runlog.add("%s；最後摘記：%s" % (reason, detail[:300]))
    return False, reason

def record_host_power(runlog):
    """§6：宿主機 nvidia-smi 讀功耗牆，只讀記錄進 run_log，不改任何設定。"""
    code, out, err = run_cmd(["nvidia-smi", "--query-gpu=power.limit",
                              "--format=csv,noheader,nounits"], 30)
    if code != 0:
        runlog.add("宿主機功耗牆讀取失敗（只讀，不影響任務）：%s"
                   % (err or "無輸出").strip()[:200])
        return
    watts = [line.strip() for line in out.splitlines() if line.strip()]
    limit = "；".join(watts) + " W" if watts else "無輸出"
    runlog.add("宿主機功耗牆（nvidia-smi 只讀記錄）：%s" % limit)

# ------------------------------------------------------------------ runner 腳本與容器內生成（§6）
RUNNER_TEMPLATE = '''#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# butler 產生的 runner：於容器內執行；IndexTTS2 只載入一次，逐項逐掷 infer。
import json
import os
import sys


def main():
    items = json.load(open(sys.argv[1], encoding="utf-8"))
    checkpoints = "/workspace/indextts/checkpoints"
    from indextts.infer_v2_5 import IndexTTS2
    tts = IndexTTS2(cfg_path=os.path.join(checkpoints, "config.yaml"),
                    model_dir=checkpoints, use_bf16=True)
    ok = fail = 0
    for item in items:
        out_path = item["out"]
        try:
            os.makedirs(os.path.dirname(out_path), exist_ok=True)
            tts.infer(item["ref"], item["text"], out_path, "ZH",
                      duration_factor=item["df"],
                      **item.get("sampling") or {})
            ok += 1
            print("ITEM_OK " + out_path, flush=True)
        except Exception as exc:
            fail += 1
            print("ITEM_FAIL %s %r" % (out_path, exc), flush=True)
    print("RUNNER_DONE ok=%d fail=%d" % (ok, fail), flush=True)
    return 0 if ok == len(items) and fail == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
'''

def write_runner(job_id, items):
    """把 runner 腳本與掷項清單寫進 /vol1/1000/ai/indextts/；
    回傳 (容器內腳本路徑, 容器內清單路徑)。"""
    stem = "butler_%s" % job_id
    with open(os.path.join(INDEXTTS_DIR, stem + ".py"), "w", encoding="utf-8") as fh:
        fh.write(RUNNER_TEMPLATE)
    with open(os.path.join(INDEXTTS_DIR, stem + ".json"), "w", encoding="utf-8") as fh:
        json.dump(items, fh, ensure_ascii=False)
    return (os.path.join(RUNNER_DIR_CONTAINER, stem + ".py"),
            os.path.join(RUNNER_DIR_CONTAINER, stem + ".json"))

def run_generation(job_id, spec, plan, runlog, remaining_s):
    """執行一輪生成。plan 為 [(seg_id, throw_no, text), ...]；
    以 docker exec indextts python 執行 runner（參數列表，禁 shell=True）。
    回傳 (本輪 runner 是否全成, 搬入任務目錄的檔名清單)。"""
    items = []
    for seg_id, throw_no, text in plan:
        items.append({
            "ref": os.path.join(RUNNER_DIR_CONTAINER, spec["ref"]),
            "text": text,
            "out": os.path.join(CONTAINER_OUT_DIR, job_id,
                                "%s_t%d.wav" % (seg_id, throw_no)),
            "df": spec["duration_factor"],
            "sampling": spec.get("sampling") or {},
        })
    script_c, items_c = write_runner(job_id, items)
    runlog.add("runner 已寫進宿主機 indextts 目錄（容器路徑 %s；%d 掷項）"
               % (script_c, len(items)))
    runlog.add("採樣設定：%s" % (("覆寫 %s" % spec["sampling"])
                                 if spec.get("sampling")
                                 else "模型內部默認（未覆寫）"))
    # Pi 盲審修復⑤（2026-12-01）：時限隨任務剩餘時間收縮並設獨立硬上限，
    # 不再以 max(60, remaining) 在剩餘甚多時頂到近總時限。
    timeout = int(min(GENERATION_TIMEOUT_CAP_S, max(1, remaining_s)))
    runlog.add("docker exec 生成開始（本輪時限 %ds，IndexTTS2 單次載入）" % timeout)
    code, out, err = run_cmd(["docker", "exec", CONTAINER_INDEXTTS,
                              "python", script_c, items_c], timeout)
    if code == 124:
        runlog.add("生成子程序逾時（%ds），本輪判敗" % timeout)
    elif code != 0:
        runlog.add("runner 退出碼 %d；stderr 摘記：%s" % (code, (err or out).strip()[:400]))
    for line in out.splitlines():
        if line.startswith("ITEM_FAIL"):
            runlog.add("容器內單掷失敗：%s" % line[:400])
    produced = collect_outputs(job_id, runlog)
    remove_runner_files(job_id)
    runlog.add("本輪產出搬入任務目錄共 %d 檔" % len(produced))
    return code == 0, produced

def collect_outputs(job_id, runlog):
    """把容器產出（宿主機鏡像 .butler_out/<job_id>/）搬進任務輸出目錄。"""
    src_dir = os.path.join(HOST_OUT_DIR, job_id)
    moved = []
    if not os.path.isdir(src_dir):
        return moved
    for name in sorted(os.listdir(src_dir)):
        if not name.endswith(".wav") or not _is_bare_filename(name):
            continue
        try:
            shutil.move(os.path.join(src_dir, name),
                        os.path.join(job_dir(job_id), name))
            moved.append(name)
        except (OSError, shutil.Error) as exc:
            runlog.add("搬移產出失敗 %s：%s" % (name, exc))
    return moved

def remove_runner_files(job_id):
    """清掉本管家自己寫進 indextts 目錄的臨時 runner 腳本與清單。"""
    for suffix in (".py", ".json"):
        path = os.path.join(INDEXTTS_DIR, "butler_%s%s" % (job_id, suffix))
        try:
            if os.path.isfile(path):
                os.remove(path)
        except OSError:
            pass

# ------------------------------------------------------------------ CosyVoice 生成（v1.1：宿主機 HTTP 直打服務口）
def _multipart_body(fields, file_field, filename, file_bytes):
    """組 multipart/form-data 封包（僅標準庫）：文字欄位＋一個檔案欄位。
    回傳 (body_bytes, content_type)。"""
    boundary = "butler-" + uuid.uuid4().hex
    chunks = []
    for name, value in fields:
        chunks.append(("--%s\r\nContent-Disposition: form-data; name=\"%s\"\r\n\r\n"
                       % (boundary, name)).encode("utf-8"))
        chunks.append(str(value).encode("utf-8"))
        chunks.append(b"\r\n")
    chunks.append(("--%s\r\nContent-Disposition: form-data; name=\"%s\"; "
                   "filename=\"%s\"\r\nContent-Type: audio/wav\r\n\r\n"
                   % (boundary, file_field, filename)).encode("utf-8"))
    chunks.append(file_bytes)
    chunks.append(b"\r\n")
    chunks.append(("--%s--\r\n" % boundary).encode("utf-8"))
    return b"".join(chunks), "multipart/form-data; boundary=%s" % boundary

def _cos_tts_once(spec, ref_bytes, text, timeout_s):
    """單掷呼叫 cosyvoice /api/tts（mode=instruct，經認定配方實證的欄位組；
    回應本體即 wav 位元組）。回傳 (是否成功, wav 位元組或 None, 摘記)。"""
    fields = [("text", text), ("mode", "instruct"),
              ("instruct_text", spec["instruct_text"]),
              ("speed", spec["speed"])]
    body, content_type = _multipart_body(fields, "prompt_wav",
                                         spec["ref"], ref_bytes)
    req = urllib.request.Request(COSYVOICE_API + "/api/tts", data=body,
                                 headers={"Content-Type": content_type},
                                 method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            data = resp.read()
            status = resp.status
    except urllib.error.HTTPError as exc:
        try:
            detail = exc.read()[:200]
        except Exception:
            detail = b""
        return False, None, "HTTP %s：%s" % (exc.code, detail[:200])
    except Exception as exc:
        return False, None, "請求失敗：%r" % (exc,)
    if status != 200:
        return False, None, "HTTP %s" % status
    if len(data) < 2000 or not data.startswith(b"RIFF"):
        return False, None, "回應非 wav（%d 位元組，頭 %r）" % (len(data), data[:16])
    return True, data, "HTTP 200，%d 位元組" % len(data)

def run_generation_cosyvoice(job_id, spec, plan, runlog, remaining_s):
    """cos 版一輪生成：逐掷 POST /api/tts，成品位元組直落任務目錄。
    與 run_generation 同契約：回傳 (本輪是否全成, 產出檔名清單)。
    舊實證：同輸入曾出現位元級重複出件——逐檔 md5 記入 run_log，重複者
    明標「實得獨立件數」以 md5 為準（results 另有 file_md5／distinct_outputs）。"""
    started = time.time()
    try:
        with open(spec["ref_path"], "rb") as fh:
            ref_bytes = fh.read()
    except OSError as exc:
        runlog.add("cos 參考聲讀取失敗（%s）：%s" % (spec["ref_path"], exc))
        return False, []
    runlog.add("cos 生成開始：參考聲 %s（%s，%d 位元組）、speed %s、共 %d 掷項"
               % (spec["ref"], spec["ref_path"], len(ref_bytes),
                  spec["speed"], len(plan)))
    produced, seen_md5, all_ok = [], {}, True
    for seg_id, throw_no, text in plan:
        name = "%s_t%d.wav" % (seg_id, throw_no)
        budget = remaining_s - (time.time() - started)
        if budget <= 0:
            all_ok = False
            runlog.add("cos 單掷未發：本輪時間預算已盡 %s" % name)
            continue
        ok, data, note = _cos_tts_once(spec, ref_bytes, text,
                                       int(min(COS_ITEM_TIMEOUT_CAP_S,
                                               max(1, budget))))
        if not ok:
            all_ok = False
            runlog.add("cos 單掷失敗 %s：%s" % (name, note))
            continue
        digest = hashlib.md5(data).hexdigest()
        try:
            with open(os.path.join(job_dir(job_id), name), "wb") as fh:
                fh.write(data)
        except OSError as exc:
            all_ok = False
            runlog.add("cos 產出落檔失敗 %s：%s" % (name, exc))
            continue
        if digest in seen_md5:
            runlog.add("cos 產出 %s：%s；md5 %s 與 %s 位元級相同（重複出件，"
                       "實得獨立件數以 md5 計）"
                       % (name, note, digest, seen_md5[digest]))
        else:
            seen_md5[digest] = name
            runlog.add("cos 產出 %s：%s；md5 %s" % (name, note, digest))
        produced.append(name)
    runlog.add("cos 本輪產出共 %d 檔（獨立 md5 %d 個）"
               % (len(produced), len(seen_md5)))
    return all_ok, produced

# ------------------------------------------------------------------ 量測（§6：標準庫 wave/array 逐檔）
def _dbfs(value, full_scale):
    """振幅轉 dBFS；零或無效值以 -120.0 作為記錄下限。"""
    if not value or full_scale <= 0:
        return -120.0
    return round(20.0 * math.log10(value / full_scale), 2)

def _mono_samples(params, raw):
    """解出單聲道振幅序列與滿刻度值；只支援 8/16/32 位元，否則 (None, None)。"""
    width, channels = params.sampwidth, params.nchannels
    if width == 1:
        arr, full = array.array("B", raw), 128.0
    elif width == 2:
        arr, full = array.array("h", raw), 32768.0
    elif width == 4:
        arr, full = array.array("i", raw), float(1 << 31)
    else:
        return None, None
    count = params.nframes
    if channels == 1:
        if width == 1:
            mono = [float(v) - 128.0 for v in arr[:count]]
        else:
            mono = [float(v) for v in arr[:count]]
    else:
        lanes = [arr[c::channels] for c in range(channels)]
        if width == 1:
            mono = [sum(vals) / channels - 128.0 for vals in zip(*lanes)]
        else:
            mono = [sum(vals) / channels for vals in zip(*lanes)]
    return mono, full

def _silence_flags(mono, sample_rate, full_scale):
    """10ms 窗逐窗算 RMS dBFS；回傳 (各窗是否靜默, 每窗樣本數)。"""
    window = max(1, int(round(sample_rate * WINDOW_SECONDS)))
    flags = []
    for start in range(0, len(mono), window):
        chunk = mono[start:start + window]
        acc = sum(x * x for x in chunk)
        rms = math.sqrt(acc / len(chunk)) if chunk else 0.0
        flags.append(_dbfs(rms, full_scale) < SILENCE_DBFS)
    return flags, window

def measure_wav(path, text):
    """§6 量測單檔：duration、取樣率、位元組數、RMS 與 peak（dBFS）、
    首尾靜默、最長內部靜默（-45 dBFS、10ms 窗）、字數與字速。"""
    result = {"file": os.path.basename(path)}
    try:
        with wave.open(path, "rb") as wf:
            params = wf.getparams()
            raw = wf.readframes(params.nframes)
    except (wave.Error, OSError, EOFError) as exc:
        result["error"] = "wav 開啟失敗：%s" % exc
        return result
    try:
        mono, full = _mono_samples(params, raw)
    except (ValueError, OverflowError) as exc:
        result["error"] = "wav 樣本解析失敗：%s" % exc
        return result
    if mono is None:
        result["error"] = "不支援的取樣寬度（%d 位元組）" % params.sampwidth
        return result
    rate = params.framerate or 1
    duration = params.nframes / float(rate)
    result["duration_s"] = round(duration, 3)
    result["sample_rate"] = params.framerate
    result["channels"] = params.nchannels
    result["bits"] = params.sampwidth * 8
    result["bytes"] = os.path.getsize(path)
    count = len(mono)
    if count:
        rms = math.sqrt(sum(x * x for x in mono) / count)
        peak = max(abs(x) for x in mono)
    else:
        rms = peak = 0.0
    result["rms_dbfs"] = _dbfs(rms, full)
    result["peak_dbfs"] = _dbfs(peak, full)
    flags, window = _silence_flags(mono, rate, full)
    lead = 0
    while lead < len(flags) and flags[lead]:
        lead += 1
    trail = 0
    while trail < len(flags) and flags[len(flags) - trail - 1]:
        trail += 1
    longest = streak = 0
    for idx in range(lead, len(flags) - trail):
        if flags[idx]:
            streak += 1
            longest = max(longest, streak)
        else:
            streak = 0
    window_s = window / float(rate)
    result["leading_silence_s"] = round(lead * window_s, 3)
    result["trailing_silence_s"] = round(trail * window_s, 3)
    result["longest_internal_silence_s"] = round(longest * window_s, 3)
    chars = sum(1 for ch in text if not ch.isspace())
    result["char_count"] = chars
    result["chars_per_second"] = round(chars / duration, 3) if duration > 0 else None
    return result

# ------------------------------------------------------------------ 任務落盤（results.json／run_log.txt）
def ensure_job_dir(job_id):
    os.makedirs(job_dir(job_id), exist_ok=True)

class RunLog:
    """任務執行日誌：邊跑邊收集，最終寫 <job_id>/run_log.txt。"""

    def __init__(self, job_id):
        self.job_id = job_id
        self.lines = ["[%s] job %s 開始執行"
                      % (time.strftime("%Y-%m-%d %H:%M:%S"), job_id)]

    def add(self, message):
        self.lines.append("[%s] %s" % (time.strftime("%H:%M:%S"), message))

    def save(self):
        # Pi 盲審修復①（2026-12-01）：改原子寫（先 .tmp 再 os.replace），
        # 與 write_results_json 既有紀律對齊，防進程中途被殺留下截斷日誌。
        ensure_job_dir(self.job_id)
        path = os.path.join(job_dir(self.job_id), "run_log.txt")
        tmp = path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as fh:
                fh.write("\n".join(self.lines) + "\n")
            os.replace(tmp, path)
        except OSError:
            log("job=%s run_log.txt 寫入失敗" % self.job_id)

def write_results_json(job_id, payload):
    """results.json 原子寫入（先 .tmp 再 os.replace）。回傳是否寫成
    （v1.4.1 審計 F1 修訂：原設計吞 OSError 不回報，呼叫方無從知曉；
    既有呼叫方不取回傳值，行為不變）。"""
    ensure_job_dir(job_id)
    path = os.path.join(job_dir(job_id), "results.json")
    tmp = path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
        return True
    except OSError as exc:
        log("job=%s results.json 寫入失敗：%s" % (job_id, exc))
        return False

# ------------------------------------------------------------------ 耳判 outbox（v1.4.1）
EARCHECK_AUDIO_EXTS = (".wav", ".mp3")   # 鏡像的音檔出件副檔名（組裝單即 full.wav／full.mp3）

def earcheck_mirror(job_id, payload, runlog):
    """v1.4.1 耳判 outbox：done 單（generation 與 assemble 皆然）出件鏡像。
    鏡像內容＝job 目錄內全部音檔出件（*.wav／*.mp3；組裝單即 full.wav／
    full.mp3）＋ assemble_manifest.json（如有）＋最終版 results.json，逐份複製
    到耳判目錄 EARCHECK_DIR/<job_id>/（根目錄預設 WORK_ROOT/earcheck，環境
    變量 BUTLER_EARCHECK_DIR 可覆蓋）。
    執行序：先複製音檔與 manifest → 把含 earcheck 欄（ok／dir／files；失敗
    另含 error 摘要）的最終版 results.json 落盤 job 目錄 → 把同一份複製進耳判
    目錄；該份複製失敗則補記 error、自 files 剔除並重寫最終版，使 job 目錄
    最終版與 earcheck 欄始終如實。
    回傳 earcheck 欄 dict。全程只做複製與寫檔（僅標準庫）；任何失敗只記錄
    於該欄與 run_log 一行，不外溢、不改 job 狀態、不動既有產出。"""
    info = {"ok": False, "dir": "", "files": []}
    problems = []
    mirrored = []
    # 審計 F2/F3 修訂：job_id 先驗型別與裸名，合格才構造 dir 並落盤；
    # 不合格直接記失敗返回——不寫 results.json、不建任何目錄（原 except
    # 分支以未驗證 job_id 回寫 results.json，可寫出 WORK_ROOT 之外）。
    if not isinstance(job_id, str) or not _is_bare_filename(job_id):
        info["error"] = "job id 非裸名，拒絕鏡像：%r" % (job_id,)
        payload["earcheck"] = info
        runlog.add("耳判 outbox 鏡像未全成：%s（job 狀態與既有產出不受影響）"
                   % info["error"])
        return info
    info["dir"] = os.path.join(EARCHECK_DIR, job_id)
    try:
        if os.path.basename(info["dir"]) != job_id:
            raise OSError("job id 非裸名，拒絕鏡像：%r" % job_id)
        src_dir = job_dir(job_id)
        if not os.path.isdir(src_dir):
            raise OSError("job 目錄不存在：%s" % src_dir)
        os.makedirs(info["dir"], exist_ok=True)
        for name in sorted(os.listdir(src_dir)):
            if not name.endswith(EARCHECK_AUDIO_EXTS) \
                    and name != "assemble_manifest.json":
                continue
            if not _is_bare_filename(name):
                continue
            try:
                shutil.copy2(os.path.join(src_dir, name),
                             os.path.join(info["dir"], name))
                mirrored.append(name)
            except OSError as exc:
                problems.append("複製 %s 失敗：%s" % (name, exc))
        info["files"] = mirrored + ["results.json"]
        info["ok"] = not problems   # 音檔全成先記 ok；results.json 複製若敗於下方改記
        if problems:
            info["error"] = "；".join(problems)[:400]
        payload["earcheck"] = info
        # 審計 F1 修訂：首寫成敗須可見——寫失敗即視同 results.json 未入鏡，
        # 不複製 job 目錄裡可能過時的舊版（如 status=running 進度版）。
        if not write_results_json(job_id, payload):
            problems.append("results.json 首寫失敗，未複製入耳判目錄")
            info["ok"] = False
            info["files"] = list(mirrored)
            info["error"] = "；".join(problems)[:400]
            write_results_json(job_id, payload)   # 補記失敗後重寫最終版（成敗不論）
        else:
            try:
                shutil.copy2(os.path.join(src_dir, "results.json"),
                             os.path.join(info["dir"], "results.json"))
            except OSError as exc:
                problems.append("複製 results.json 失敗：%s" % exc)
                info["ok"] = False
                info["files"] = [n for n in info["files"] if n != "results.json"]
                info["error"] = "；".join(problems)[:400]
                write_results_json(job_id, payload)   # 補記失敗後重寫最終版
    except Exception as exc:   # 鏡像異常不得外溢改 job 狀態（v1.4.1 紀律），僅記錄
        info["ok"] = False
        # 審計 F4 修訂：files 按耳判目錄實況重算，已落盤者如實申報
        landed = list(mirrored)
        try:
            if os.path.isfile(os.path.join(info["dir"], "results.json")):
                landed.append("results.json")
        except Exception:
            pass
        info["files"] = landed
        info["error"] = "；".join(
            problems + ["耳判鏡像未完成：%r" % (exc,)])[:400]
        payload["earcheck"] = info
        try:
            write_results_json(job_id, payload)
        except Exception:
            pass
    if info["ok"]:
        runlog.add("耳判 outbox 鏡像完成：%s（%d 檔）"
                   % (info["dir"], len(info["files"])))
    else:
        runlog.add("耳判 outbox 鏡像未全成：%s（job 狀態與既有產出不受影響）"
                   % (info.get("error") or "未知原因"))
    return info

# ------------------------------------------------------------------ 三級自查漏斗常量（§7）
import difflib

RETRY_THROWS_CAP = 6          # §7 補掷上限（另計，見 §5「上限另計」）
BASE_CPS = 4.0                # 段級對照字速（字/秒）
SEG_CPS_TOLERANCE = 0.25       # 段級閘：4.0±0.25
PHRASE_CPS_TOLERANCE = 0.12    # 短語級閘：±12%
TRUNCATION_MIN_RATIO = 0.55    # 語音時長低於換算期望 55% 判異常截斷
PHRASE_GAP_MIN = 0.10          # 短語切分用靜默下限（秒）
PHRASE_GAP_FLOOR = 0.05        # 內部靜默段收集下限（秒）
BOUNDARY_PUNCT = "。！？；，、：!?;,\n"
ALIGN_HARD_COVERAGE_MIN = 0.5  # v1.3 甲裁：②僅在 ASR 回讀覆蓋台本不足此比
                               # 例時以「整段缺失／截斷類硬傷」排除
PHRASE_SPLIT_RE = re.compile(r"[，,。！？；!?;\n、]")
HANZI_RE = re.compile(r"[\u3400-\u9fffA-Za-z0-9]")


class EngineNotWiredError(RuntimeError):
    """保留供未來未接線引擎使用：被點名時明確回「未接線」，不得假裝執行。"""


def count_hanzi(text):
    """字數（漢字＋字母＋數字，不含空白與標點）。"""
    return sum(1 for ch in text if HANZI_RE.match(ch))


def normalize_for_align(text):
    """② 對齊用正規化：僅保留漢字／字母／數字，ASCII 轉小寫。"""
    return "".join(HANZI_RE.findall(text.lower()))

# ------------------------------------------------------------------ 靜默段細查與短語切分（§7 ①③）
def _read_wav_mono(path):
    """回讀單檔解出單聲道振幅；失敗回 None。"""
    try:
        with wave.open(path, "rb") as wf:
            params = wf.getparams()
            raw = wf.readframes(params.nframes)
        mono, full = _mono_samples(params, raw)
    except (wave.Error, OSError, EOFError, ValueError, OverflowError):
        return None
    return (params, mono, full) if mono is not None else None


def internal_gap_details(path):
    """內部靜默段（≥0.05s，−45dBFS，10ms 窗）位置表 [(start_s, end_s), ...]；
    ≥0.15s 者由自查①按句界判準過濾，≥0.10s 者供③短語切分。"""
    got = _read_wav_mono(path)
    if got is None:
        return []
    params, mono, full = got
    rate = params.framerate or 1
    flags, window = _silence_flags(mono, rate, full)
    lead = trail = 0
    while lead < len(flags) and flags[lead]:
        lead += 1
    while trail < len(flags) and flags[len(flags) - trail - 1]:
        trail += 1
    gaps, i = [], lead
    while i < len(flags) - trail:
        if flags[i]:
            j = i
            while j < len(flags) - trail and flags[j]:
                j += 1
            if (j - i) * window / float(rate) >= PHRASE_GAP_FLOOR:
                gaps.append((round(i * window / float(rate), 3),
                            round(j * window / float(rate), 3)))
            i = j
        else:
            i += 1
    return gaps


def _near_sentence_boundary(text, frac):
    """判準：靜默中點按比例映射回台本位置，是否緊鄰句界標點。"""
    if not text:
        return False
    pos = frac * len(text)
    tol = max(6, len(text) // 12)
    return any(ch in BOUNDARY_PUNCT and abs(idx - pos) <= tol
               for idx, ch in enumerate(text))


def phrase_audio_chunks(gaps, leading, trailing, duration, min_gap=PHRASE_GAP_MIN):
    """以內部靜默把語音段切成短語塊 [(start, end), ...]。"""
    speech_start, speech_end = leading, max(leading, duration - trailing)
    if speech_end - speech_start <= PHRASE_GAP_MIN:
        return []
    cuts = [(s, e) for (s, e) in gaps
            if e - s >= min_gap and s >= speech_start and e <= speech_end]
    chunks, prev = [], speech_start
    for start, end in cuts:
        if start - prev > 1e-6:
            chunks.append((prev, start))
        prev = end
    if speech_end - prev > 1e-6:
        chunks.append((prev, speech_end))
    return chunks

# ------------------------------------------------------------------ 三級漏斗（§7 ①②③）
def hard_defect_reason(entry, text, df):
    """① 硬缺陷（排除）：wav 無法解析、異常截斷（整字缺失由②多掷互校認定）。
    非句界靜默斷口自 2026-12-02 定版改判存疑（見 gap_doubt_reason），不排除。"""
    meas = entry["meas"]
    if meas.get("error"):
        return "①硬缺陷：wav 無法解析（%s）" % meas["error"]
    hanzi = count_hanzi(text)
    duration = meas.get("duration_s") or 0.0
    speech = max(0.0, duration - (meas.get("leading_silence_s") or 0.0)
                 - (meas.get("trailing_silence_s") or 0.0))
    expected = hanzi * df / BASE_CPS
    if hanzi and expected > 0 and speech < expected * TRUNCATION_MIN_RATIO:
        return ("①硬缺陷：異常截斷（語音 %.2fs 對 %d 字明顯過短，換算期望 ≥%.2fs）"
                % (speech, hanzi, expected * TRUNCATION_MIN_RATIO))
    return None


def gap_doubt_reason(entry, text):
    """① 存疑：非句界處 ≥0.15s 靜默段（2026-12-02 定版改判）。
    本引擎輸出本身停頓密（詞組間呼吸每檔十餘處，首測 18 檔實證），波形
    位置不足以斷定字內斷口——標出第一處位置送人工耳判，不自動排除。"""
    meas = entry["meas"]
    duration = meas.get("duration_s") or 0.0
    if meas.get("error") or duration <= 0:
        return None
    for start, end in entry["gaps"]:
        if end - start + 1e-9 >= MIN_INTERNAL_SILENCE:
            if not _near_sentence_boundary(text, (start + end) / 2.0 / duration):
                return ("①存疑：非句界處 %.2f–%.2fs 有 ≥0.15s 靜默段，"
                        "送耳判（引擎停頓密，不自動排除）" % (start, end))
    return None


def fluency_defect(entry, text, df):
    """③ 流暢度兩道閘：段級 4.0±0.25 字/秒（df 換算）、短語級 ±12%。"""
    meas = entry["meas"]
    duration = meas.get("duration_s") or 0.0
    leading = meas.get("leading_silence_s") or 0.0
    trailing = meas.get("trailing_silence_s") or 0.0
    hanzi = count_hanzi(text)
    speech = duration - leading - trailing
    if hanzi <= 0 or speech <= 0.05:
        return None
    seg_cps = hanzi / speech
    norm = seg_cps * df
    if not (BASE_CPS - SEG_CPS_TOLERANCE <= norm <= BASE_CPS + SEG_CPS_TOLERANCE):
        return "③流暢度降級：段級字速出帶（df 換算 %.2f 字/秒，閘 4.0±0.25）" % norm
    phrases = [p for p in PHRASE_SPLIT_RE.split(text) if count_hanzi(p) > 0]
    chunks = phrase_audio_chunks(entry["gaps"], leading, trailing, duration)
    if len(phrases) >= 2 and len(chunks) == len(phrases):
        for phrase, (start, end) in zip(phrases, chunks):
            span = end - start
            if span <= 0.05:
                continue
            phrase_cps = count_hanzi(phrase) / span
            if abs(phrase_cps - seg_cps) / seg_cps > PHRASE_CPS_TOLERANCE:
                return ("③流暢度降級：短語級字速出帶（%.2f 字/秒，超出段級 ±12%%）"
                        % phrase_cps)
    return None


def align_missing_pieces(script_norm, asr_norm):
    """② 逐字比對：回讀相對台本缺失／被替換的連續字片。"""
    if not script_norm or asr_norm is None:
        return []
    matcher = difflib.SequenceMatcher(None, script_norm, asr_norm, autojunk=False)
    return [script_norm[i1:i2]
            for tag, i1, i2, _j1, _j2 in matcher.get_opcodes()
            if tag in ("delete", "replace") and i2 > i1]


def cross_check_piece(piece, own_file, transcripts):
    """多掷互校：他掷回讀有此片 → ASR 不可靠（存疑）；全缺且互校對象存在 → 真缺。"""
    others = [t for fname, t in transcripts.items() if fname != own_file and t]
    if not others:
        return "doubt"                       # 無互校對象，不單憑 ASR 定罪
    if any(piece in t for t in others):
        return "doubt"
    return "real"


NUMERAL_CHARS = set("一二三四五六七八九十百千萬億零兩")


def _soft_piece(piece):
    """② 軟差異（2026-12-02 定版改存疑）：單字差異，或整片皆數字詞。
    ASR 對數字寫法（十→10、一千→1000）與單字的偏差是系統性的——首測
    18 檔九掷同錯，多掷互校會把系統偏差誤坐實成真缺，故此類一律存疑
    送判，不單憑 ASR 排除；多字普通詞仍走互校，真缺才排除。"""
    return len(piece) == 1 or all(ch in NUMERAL_CHARS for ch in piece)


_ASR_ENV_CACHE = "unset"


def _asr_env(runlog):
    """審計修復 B2（2026-12-01）：asr.py 的 Key 只從環境變量 DASHSCOPE_API_KEY 讀，
    Key 本體在 asr.py 同目錄的 asr.env（自行保管）。此處讀出後注入子程序環境，
    Key 值不落任何日誌。讀不到回 None（呼叫端一律標存疑）。結果快取，失敗只記一次。"""
    global _ASR_ENV_CACHE
    if _ASR_ENV_CACHE != "unset":
        return _ASR_ENV_CACHE
    if os.environ.get("DASHSCOPE_API_KEY", "").strip():
        _ASR_ENV_CACHE = None  # 現行環境已有，沿用繼承環境即可（run_cmd env=None）
        return _ASR_ENV_CACHE
    env_path = os.path.join(os.path.dirname(ASR_SCRIPT), "asr.env")
    try:
        for line in open(env_path, encoding="utf-8"):
            line = line.strip()
            if line.startswith("DASHSCOPE_API_KEY="):
                value = line.split("=", 1)[1].strip().strip('"').strip("'")
                if value:
                    env = dict(os.environ)
                    env["DASHSCOPE_API_KEY"] = value
                    _ASR_ENV_CACHE = env
                    return env
    except OSError:
        pass
    runlog.add("② ASR Key 未能從 asr.env 注入，文本對齊一律標存疑送判")
    _ASR_ENV_CACHE = None
    return None


def asr_transcribe(path, runlog, timeout=ASR_TIMEOUT_S):
    """② 以宿主機既有 asr.py（百煉 qwen3-asr-flash）回讀；
    asr.py 輸出單行 JSON，取其 transcript 欄（審計修復 B2：舊寫法把整行
    JSON 當轉寫文本，對齊全錯）。不可用回 None（其後一律標存疑）。
    timeout 由呼叫端按任務剩餘時間收縮（Pi 盲審修復⑤）。"""
    if not os.path.isfile(ASR_SCRIPT):
        return None
    env = _asr_env(runlog)
    if env is None and not os.environ.get("DASHSCOPE_API_KEY", "").strip():
        return None
    code, out, _err = run_cmd(["python3", ASR_SCRIPT, path],
                              max(1, int(timeout)), env=env)
    if code != 0:
        runlog.add("② %s：ASR 回讀退出碼 %d" % (os.path.basename(path), code))
        return None
    try:
        obj = json.loads(out.strip().splitlines()[-1])
    except (ValueError, IndexError):
        runlog.add("② %s：ASR 輸出非 JSON，標存疑" % os.path.basename(path))
        return None
    if not isinstance(obj, dict) or obj.get("error"):
        runlog.add("② %s：ASR 回讀報錯，標存疑" % os.path.basename(path))
        return None
    text = obj.get("transcript")
    return text if isinstance(text, str) and text.strip() else None


def classify_segment(seg):
    """§7 三級漏斗（單段）：① 硬缺陷 → ② 文本對齊 → ③ 流暢度。
    排除者留檔註明原因；存疑者標「存疑」送判，不排除。
    2026-12-02 定版校準：非句界靜默斷口改判①存疑（附位置送耳判）。
    2026-12-02 甲裁（v1.3）：②文字對齊差異全面降存疑送耳判——ASR 對
    稀有詞／同音字／數字有一致性錯寫，多掷互校會把 ASR 的錯坐實成
    模型的錯（第 3 輪 seg03「正十一」、seg05「濠三百」各 9 掷全滅
    為證）；②排除權只保留整段缺失／截斷類硬傷（ASR 回讀覆蓋台本
    不足 ALIGN_HARD_COVERAGE_MIN）。"""
    verdicts = {}
    transcripts = seg["transcripts"]
    for entry in seg["entries"]:
        name = entry["file"]
        reason = hard_defect_reason(entry, seg["text"], seg["df"])
        if reason:
            verdicts[name] = {"level": "①", "kind": "excluded", "reason": reason}
            continue
        gap_note = gap_doubt_reason(entry, seg["text"])
        norm = transcripts.get(name)
        if norm is None:
            note = "②存疑：ASR 回讀不可用，不單憑缺據定罪，送判"
            if gap_note:
                note = gap_note + "；" + note
            verdicts[name] = {"level": "②", "kind": "doubt", "reason": note}
            continue
        pieces = align_missing_pieces(seg["script_norm"], norm)
        if pieces:
            # v1.3 甲裁：片級文字差異一律存疑；僅當 ASR 回讀覆蓋台本
            # 不足半數（整段缺失／截斷類硬傷）才保留②排除。
            missing_chars = sum(len(p) for p in pieces)
            coverage = 1.0 - missing_chars / max(1, len(seg["script_norm"]))
            if coverage < ALIGN_HARD_COVERAGE_MIN:
                verdicts[name] = {
                    "level": "②", "kind": "excluded",
                    "reason": "整段缺失／截斷類硬傷：ASR 回讀僅覆蓋約 %d%% "
                              "台本（缺失片：%s），判排除"
                              % (round(coverage * 100),
                                 "、".join(pieces[:4]))}
            else:
                note = ("②存疑：ASR 文字對齊差異（依甲裁：文字差異一律"
                        "存疑送耳判，②僅排除整段缺失／截斷類硬傷）："
                        + "、".join(pieces))
                if gap_note:
                    note = gap_note + "；" + note
                verdicts[name] = {"level": "②", "kind": "doubt", "reason": note}
            continue
        if gap_note:
            verdicts[name] = {"level": "①", "kind": "doubt", "reason": gap_note}
            continue
        reason = fluency_defect(entry, seg["text"], seg["df"])
        if reason:
            verdicts[name] = {"level": "③", "kind": "excluded", "reason": reason}
        else:
            verdicts[name] = {"level": "-", "kind": "pass", "reason": "三級自查通過（①②③）"}
    return verdicts

# ------------------------------------------------------------------ 報告彙編
def _kinds(seg):
    return [v["kind"] for v in seg["verdicts"].values()]


def _segment_summary(seg_state, seg_order):
    pass_ids, doubt_ids, fail_ids = [], [], []
    for sid in seg_order:
        kinds = _kinds(seg_state[sid])
        if "pass" in kinds:
            pass_ids.append(sid)
        elif "doubt" in kinds:
            doubt_ids.append(sid)
        else:
            fail_ids.append(sid)
    return pass_ids, doubt_ids, fail_ids


def build_results_payload(job, spec, seg_state, status, error, started):
    """results.json 內容：逐段掷數、過關／存疑／排除（含原因，不刪檔）、量測與 ASR。"""
    segments_out = {}
    for sid, seg in seg_state.items():
        verdicts = seg["verdicts"]
        pass_files = [f for f, v in verdicts.items() if v["kind"] == "pass"]
        doubt_files = [{"file": f, "note": v["reason"]}
                       for f, v in verdicts.items() if v["kind"] == "doubt"]
        excluded = [{"file": f, "level": v["level"], "reason": v["reason"]}
                    for f, v in verdicts.items() if v["kind"] == "excluded"]
        md5_by_file = {e["file"]: e["md5"] for e in seg["entries"]
                       if e.get("md5")}
        segments_out[sid] = {
            "text": seg["text"],
            "throws_total": seg["next_throw"],
            "pass_files": pass_files,
            "best_file": pass_files[0] if pass_files else None,
            "doubt_files": doubt_files,
            "excluded_files": excluded,
            "judgment_files": pass_files + [d["file"] for d in doubt_files],
            "measurements": {e["file"]: e["meas"] for e in seg["entries"]},
            "file_md5": md5_by_file,
            "distinct_outputs": len(set(md5_by_file.values())),
            "asr_transcripts": seg["asr_raw"],
        }
    pass_ids, doubt_ids, fail_ids = _segment_summary(
        seg_state, [seg["id"] for seg in spec["segments"]])
    payload = {
        "job_id": job.job_id, "status": status, "created_at": job.created_at,
        "engine": spec["engine"], "ref": spec["ref"],
        "duration_factor": spec["duration_factor"],
        "throws_requested": spec["throws"], "retry_throws_cap": RETRY_THROWS_CAP,
        "runtime_s": round(time.time() - started, 1),
        "summary": {"pass_segments": pass_ids, "doubt_only_segments": doubt_ids,
                    "no_candidate_segments": fail_ids},
        "segments": segments_out,
    }
    if spec["engine"] == ENGINE_COSYVOICE:
        # cos 單出處欄：認定指令與參考原文隨件留檔；duration_factor 為漏斗
        # 等值（1/speed），真值另見 speed 欄。
        payload["speed"] = spec.get("speed")
        payload["instruct_text"] = spec.get("instruct_text")
        payload["prompt_text"] = spec.get("prompt_text")
    if spec.get("sampling"):
        # v1.2：Index 採樣覆寫隨件留檔；未覆寫時不加欄（＝模型內部默認）。
        payload["sampling"] = spec["sampling"]
    if error:
        payload["error"] = error
    return payload

# ------------------------------------------------------------------ 單任務執行編排（§6／§7）
def _plan_round(seg_state, seg_order, count):
    """本輪掷項計畫 [(seg_id, 掷號, text), ...]；掷號逐段遞增不重號。"""
    plan = []
    for sid in seg_order:
        seg = seg_state[sid]
        for _ in range(count):
            seg["next_throw"] += 1
            plan.append((sid, seg["next_throw"], seg["text"]))
    return plan


class _AbsorbTimeout(Exception):
    """吸收階段逾總時限（審計修復 F2）。"""


def _absorb_produced(job_id, seg_state, produced, runlog, deadline=None):
    """量測＋ASR 回讀每個新產出檔，併入段狀態。
    審計修復 F2（2026-12-01）：量測逐檔前檢查總時限，逾時即停（產出留檔），
    不讓吸收階段在 3600s 之外無限延伸。
    Pi 盲審修復④⑤（2026-12-01）：量測串行在前（本地 CPU、快）；ASR 回讀
    改並發（HTTP、IO 密集），逐檔時限按任務剩餘時間收縮——因總時限被迫
    中止回讀的檔標存疑送判，不判整單失敗。"""
    pending = []
    for name in produced:
        if deadline is not None and time.time() >= deadline:
            raise _AbsorbTimeout(name)
        stem = name[:-4] if name.endswith(".wav") else name
        if "_t" not in stem:
            runlog.add("產出檔名無法對應段，僅留檔不評：%s" % name)
            continue
        segid, tno = stem.rsplit("_t", 1)
        seg = seg_state.get(segid)
        if seg is None or not tno.isdigit():
            runlog.add("產出檔名無法對應段，僅留檔不評：%s" % name)
            continue
        path = os.path.join(job_dir(job_id), name)
        meas = measure_wav(path, seg["text"])
        digest = hashlib.md5()
        try:
            with open(path, "rb") as fh:
                for chunk in iter(lambda: fh.read(65536), b""):
                    digest.update(chunk)
            file_md5 = digest.hexdigest()
        except OSError:
            file_md5 = None
        seg["entries"].append({"file": name, "meas": meas, "md5": file_md5,
                               "gaps": internal_gap_details(path)})
        runlog.add("量測 %s：時長 %ss、取樣 %sHz、RMS %s dBFS、peak %s dBFS、字速 %s 字/秒"
                   % (name, meas.get("duration_s"), meas.get("sample_rate"),
                      meas.get("rms_dbfs"), meas.get("peak_dbfs"),
                      meas.get("chars_per_second")))
        pending.append(name)
    if not pending:
        return
    _asr_env(runlog)  # 先串行暖快取，避免並發首呼叫競態重讀 asr.env

    def _one(name):
        if deadline is not None:
            remaining = deadline - time.time()
            if remaining <= 0:
                return name, None   # 總時限已到：不發起回讀，標存疑（修復⑤）
            timeout = min(ASR_TIMEOUT_S, max(1, int(remaining)))
        else:
            timeout = ASR_TIMEOUT_S
        return name, asr_transcribe(os.path.join(job_dir(job_id), name),
                                    runlog, timeout)

    with ThreadPoolExecutor(max_workers=ASR_CONCURRENCY) as pool:
        results = list(pool.map(_one, pending))
    for name, transcript in results:
        segid = name[:-4].rsplit("_t", 1)[0]
        seg = seg_state[segid]
        seg["transcripts"][name] = normalize_for_align(transcript) if transcript else None
        seg["asr_raw"][name] = transcript
        if transcript is None:
            runlog.add("② %s：ASR 回讀不可用，標存疑送判" % name)


def execute_job(job):
    """§6＋§7 單任務主流程：輪換→GPU 驗→逐輪生成→三級自查→補掷→出件與報告。"""
    job_id, spec = job.job_id, job.spec
    runlog = RunLog(job_id)
    ensure_job_dir(job_id)
    started = time.time()
    deadline = started + JOB_TOTAL_TIMEOUT
    seg_state = {}
    for seg in spec["segments"]:
        seg_state[seg["id"]] = {
            "text": seg["text"], "df": spec["duration_factor"],
            "script_norm": normalize_for_align(seg["text"]),
            "next_throw": 0, "entries": [], "transcripts": {},
            "asr_raw": {}, "verdicts": {},
        }
    seg_order = [seg["id"] for seg in spec["segments"]]

    def finish(status, error=None):
        job.status, job.error = status, error
        payload = build_results_payload(job, spec, seg_state, status, error, started)
        if status == STATUS_DONE:
            # v1.4.1 耳判 outbox：done 單出件鏡像到耳判目錄；earcheck_mirror 自行
            # 落盤含 earcheck 欄的最終版 results.json（鏡像失敗不影響 job 狀態）。
            earcheck_mirror(job_id, payload, runlog)
        else:
            write_results_json(job_id, payload)
        runlog.save()
        log("job=%s 結束 status=%s%s" % (job_id, status,
                                         ("；原因：%s" % error) if error else ""))
        return status

    if not os.path.isfile(ASR_SCRIPT):
        runlog.add("② 提示：ASR 腳本不存在（%s），文本對齊一律標存疑送判" % ASR_SCRIPT)

    is_cos = spec["engine"] == ENGINE_COSYVOICE

    def _release(stopped_peer):
        """按引擎收尾釋放：cos 停 cosyvoice 並復位 indextts；反之亦然。"""
        if is_cos:
            release_gpu_cosyvoice(runlog, stopped_peer)
        else:
            release_gpu(runlog, stopped_peer)

    if is_cos:
        ready, stopped_peer, reason = rotate_gpu_to_cosyvoice(runlog)
    else:
        ready, stopped_peer, reason = rotate_gpu_to_indextts(runlog)
    if not ready:
        _release(stopped_peer)
        return finish(STATUS_FAILED, "租戶輪換未就緒：%s" % reason)
    gpu_ok, gpu_reason = verify_container_gpu(
        runlog, CONTAINER_COSYVOICE if is_cos else CONTAINER_INDEXTTS)
    if not gpu_ok:
        _release(stopped_peer)
        return finish(STATUS_FAILED, gpu_reason)
    if is_cos:
        health_ok, health_reason = wait_cosyvoice_health(runlog)
        if not health_ok:
            _release(stopped_peer)
            return finish(STATUS_FAILED, health_reason)
    record_host_power(runlog)

    timed_out, runner_error, retry_used = False, None, 0
    throws_this_round, round_no = spec["throws"], 0
    try:
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                timed_out = True
                runlog.add("單任務總時限 3600s 已到，逾時判失敗（§6）")
                break
            round_no += 1
            plan = _plan_round(seg_state, seg_order, throws_this_round)
            runlog.add("第 %d 輪生成：每段 %d 掷（補掷已用 %d/%d，一輪三次）"
                       % (round_no, throws_this_round, retry_used, RETRY_THROWS_CAP))
            if is_cos:
                ok, produced = run_generation_cosyvoice(
                    job_id, spec, plan, runlog, int(remaining))
            else:
                ok, produced = run_generation(job_id, spec, plan, runlog,
                                              int(remaining))
            if not produced:
                runner_error = "生成失敗：本輪無任何產出（摘記見 run_log.txt）"
                runlog.add(runner_error)
                break
            if not ok:
                runlog.add("本輪生成未全成但有產出，按產出繼續三級自查")
            try:
                _absorb_produced(job_id, seg_state, produced, runlog, deadline)
            except _AbsorbTimeout:
                timed_out = True
                runlog.add("量測/ASR 吸收階段逾 3600s 總時限，逾時判失敗（§6）；已產出檔留檔")
                break
            for sid in seg_order:
                seg_state[sid]["verdicts"] = classify_segment(seg_state[sid])
            pass_ids, doubt_ids, fail_ids = _segment_summary(seg_state, seg_order)
            runlog.add("第 %d 輪自查：過關 %d 段、僅存疑 %d 段、無候選 %d 段"
                       "（被排除檔留檔註原因，不刪）"
                       % (round_no, len(pass_ids), len(doubt_ids), len(fail_ids)))
            write_results_json(job_id, build_results_payload(
                job, spec, seg_state, STATUS_RUNNING, None, started))
            if not fail_ids:
                runlog.add("每段均有過關或存疑件，停止補掷；送耳判清單見 results.json")
                break
            if time.time() >= deadline:
                timed_out = True
                runlog.add("本輪完成後已逾 3600s 總時限，逾時判失敗（§6）")
                break
            if retry_used >= RETRY_THROWS_CAP:
                runlog.add("自查仍有無候選段，補掷已達上限 6 掷（§7），不再補掷")
                break
            throws_this_round = min(3, RETRY_THROWS_CAP - retry_used)
            retry_used += throws_this_round
            runlog.add("自查未全過：自動補掷新一輪，每段 %d 掷" % throws_this_round)
    finally:
        _release(stopped_peer)
        runlog.add("執行收尾：GPU 釋放與租戶復位完成（只動白名單兩容器，永不 prune）")

    if timed_out:
        return finish(STATUS_FAILED, "單任務生成總時限 3600s 逾時，判失敗（§6）")
    if runner_error:
        return finish(STATUS_FAILED, runner_error)
    pass_ids, doubt_ids, fail_ids = _segment_summary(seg_state, seg_order)
    if fail_ids:
        return finish(STATUS_FAILED,
                      "仍無過關件（§7）：段 %s 自查後仍無過關／存疑件（每段掷數 %d，"
                      "補掷上限 %d 已計）" % ("、".join(fail_ids), spec["throws"],
                                              RETRY_THROWS_CAP))
    runlog.add("出件自查完成：過關段 %s、僅存疑段 %s；judgment_files 送耳判"
               % (pass_ids or "無", doubt_ids or "無"))
    return finish(STATUS_DONE, None)

# ------------------------------------------------------------------ 組裝交付（v1.4，§12）
def run_assemble(job_id, spec, runlog):
    """§12 組裝執行：逐檔以 wave 讀參數驗全單一致 → 幀原樣拼接、段間插
    gap_s 秒靜音 → full.wav（宿主有 ffmpeg 才轉 full.mp3）＋
    assemble_manifest.json。機械活：不碰 GPU、不停起任何容器、不記功耗牆；
    零電平調整、零淡入淡出、零波形手術。
    回傳 (manifest, None) 或 (None, 失敗原因)；失敗不出半成品 full.wav。"""
    picks, gap_s = spec["picks"], spec["gap_s"]
    out_dir = job_dir(job_id)

    # 第一遍只讀參數：全單聲道／位寬／幀率一致性與總長上限先驗，全過才落成品
    entries, ref_key, total_frames = [], None, 0
    for index, pick in enumerate(picks):
        src = os.path.join(job_dir(pick["source_job"]), pick["file"])
        try:
            with wave.open(src, "rb") as wf:
                params = wf.getparams()
                nframes = wf.getnframes()
        except (wave.Error, OSError, EOFError) as exc:
            return None, ("picks[%d] wav 無法解析（%s/%s）：%s"
                          % (index, pick["source_job"], pick["file"], exc))
        key = (params.nchannels, params.sampwidth, params.framerate)
        if ref_key is None:
            ref_key = key
        elif key != ref_key:
            return None, ("picks[%d] 格式與首檔不一致（聲道／位寬／幀率 %s 對 %s），"
                          "整單判失敗、不出半成品" % (index, key, ref_key))
        entries.append({"pick": pick, "path": src, "nframes": nframes})
        total_frames += nframes
    channels, sampwidth, framerate = ref_key
    gap_frames = int(round(gap_s * framerate))
    total_frames += gap_frames * (len(entries) - 1)
    total_s = total_frames / float(framerate)
    if total_s > ASSEMBLE_TOTAL_MAX_S:
        return None, ("全本總長 %.1fs 超過上限 %ds（幀數計），整單判失敗"
                      % (total_s, ASSEMBLE_TOTAL_MAX_S))
    runlog.add("組裝參數驗畢：%d 段、%dHz／%d 聲道／%d 位元、段間靜音 %.2fs"
               "（%d 幀）、全本 %d 幀（%.2fs）"
               % (len(entries), framerate, channels, sampwidth * 8,
                  gap_s, gap_frames, total_frames, total_s))

    # 第二遍串流拼接：逐檔 readframes 幀原樣直寫，不經任何處理
    # Pi 盲審應改：8-bit WAV 為無符號 PCM、數字零是 0x80 而非 0x00，靜音
    # 字節須依位寬選（sampwidth == 1 用 0x80，其餘有符號 PCM 用 0x00），
    # 否則 8-bit 單每段間會插入 -128 脈衝
    silence = (b"\x80" if sampwidth == 1 else b"\x00") * (gap_frames * channels * sampwidth)
    full_wav = os.path.join(out_dir, "full.wav")
    seg_rows, offset = [], 0
    try:
        with wave.open(full_wav, "wb") as out:
            out.setnchannels(channels)
            out.setsampwidth(sampwidth)
            out.setframerate(framerate)
            frame_size = channels * sampwidth
            for index, entry in enumerate(entries):
                if index:
                    if gap_frames > 0:   # Pi 盲審可選：gap 為 0 時不寫空靜音
                        out.writeframesraw(silence)
                    offset += gap_frames
                start = offset
                # v1.4 審計 F1：逐段累計實際寫入幀數，offset／duration 一律
                # 以實際數計；實際數與第一遍檔頭宣稱幀數不符（來源檔截斷
                # 或檔頭不實）即拋 wave.Error 走下方寫入失敗路徑——刪
                # full.wav、整單 failed 並註明哪一段，不交清單不實的成品
                seg_frames = 0
                with wave.open(entry["path"], "rb") as wf:
                    while True:
                        chunk = wf.readframes(65536)
                        if not chunk:
                            break
                        out.writeframesraw(chunk)
                        seg_frames += len(chunk) // frame_size
                if seg_frames != entry["nframes"]:
                    raise wave.Error(
                        "picks[%d]（%s）實際寫入幀數 %d 與檔頭宣稱 %d 不符，"
                        "來源檔疑似截斷或檔頭不實"
                        % (index, entry["pick"]["segment"], seg_frames,
                           entry["nframes"]))
                offset += seg_frames
                pick = entry["pick"]
                row = {"segment": pick["segment"],
                       "source_job": pick["source_job"],
                       "file": pick["file"], "ear_verified": True,
                       "start_offset_s": round(start / float(framerate), 3),
                       "duration_s": round(seg_frames / float(framerate), 3)}
                seg_rows.append(row)
                runlog.add("組裝 picks[%d] %s（%s/%s）：起點 %.3fs、長 %.3fs"
                           % (index, row["segment"], row["source_job"],
                              row["file"], row["start_offset_s"],
                              row["duration_s"]))
    except (wave.Error, OSError, EOFError) as exc:
        try:
            if os.path.isfile(full_wav):
                os.remove(full_wav)   # 半成品不留（§12）
        except OSError:
            pass
        return None, "組裝寫入失敗：%s" % exc
    # 全本總數以第二遍實際寫入幀數為準（F1：與檔頭宣稱數分開，不被掩蓋）
    actual_total_frames = offset
    actual_total_s = actual_total_frames / float(framerate)
    # Pi 盲審可選：第二遍實際總長複核——第一遍上限以檔頭幀數計，兩遍之間
    # 來源檔若被外部改動上限可能失效；以實際寫入幀數再驗一次，超限即拋
    # wave.Error 走既有失敗路徑（execute_assemble_job 清 full.wav、整單
    # failed），不出成品
    if actual_total_s > ASSEMBLE_TOTAL_MAX_S:
        raise wave.Error(
            "全本實際總長 %.1fs 超過上限 %ds（第二遍實際幀數複核），整單判失敗"
            % (actual_total_s, ASSEMBLE_TOTAL_MAX_S))
    runlog.add("full.wav 已寫出：%d 幀（%.2fs），幀原樣拼接、零處理"
               % (actual_total_frames, actual_total_s))

    # full.mp3：宿主有 ffmpeg 才轉（run_cmd 參數列表呼叫，禁 shell=True），
    # 缺或轉敗只註明，full.wav 不受影響
    mp3_made, mp3_note = False, None
    ffmpeg = shutil.which("ffmpeg")
    if ffmpeg is None:
        mp3_note = "宿主無 ffmpeg，跳過 full.mp3 轉檔"
        runlog.add(mp3_note)
    else:
        mp3_path = os.path.join(out_dir, "full.mp3")
        code, _out, err = run_cmd([ffmpeg, "-y", "-v", "error", "-i", full_wav,
                                   mp3_path], 600)
        if code == 0 and os.path.isfile(mp3_path):
            mp3_made = True
            runlog.add("full.mp3 已轉出（ffmpeg）")
        else:
            # v1.4 審計 F3：轉檔失敗刪掉可能殘留的半成品 full.mp3，不留
            # 可被取件端拿走的不完整檔
            try:
                if os.path.isfile(mp3_path):
                    os.remove(mp3_path)
            except OSError:
                pass
            mp3_note = ("ffmpeg 轉檔失敗（退出碼 %s）：%s"
                        % (code, (err or "").strip()[:200]))
            runlog.add(mp3_note + "；full.wav 不受影響")

    manifest = {
        "kind": KIND_ASSEMBLE,
        "job_id": job_id,
        "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "gap_s": gap_s,
        "picks": seg_rows,
        "total_frames": actual_total_frames,
        "total_duration_s": round(actual_total_s, 3),
        "sample_rate": framerate,
        "channels": channels,
        "sampwidth": sampwidth,
        "outputs": ["full.wav"] + (["full.mp3"] if mp3_made else []),
        "mp3_generated": mp3_made,
    }
    if mp3_note:
        manifest["mp3_note"] = mp3_note
    # manifest 原子寫（先 .tmp 再 os.replace，比照 write_results_json 紀律）
    manifest_path = os.path.join(out_dir, "assemble_manifest.json")
    tmp = manifest_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, ensure_ascii=False, indent=2)
    os.replace(tmp, manifest_path)
    runlog.add("assemble_manifest.json 已寫出")
    return manifest, None

def execute_assemble_job(job):
    """§12 組裝單主流程：run_assemble → results.json＋run_log.txt 落盤。
    非生成單：不碰 GPU、不停起容器、不記功耗牆。失敗照既有慣例寫最小
    payload 落檔並判 failed，不拋例外出 worker。"""
    job_id, spec = job.job_id, job.spec
    runlog = RunLog(job_id)
    ensure_job_dir(job_id)
    started = time.time()

    def finish(status, error=None, manifest=None):
        job.status, job.error = status, error
        payload = {
            "job_id": job_id, "kind": KIND_ASSEMBLE, "status": status,
            "created_at": job.created_at,
            "runtime_s": round(time.time() - started, 1),
            "gap_s": spec["gap_s"],
            "picks": spec["picks"],
            "outputs": [],
        }
        if manifest is not None:
            payload["outputs"] = manifest["outputs"]
            payload["manifest"] = {
                "total_duration_s": manifest["total_duration_s"],
                "total_frames": manifest["total_frames"],
                "sample_rate": manifest["sample_rate"],
                "channels": manifest["channels"],
                "sampwidth": manifest["sampwidth"],
                "mp3_generated": manifest["mp3_generated"],
                "segments": [{"segment": row["segment"],
                              "start_offset_s": row["start_offset_s"],
                              "duration_s": row["duration_s"]}
                             for row in manifest["picks"]],
            }
        if error:
            payload["error"] = error
        if status == STATUS_DONE:
            # v1.4.1 耳判 outbox：組裝成品（full.wav／full.mp3、manifest、
            # results.json）鏡像到耳判目錄；earcheck_mirror 自行落盤含 earcheck
            # 欄的最終版 results.json（鏡像失敗不影響 job 狀態）。
            earcheck_mirror(job_id, payload, runlog)
        else:
            write_results_json(job_id, payload)
        runlog.save()
        log("job=%s（assemble）結束 status=%s%s"
            % (job_id, status, ("；原因：%s" % error) if error else ""))
        return status

    runlog.add("組裝單開始：%d 段、段間靜音 %.2fs（耳驗硬閘已於受理期驗畢，"
               "本單不碰 GPU／容器／功耗牆）"
               % (len(spec["picks"]), spec["gap_s"]))
    try:
        manifest, error = run_assemble(job_id, spec, runlog)
    except Exception as exc:  # 組裝異常不許拋出 worker 線程
        manifest, error = None, "組裝未預期異常：%r" % (exc,)
    if error:
        # v1.4 審計 F2（取改動小者：失敗路徑清理）：manifest 寫入等後段
        # 異常可能留下「有 full.wav 卻判 failed」的半成品，判失敗前一律
        # 清掉本 job 目錄的 full.wav／full.mp3，狀態與產出保持一致
        for name in ("full.wav", "full.mp3"):
            try:
                leftover = os.path.join(job_dir(job_id), name)
                if os.path.isfile(leftover):
                    os.remove(leftover)
            except OSError:
                pass
        runlog.add("組裝失敗：%s" % error)
        return finish(STATUS_FAILED, error)
    runlog.add("組裝完成：全本 %.2fs，產出 %s"
               % (manifest["total_duration_s"], "、".join(manifest["outputs"])))
    return finish(STATUS_DONE, None, manifest)

# ------------------------------------------------------------------ 單任務佇列＋背景線程（§6）
def worker_loop():
    """單任務佇列背景線程：FIFO 逐單執行；未預期錯誤記明並判失敗。"""
    while True:
        job_id = JOB_QUEUE.get()
        job = get_job(job_id)
        try:
            if job is None:
                log("worker：job 記錄缺失 %s，跳過" % job_id)
                continue
            job.status = STATUS_RUNNING
            log("job=%s 開始執行（單任務背景線程）" % job_id)
            if job.spec.get("kind") == KIND_ASSEMBLE:
                execute_assemble_job(job)   # v1.4：組裝單走 §12 路，不碰 GPU
            else:
                execute_job(job)
        except Exception as exc:
            job = get_job(job_id)
            if job is not None:
                job.status = STATUS_FAILED
                job.error = "內部錯誤：%r" % (exc,)
                # Pi 盲審修復②（2026-12-01）：execute_job 未及走 finish() 時，
                # results.json 缺席、客戶端查不到失敗詳情；缺檔才補寫最小失敗
                # payload（已有完整 results.json 者不覆蓋）。
                # 審計 F-1 補修（2026-12-01）：中段進度 results.json 若停在
                # running，只回填其 status／error 兩欄（量測等既有內容保留），
                # 防檔內狀態與作業實況不一致。
                try:
                    ensure_job_dir(job_id)
                    results_path = os.path.join(job_dir(job_id), "results.json")
                    if not os.path.exists(results_path):
                        write_results_json(job_id, {
                            "job_id": job_id, "status": STATUS_FAILED,
                            "kind": job.spec.get("kind", KIND_GENERATION),
                            "created_at": job.created_at,
                            "engine": job.spec.get("engine"),
                            "ref": job.spec.get("ref"),
                            "duration_factor": job.spec.get("duration_factor"),
                            "throws_requested": job.spec.get("throws"),
                            "error": job.error,
                            "summary": {
                                "pass_segments": [], "doubt_only_segments": [],
                                "no_candidate_segments":
                                    [s["id"] for s in job.spec.get("segments", [])]},
                            "segments": {},
                            "note": "worker 捕獲未預期異常的最小失敗 payload"
                                    "（execute_job 未及寫入完整 results.json）",
                        })
                    else:
                        with open(results_path, encoding="utf-8") as fh:
                            prior = json.load(fh)
                        if isinstance(prior, dict) \
                                and prior.get("status") == STATUS_RUNNING:
                            prior["status"] = STATUS_FAILED
                            prior["error"] = job.error
                            write_results_json(job_id, prior)
                except Exception:
                    pass
            log("job=%s 內部錯誤：%r" % (job_id, exc))
        finally:
            JOB_QUEUE.task_done()

# ------------------------------------------------------------------ main 啟動
def main():
    """啟動：路徑與 token 就緒 → 單任務 worker 線程 → HTTP 雙地址服務。"""
    ensure_runtime_paths()
    ensure_token_file()
    if not load_token():
        log("token 載入失敗（%s），服務無法啟動" % TOKEN_FILE)
        raise SystemExit(1)
    threading.Thread(target=worker_loop, name="job-worker", daemon=True).start()
    threading.Thread(target=cleanup_loop, name="job-cleanup", daemon=True).start()
    servers = run_http_servers()
    log("butler 就緒：綁定 %s（埠 %d）；單任務佇列背景執行；每請求必驗 X-Token"
        % (" 與 ".join(BIND_ADDRESSES), PORT))
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        log("收到中斷訊號，關閉 HTTP 服務退出")
        for httpd in servers:
            httpd.shutdown()


if __name__ == "__main__":
    main()
