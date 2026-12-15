#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""猫抓(cat-catch) 推送接收端：把 m3u8 / 直链下载并合并成 mp4。

接口：
  GET  /                    无验证前端（查看状态/进度、删除任务）
  GET  /api/tasks           任务列表（无验证）
  DELETE /api/tasks/<id>    删除/取消任务（无验证，?files=1 同时删成品）
  POST /api/tasks/<id>/resume  从断点继续 yt-dlp 回退任务（无验证）
  POST /api/tasks/<id>/pause   暂停排队任务或正在下载的 yt-dlp 回退任务（无验证）
  POST /api/tasks/clear     清除已完成/失败的历史记录（无验证，保留可继续任务）
  POST /push?token=xxx      猫抓推送
  GET  /health

最终产物平铺：<下载根目录>/<名字>.mp4
ffmpeg 下载中写 <名字>.part.mp4；yt-dlp 回退的临时文件放在 .m3u8dl-tmp/<任务id>/，完成后成品移到根目录。
可用 ?dir=子目录 把这一批任务放到根目录下的子目录里（只允许相对路径）。
失败保留半成品和日志，不会删除任何已有文件。
"""

import glob
import html
import json
import os
import queue
import re
import shutil
import signal
import subprocess
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

BASE = os.path.dirname(os.path.abspath(__file__))
CONF_FILE = os.path.join(BASE, "conf", "config.json")
DATA_DIR = os.path.join(BASE, "data")
LOG_DIR = os.path.join(BASE, "logs")
FFMPEG = os.path.join(BASE, "bin", "ffmpeg")
FFPROBE = os.path.join(BASE, "bin", "ffprobe")
YTDLP = os.path.join(BASE, "bin", "yt-dlp")
UI_FILE = os.path.join(BASE, "web", "index.html")
TASKS_FILE = os.path.join(DATA_DIR, "tasks.json")
TMP_DIR_NAME = ".m3u8dl-tmp"

DEFAULTS = {
    "port": 19990,
    "token": "",
    "workers": 2,
    "download_dir": "/download",   # 容器里只挂这一个目录
    "default_dir": "",             # 可选：默认落到根目录下的某个子目录
    "owner": "1003:1001",          # 产物属主
    "user_agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"),
    "max_duration": 21600,         # ffmpeg 最长内容秒数，防直播流跑飞
    "stall_timeout": 420,          # 无进度多久判定卡死
    "rw_timeout": 30000000,        # 单次网络读写超时（微秒）
    "retries": 1,
    "keep_tasks": 200,
    "dedupe": True,
    "ytdlp_fallback": True,        # ffmpeg 被源站 403 挡住时，用 yt-dlp 带浏览器指纹重试
    "ytdlp_impersonate": "chrome", # yt-dlp --impersonate 目标
    "ytdlp_concurrent": 8,          # yt-dlp 并发分片数
    "referer_map": {                # 缺 Referer 时按域名补，子域名匹配
        "surrit.com": "https://missav.ws/",
    },
}

MEDIA_EXT = (".mp4", ".mkv", ".ts", ".m4v", ".mov", ".flv", ".webm")


def load_conf():
    conf = dict(DEFAULTS)
    try:
        with open(CONF_FILE, "r", encoding="utf-8") as f:
            conf.update(json.load(f) or {})
    except FileNotFoundError:
        pass
    except Exception as e:
        print("config error:", e, flush=True)
    return conf


CONF = load_conf()
for _env, _key in (("M3U8DL_PORT", "port"), ("M3U8DL_TOKEN", "token"),
                   ("M3U8DL_DOWNLOAD_DIR", "download_dir"), ("M3U8DL_OWNER", "owner"),
                   ("M3U8DL_WORKERS", "workers"), ("M3U8DL_STALL_TIMEOUT", "stall_timeout")):
    if os.environ.get(_env):
        CONF[_key] = os.environ[_env]

LOCK = threading.Lock()
SAVE_LOCK = threading.Lock()
TASKS = {}
ORDER = []
JOBQ = queue.Queue()
PROCS = {}
CANCELED = set()


def _is_canceled(task_id):
    with LOCK:
        return task_id in CANCELED


def _is_paused(task):
    return task.get("status") in ("pausing", "paused")


def _register_proc(task_id, proc):
    with LOCK:
        PROCS[task_id] = proc
    if _is_canceled(task_id):
        _kill_proc(proc)


def _unregister_proc(task_id, proc):
    with LOCK:
        if PROCS.get(task_id) is proc:
            PROCS.pop(task_id, None)


def _kill_proc(proc):
    if not proc:
        return
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        return
    except Exception:
        pass
    try:
        proc.kill()
    except Exception:
        pass


def now_str():
    return time.strftime("%Y-%m-%d %H:%M:%S")


def safe_name(raw, url=""):
    name = (raw or "").strip()
    name = re.sub(r"[\x00-\x1f\x7f]", "", name)
    name = re.sub(r'[\\/:*?"<>|]', "_", name)
    name = name.strip(" .")
    low = name.lower()
    for ext in MEDIA_EXT:
        if low.endswith(ext) and len(name) > len(ext):
            name = name[: -len(ext)]
            break
    if len(name) > 100:
        name = name[:100].rstrip(" .")
    if not name:
        stem = os.path.basename(urlparse(url).path or "")
        stem = re.sub(r"\.(m3u8|mp4|ts)$", "", stem, flags=re.I)
        stem = re.sub(r'[\\/:*?"<>|]', "_", stem).strip(" .")
        name = stem[:60] or ("视频_" + time.strftime("%Y%m%d-%H%M%S"))
    return name


def resolve_base(dir_param):
    """落盘根目录：只允许 download_dir 之下的相对子目录；绝对路径和 .. 一律忽略。"""
    root = CONF["download_dir"]
    d = (dir_param or CONF.get("default_dir") or "").strip()
    if not d:
        return root
    parts = [p for p in d.replace("\\", "/").split("/") if p not in ("", ".")]
    if not parts or ".." in parts or os.path.isabs(d):
        return root
    base = os.path.join(root, *parts)
    root_real = os.path.realpath(root)
    base_real = os.path.realpath(base)
    if base_real != root_real and not base_real.startswith(root_real + os.sep):
        return root
    return base


def unique_stem(base, name):
    def taken(stem):
        for suffix in (".mp4", ".part.mp4", ".part.mp4.failed",
                       ".mp4.part", ".mp4.ytdl"):
            if os.path.exists(os.path.join(base, stem + suffix)):
                return True
        pattern = os.path.join(glob.escape(base),
                               glob.escape(stem) + ".mp4.part-Frag*")
        return bool(glob.glob(pattern))

    stem, i = name, 2
    while taken(stem):
        stem = "%s_%d" % (name, i)
        i += 1
    return stem


def _owner_ids():
    owner = (CONF.get("owner") or "").strip()
    if not owner:
        return None
    try:
        uid_s, gid_s = owner.split(":", 1)
        return int(uid_s), int(gid_s)
    except Exception:
        return None


def chown_path(path):
    ids = _owner_ids()
    if not ids or os.geteuid() != 0:
        return
    try:
        os.chown(path, ids[0], ids[1])
    except OSError:
        pass


def chown_task_files(task):
    base = task.get("base") or task.get("outdir") or os.path.dirname(task.get("final") or "")
    stem = task.get("name") or ""
    if not base or not stem:
        return
    paths = [task.get("final") or "", task.get("part") or ""]
    for suffix in (".mp4", ".part.mp4", ".part.mp4.failed", ".mp4.part", ".mp4.ytdl"):
        paths.append(os.path.join(base, stem + suffix))
    paths += glob.glob(os.path.join(glob.escape(base),
                                    glob.escape(stem) + ".mp4.part-Frag*"))
    for p in paths:
        if p and os.path.isfile(p):
            chown_path(p)


def task_workdir(task):
    base = task.get("base") or task.get("outdir") or os.path.dirname(task.get("final") or "")
    tid = task.get("id") or ""
    if not base or not tid:
        return ""
    return os.path.join(base, TMP_DIR_NAME, tid)


def has_resume_data(task):
    if task.get("engine") != "yt-dlp":
        return False
    workdir = task_workdir(task)
    if not workdir or not os.path.isdir(workdir):
        return False
    try:
        return bool(os.listdir(workdir))
    except OSError:
        return False


def is_resumable(task):
    if task.get("status") == "paused":
        return True
    return task.get("status") in ("interrupted", "error") and has_resume_data(task)


def is_pausable(task):
    status = task.get("status")
    if status == "queued":
        return True
    if status == "downloading" and task.get("engine") == "yt-dlp" and has_resume_data(task):
        return True
    return False


def _rm_file(path):
    if not path:
        return
    try:
        os.remove(path)
    except OSError:
        pass


def _rm_tree(path):
    if path:
        shutil.rmtree(path, ignore_errors=True)


def remove_empty_tmp_parent(base):
    if base:
        try:
            os.rmdir(os.path.join(base, TMP_DIR_NAME))
        except OSError:
            pass


def resolve_final_file(task):
    final = task.get("final") or ""
    if final and os.path.isfile(final):
        return final
    base = task.get("base") or task.get("outdir") or ""
    name = task.get("name") or ""
    if base and name:
        cand = os.path.join(base, name + ".mp4")
        if os.path.isfile(cand):
            return cand
    return final


def cleanup_task_artifacts(task, delete_final=False):
    base = task.get("base") or task.get("outdir") or os.path.dirname(task.get("final") or "")
    name = task.get("name") or ""
    if base and name:
        for suffix in (".part.mp4", ".part.mp4.failed", ".mp4.part", ".mp4.ytdl"):
            _rm_file(os.path.join(base, name + suffix))
        for p in glob.glob(os.path.join(glob.escape(base),
                                        glob.escape(name) + ".mp4.part-Frag*")):
            _rm_file(p)
    part = task.get("part") or ""
    if part:
        _rm_file(part)
        _rm_file(part + ".failed")
    _rm_tree(task_workdir(task))
    tid = task.get("id") or ""
    if tid:
        _rm_file(os.path.join(LOG_DIR, tid + ".log"))
    if delete_final:
        candidates = set()
        if task.get("final"):
            candidates.add(task["final"])
        if base and name:
            candidates.add(os.path.join(base, name + ".mp4"))
        for p in candidates:
            _rm_file(p)
        od = task.get("outdir")
        if od and base and os.path.isdir(od):
            try:
                real_base = os.path.realpath(base)
                real_od = os.path.realpath(od)
                if real_od != real_base and os.path.commonpath([real_base, real_od]) == real_base:
                    os.rmdir(od)
            except (OSError, ValueError):
                pass
    remove_empty_tmp_parent(base)


def header_args(headers, ua_default):
    ua = ua_default
    lines = []
    if isinstance(headers, dict):
        for k, v in headers.items():
            if v is None:
                continue
            k = str(k).strip()
            v = str(v).replace("\r", " ").replace("\n", " ").strip()
            if not k or not v:
                continue
            if k.lower() == "user-agent":
                ua = v
                continue
            if k.lower() in ("content-length", "accept-encoding", "host", "connection"):
                continue
            lines.append("%s: %s" % (k.title(), v))
    return ua, ("\r\n".join(lines) + "\r\n" if lines else "")


def _pump_stream(stream, q):
    try:
        for ln in stream:
            q.put(ln)
    finally:
        q.put(None)


def log_has_403(path):
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            f.seek(max(0, f.tell() - 64 * 1024))
            data = f.read()
        return b"403 Forbidden" in data or b"HTTP error 403" in data
    except OSError:
        return False


def header_value(headers, name):
    if isinstance(headers, dict):
        for k, v in headers.items():
            if str(k).lower() == name.lower() and v is not None:
                return str(v).strip()
    return ""


def choose_referer(url, headers):
    ref = header_value(headers, "referer")
    if ref:
        return ref
    host = (urlparse(url).hostname or "").lower()
    for domain, value in (CONF.get("referer_map") or {}).items():
        d = str(domain).lower().strip(".")
        if d and (host == d or host.endswith("." + d)):
            return str(value)
    return ""


def ytdlp_header_args(headers):
    args = []
    if not isinstance(headers, dict):
        return args
    skip = {"user-agent", "referer", "content-length",
            "accept-encoding", "host", "connection"}
    for k, v in headers.items():
        if v is None:
            continue
        k = str(k).strip()
        v = str(v).replace("\r", " ").replace("\n", " ").strip()
        if not k or not v or k.lower() in skip:
            continue
        args += ["--add-headers", "%s: %s" % (k.title(), v)]
    return args


def probe_media(url, ua, hdr):
    if not os.path.exists(FFPROBE):
        return 0.0, ""
    cmd = [FFPROBE, "-v", "error", "-rw_timeout", "15000000", "-user_agent", ua]
    if hdr:
        cmd += ["-headers", hdr]
    cmd += ["-show_entries", "format=duration:stream=width,height,codec_type",
            "-of", "json", "-i", url]
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=30).stdout
        data = json.loads(out or "{}")
        duration = 0.0
        try:
            duration = float(data.get("format", {}).get("duration") or 0)
        except (TypeError, ValueError):
            duration = 0.0
        if not (0 < duration < 24 * 3600 * 3):
            duration = 0.0
        resolution = ""
        for stream in data.get("streams") or []:
            width, height = stream.get("width"), stream.get("height")
            if stream.get("codec_type") == "video" and width and height:
                resolution = "%sx%s" % (width, height)
                break
        return duration, resolution
    except Exception:
        return 0.0, ""


def probe_local_resolution(path):
    if not path or not os.path.isfile(path) or not os.path.exists(FFPROBE):
        return ""
    cmd = [FFPROBE, "-v", "error", "-select_streams", "v:0",
           "-show_entries", "stream=width,height", "-of", "csv=s=x:p=0", path]
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=20).stdout.strip()
        line = out.splitlines()[0].strip() if out else ""
        return line if re.match(r"^\d+x\d+$", line) else ""
    except Exception:
        return ""


def read_resolution_file(path):
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            text = f.read().strip()
    except OSError:
        return ""
    match = re.search(r"(\d{2,5})\s*[x×]\s*(\d{2,5})", text, re.I)
    return "%sx%s" % (match.group(1), match.group(2)) if match else ""


def run_task(task):
    tid = task["id"]
    if _is_canceled(tid) or _is_paused(task):
        return
    resume = bool(task.pop("resume", False))
    if resume and task.get("engine") == "yt-dlp" and has_resume_data(task):
        run_ytdlp(task, resume=True)
        return
    url, name = task["url"], task["name"]
    part, final = task["part"], task["final"]
    base = task.get("base") or task.get("outdir") or os.path.dirname(final)
    logfile = os.path.join(LOG_DIR, tid + ".log")
    ua, hdr = header_args(task.get("headers"), CONF["user_agent"])
    os.makedirs(base, exist_ok=True)
    chown_path(base)
    task["engine"] = "ffmpeg"
    save_tasks()
    duration, resolution = probe_media(url, ua, hdr)
    task["duration"] = round(duration, 1)
    if resolution:
        task["resolution"] = resolution
    save_tasks()
    if _is_canceled(tid) or _is_paused(task):
        return

    attempts = int(CONF.get("retries") or 0) + 1
    fallback = False
    for attempt in range(1, attempts + 1):
        if _is_canceled(tid) or _is_paused(task):
            return
        task.update(status="downloading", attempt=attempt, error="", started=now_str(),
                    progress=0, size=0)
        cmd = [FFMPEG, "-hide_banner", "-nostdin", "-y", "-loglevel", "info",
               "-progress", "pipe:1", "-stats_period", "1",
               "-rw_timeout", str(CONF["rw_timeout"]),
               "-user_agent", ua,
               "-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "5"]
        if hdr:
            cmd += ["-headers", hdr]
        if CONF.get("max_duration"):
            cmd += ["-t", str(int(CONF["max_duration"]))]
        cmd += ["-i", url, "-map", "0:v?", "-map", "0:a?",
                "-max_muxing_queue_size", "1024",
                "-c", "copy", "-movflags", "+faststart", "-f", "mp4", part]

        with open(logfile, "a", encoding="utf-8") as lf:
            lf.write("\n===== attempt %d  %s =====\n" % (attempt, now_str()))
            lf.write(" ".join(cmd) + "\n\n")
            lf.flush()
            try:
                proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=lf,
                                        universal_newlines=True, bufsize=1,
                                        start_new_session=True)
                _register_proc(tid, proc)
            except Exception as e:
                task.update(status="error", error="无法启动 ffmpeg: %s" % e, finished=now_str())
                chown_task_files(task)
                return

            last, lineq = time.time(), queue.Queue()
            last_save = time.time()
            threading.Thread(target=_pump_stream, args=(proc.stdout, lineq), daemon=True).start()
            stall = float(CONF["stall_timeout"])
            try:
                while True:
                    try:
                        line = lineq.get(timeout=1)
                    except queue.Empty:
                        if proc.poll() is not None:
                            break
                        if time.time() - last > stall:
                            lf.write("\n[watchdog] 超过 %ss 无进度，终止\n" % stall)
                            lf.flush()
                            _kill_proc(proc)
                            task["error"] = "网络卡住（%s 秒无进度）" % int(stall)
                            break
                        continue
                    if line is None:
                        break
                    line = line.strip()
                    if line.startswith("out_time_us=") and line[12:].isdigit():
                        us = int(line[12:])
                        task["out_time"] = round(us / 1e6, 1)
                        if task["duration"] > 0:
                            task["progress"] = min(99, round(us / 1e6 / task["duration"] * 100))
                        last = time.time()
                    elif line.startswith("total_size=") and line[11:].isdigit():
                        task["size"] = int(line[11:])
                        last = time.time()
                    elif line.startswith("progress=end"):
                        break
                    if time.time() - last_save >= 20:
                        save_tasks()
                        last_save = time.time()
                rc = proc.wait()
            except Exception as e:
                _kill_proc(proc)
                rc = -1
                task["error"] = str(e)
            finally:
                _unregister_proc(tid, proc)

        if _is_canceled(tid) or _is_paused(task):
            return
        if rc == 0 and os.path.exists(part) and os.path.getsize(part) > 100 * 1024:
            os.replace(part, final)
            if os.path.exists(part + ".failed"):
                try:
                    os.remove(part + ".failed")
                except OSError:
                    pass
            res = probe_local_resolution(final)
            if res:
                task["resolution"] = res
            task.update(progress=100, size=os.path.getsize(final), status="done",
                        finished=now_str(), error="", file=final)
            chown_task_files(task)
            print("%s 完成 %s (%d MB)" % (now_str(), final, task["size"] // 1048576), flush=True)
            return
        task["error"] = task.get("error") or "ffmpeg 退出码 %s" % rc
        task["status"] = "error"
        if os.path.exists(part):
            try:
                shutil.move(part, part + ".failed")
            except OSError:
                pass
        if _is_canceled(tid) or _is_paused(task):
            return
        if log_has_403(logfile) and CONF.get("ytdlp_fallback", True) and os.path.exists(YTDLP):
            task["error"] = ""
            fallback = True
            print("%s %s: ffmpeg 403，改用 yt-dlp" % (now_str(), name), flush=True)
            break
        if attempt < attempts:
            task["status"] = "queued"
            time.sleep(3)
        else:
            task["finished"] = now_str()
            chown_task_files(task)
            print("%s 失败 %s: %s" % (now_str(), name, task.get("error")), flush=True)

    if fallback and not _is_canceled(tid) and not _is_paused(task):
        run_ytdlp(task)


def run_ytdlp(task, resume=False):
    tid = task["id"]
    if _is_canceled(tid) or _is_paused(task):
        return False
    url, name, final = task["url"], task["name"], task["final"]
    base = task.get("base") or task.get("outdir") or os.path.dirname(final)
    headers = task.get("headers") or {}
    logfile = os.path.join(LOG_DIR, tid + ".log")
    workdir = task_workdir(task)
    os.makedirs(workdir, exist_ok=True)
    task["engine"] = "yt-dlp"
    task["workdir"] = workdir
    out_tmpl = os.path.join(workdir.replace("%", "%%"),
                            name.replace("%", "%%") + ".%(ext)s")
    resolution_file = os.path.join(workdir, "resolution.txt")
    cmd = [YTDLP,
           "--impersonate", str(CONF.get("ytdlp_impersonate") or "chrome"),
           "--no-playlist", "--newline", "--no-warnings", "--progress",
           "--continue", "--merge-output-format", "mp4",
           "--ffmpeg-location", os.path.dirname(FFMPEG),
           "-o", out_tmpl,
           "--print-to-file", "before_dl:%(resolution)s",
           resolution_file.replace("%", "%%")]
    ref = choose_referer(url, headers)
    if ref:
        cmd += ["--referer", ref]
    cmd += ytdlp_header_args(headers)
    conc = int(CONF.get("ytdlp_concurrent") or 0)
    if conc > 0:
        cmd += ["--concurrent-fragments", str(conc)]
    cmd.append(url)

    if resume:
        task.update(status="downloading", error="")
        if not task.get("started"):
            task["started"] = now_str()
    else:
        task.update(status="downloading", error="", progress=0, size=0, started=now_str())
    res = read_resolution_file(resolution_file)
    if res:
        task["resolution"] = res
    save_tasks()
    with open(logfile, "a", encoding="utf-8") as lf:
        lf.write("\n===== yt-dlp %s  %s =====\n" %
                 ("resume" if resume else "fallback", now_str()))
        lf.write(" ".join(cmd) + "\n\n")
        lf.flush()
        try:
            proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    universal_newlines=True, bufsize=1,
                                    start_new_session=True)
            _register_proc(tid, proc)
        except Exception as e:
            task.update(status="error", error="无法启动 yt-dlp: %s" % e, finished=now_str())
            chown_task_files(task)
            _rm_tree(workdir)
            remove_empty_tmp_parent(base)
            return False

        last, lineq = time.time(), queue.Queue()
        last_log = 0.0
        resolution_checked = False
        threading.Thread(target=_pump_stream, args=(proc.stdout, lineq), daemon=True).start()
        stall = float(CONF["stall_timeout"])
        ytdlp_part = os.path.join(workdir, name + ".mp4.part")
        try:
            while True:
                try:
                    line = lineq.get(timeout=1)
                except queue.Empty:
                    if proc.poll() is not None:
                        break
                    if time.time() - last > stall:
                        lf.write("\n[watchdog] 超过 %ss 无进度，终止\n" % stall)
                        lf.flush()
                        _kill_proc(proc)
                        task["error"] = "网络卡住（%s 秒无进度）" % int(stall)
                        break
                    continue
                if line is None:
                    break
                line = line.strip()
                m = re.search(r"\[download\]\s+([\d.]+)%", line)
                now = time.time()
                if m:
                    task["progress"] = min(99, round(float(m.group(1)), 1))
                    last = now
                    if now - last_log >= 20:
                        lf.write(line + "\n")
                        lf.flush()
                        save_tasks()
                        last_log = now
                else:
                    lf.write(line + "\n")
                    lf.flush()
                    last_log = now
                try:
                    task["size"] = os.path.getsize(ytdlp_part)
                except OSError:
                    pass
                if not task.get("resolution") and not resolution_checked:
                    if os.path.isfile(resolution_file):
                        resolution_checked = True
                        src_res = read_resolution_file(resolution_file)
                        if src_res:
                            task["resolution"] = src_res
            rc = proc.wait()
        except Exception as e:
            _kill_proc(proc)
            rc = -1
            task["error"] = str(e)
        finally:
            _unregister_proc(tid, proc)

    if not task.get("resolution"):
        res = read_resolution_file(resolution_file)
        if res:
            task["resolution"] = res
    if _is_canceled(tid) or _is_paused(task):
        return False
    src = os.path.join(workdir, name + ".mp4")
    if rc == 0 and os.path.exists(src) and os.path.getsize(src) > 100 * 1024:
        try:
            os.replace(src, final)
        except OSError as e:
            task["error"] = "移动成品失败: %s" % e
        else:
            for stale in (task.get("part") or "", (task.get("part") or "") + ".failed"):
                if stale and os.path.exists(stale):
                    try:
                        os.remove(stale)
                    except OSError:
                        pass
            res = probe_local_resolution(final)
            if res:
                task["resolution"] = res
            _rm_tree(workdir)
            remove_empty_tmp_parent(base)
            task["workdir"] = ""
            task.update(progress=100, size=os.path.getsize(final), status="done",
                        finished=now_str(), error="", file=final)
            chown_task_files(task)
            print("%s 完成 %s (%d MB)" % (now_str(), final, task["size"] // 1048576), flush=True)
            return True
    task["error"] = task.get("error") or "yt-dlp 退出码 %s" % rc
    task["status"] = "error"
    task["finished"] = now_str()
    chown_task_files(task)
    print("%s 失败 %s: %s" % (now_str(), name, task.get("error")), flush=True)
    return False


def worker():
    while True:
        task = JOBQ.get()
        tid = task.get("id")
        try:
            with LOCK:
                if TASKS.get(tid) is not task:
                    continue
                if task.get("status") != "queued":
                    continue
                task["status"] = "downloading"
            run_task(task)
        except Exception as e:
            task.update(status="error", error="内部错误: %s" % e, finished=now_str())
        finally:
            with LOCK:
                if task.get("status") == "pausing":
                    task["status"] = "paused"
            save_tasks()
            with LOCK:
                CANCELED.discard(tid)
            JOBQ.task_done()


def save_tasks():
    try:
        with SAVE_LOCK:
            with LOCK:
                data = [TASKS[i] for i in ORDER if i in TASKS]
            tmp = TASKS_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False)
            os.replace(tmp, TASKS_FILE)
    except Exception as e:
        print("save tasks failed:", e, flush=True)


def load_tasks():
    try:
        with open(TASKS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return
    for t in data:
        if t.get("status") in ("downloading", "queued"):
            t["was_active"] = True
            t["status"] = "interrupted"
        TASKS[t["id"]] = t
        ORDER.append(t["id"])


def migrate_legacy_artifacts():
    """把旧版散落在根目录的临时文件收进所属任务的 .m3u8dl-tmp/<任务id>/。"""
    with LOCK:
        tasks = list(TASKS.values())
    groups = {}
    for t in tasks:
        base = t.get("base") or t.get("outdir") or os.path.dirname(t.get("final") or "")
        name = t.get("name") or ""
        if base and name:
            groups.setdefault((base, name), []).append(t)

    def priority(t):
        status = t.get("status")
        if status in ("downloading", "queued"):
            return 4
        if t.get("was_active"):
            return 3
        if status == "interrupted":
            return 2
        if status == "error":
            return 1
        return 0

    moved = False
    for (base, name), members in groups.items():
        files = []
        for suffix in (".mp4.part", ".mp4.ytdl", ".part.mp4", ".part.mp4.failed"):
            p = os.path.join(base, name + suffix)
            if os.path.isfile(p):
                files.append(p)
        files += glob.glob(os.path.join(glob.escape(base),
                                        glob.escape(name) + ".mp4.part-Frag*"))
        if not files:
            continue
        owner = max(members, key=lambda t: (priority(t), t.get("created") or ""))
        workdir = task_workdir(owner)
        if not workdir:
            continue
        try:
            os.makedirs(workdir, exist_ok=True)
            for p in files:
                try:
                    os.replace(p, os.path.join(workdir, os.path.basename(p)))
                except OSError:
                    pass
            owner["workdir"] = workdir
            moved = True
        except OSError:
            pass
    if moved:
        save_tasks()


def backfill_resolutions():
    with LOCK:
        tasks = list(TASKS.values())
    changed = False
    for t in tasks:
        if t.get("resolution"):
            continue
        final = resolve_final_file(t)
        res = probe_local_resolution(final) if final and os.path.isfile(final) else ""
        if not res:
            workdir = task_workdir(t)
            if workdir:
                res = read_resolution_file(os.path.join(workdir, "resolution.txt"))
        if res:
            t["resolution"] = res
            changed = True
    if changed:
        save_tasks()


def add_task(url, name, headers, dir_param=""):
    name = safe_name(name, url)
    base = resolve_base(dir_param)
    if CONF.get("dedupe", True):
        with LOCK:
            for tid in reversed(ORDER):
                t = TASKS.get(tid)
                if t and t.get("url") == url and t.get("base") == base \
                        and t.get("status") in ("queued", "downloading"):
                    return t, True
    stem = unique_stem(base, name)
    task = {
        "id": uuid.uuid4().hex[:12], "name": stem, "url": url,
        "headers": headers or {}, "base": base,
        "final": os.path.join(base, stem + ".mp4"),
        "part": os.path.join(base, stem + ".part.mp4"),
        "status": "queued", "created": now_str(),
        "progress": 0, "size": 0, "duration": 0, "out_time": 0, "error": "",
    }
    with LOCK:
        TASKS[task["id"]] = task
        ORDER.append(task["id"])
        while len(ORDER) > int(CONF["keep_tasks"]):
            TASKS.pop(ORDER.pop(0), None)
    JOBQ.put(task)
    save_tasks()
    return task, False


def delete_task(task_id, delete_final=False):
    with LOCK:
        task = TASKS.get(task_id)
        if not task:
            return False
        TASKS.pop(task_id, None)
        try:
            ORDER.remove(task_id)
        except ValueError:
            pass
        CANCELED.add(task_id)
        proc = PROCS.get(task_id)
    if proc:
        _kill_proc(proc)
    time.sleep(0.2)
    cleanup_task_artifacts(task, delete_final=delete_final)
    save_tasks()
    return True


def resume_task(task_id):
    with LOCK:
        task = TASKS.get(task_id)
        if not task:
            return None, "任务不存在", 404
        if task.get("status") in ("queued", "downloading"):
            return None, "任务正在排队或下载", 409
        if not is_resumable(task):
            return None, "没有可续传的数据", 409
        task.update(status="queued", error="", finished="", resume=True)
        JOBQ.put(task)
    save_tasks()
    return task, "", 200


def pause_task(task_id):
    with LOCK:
        task = TASKS.get(task_id)
        if not task:
            return None, "任务不存在", 404
        status = task.get("status")
        if status in ("paused", "pausing"):
            return task, "", 200
        if status == "queued":
            task["status"] = "paused"
            proc = None
        elif status == "downloading" and task.get("engine") == "yt-dlp" and has_resume_data(task):
            task["status"] = "pausing"
            proc = PROCS.get(task_id)
        else:
            return None, "当前任务不支持暂停", 409
    if proc:
        _kill_proc(proc)
    save_tasks()
    return task, "", 200


def clear_records():
    removed = 0
    with LOCK:
        ids = list(ORDER)
    for task_id in ids:
        with LOCK:
            task = TASKS.get(task_id)
            if not task:
                continue
            if task.get("status") in ("queued", "downloading", "pausing"):
                continue
            if is_resumable(task):
                continue
            TASKS.pop(task_id, None)
            try:
                ORDER.remove(task_id)
            except ValueError:
                pass
        cleanup_task_artifacts(task, delete_final=False)
        removed += 1
    if removed:
        save_tasks()
    return removed


def public_task(task):
    final = resolve_final_file(task)
    has_file = bool(final and os.path.isfile(final))
    return {
        "id": task.get("id") or "",
        "name": task.get("name") or "",
        "status": task.get("status") or "",
        "progress": task.get("progress") or 0,
        "size": task.get("size") or 0,
        "duration": task.get("duration") or 0,
        "resolution": task.get("resolution") or "",
        "engine": task.get("engine") or "",
        "created": task.get("created") or "",
        "started": task.get("started") or "",
        "finished": task.get("finished") or "",
        "error": task.get("error") or "",
        "file": final if has_file else "",
        "has_file": has_file,
        "resumable": is_resumable(task),
        "pausable": is_pausable(task),
    }


def public_tasks():
    with LOCK:
        ids = list(ORDER)
        items = [TASKS[i] for i in ids if i in TASKS]
    return [public_task(t) for t in reversed(items)]


class Handler(BaseHTTPRequestHandler):
    server_version = "m3u8dl/2.0"

    def log_message(self, fmt, *args):
        print("%s %s" % (now_str(), fmt % args), flush=True)

    def _send(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_ui(self):
        try:
            with open(UI_FILE, "rb") as f:
                body = f.read()
        except OSError:
            return self._send(500, {"code": 1, "msg": "前端页面缺失"})
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _auth(self, q):
        want = CONF.get("token") or ""
        if not want:
            return True
        given = (q.get("token", [""])[0] or self.headers.get("X-Token") or "").strip()
        return given == want

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query, encoding="utf-8", errors="replace")
        path = u.path.rstrip("/") or "/"
        if path in ("/", "/index.html"):
            return self._send_ui()
        if path == "/api/tasks":
            return self._send(200, {"code": 0, "now": now_str(), "tasks": public_tasks()})
        if path == "/health":
            return self._send(200, {"ok": True, "now": now_str()})
        if path == "/push":
            if not self._auth(q):
                return self._send(403, {"code": 1, "msg": "token 错误"})
            url = (q.get("url", [""])[0] or "").strip()
            if not url:
                return self._send(400, {"code": 1, "msg": "缺少 url"})
            t, dup = add_task(url, q.get("name", [""])[0] or q.get("title", [""])[0],
                              {}, q.get("dir", [""])[0])
            return self._send(200, {"code": 0, "id": t["id"], "name": t["name"],
                                    "file": t["final"], "dup": dup})
        return self._send(404, {"code": 1, "msg": "not found"})

    def do_POST(self):
        u = urlparse(self.path)
        q = parse_qs(u.query, encoding="utf-8", errors="replace")
        path = u.path.rstrip("/") or "/"
        if path == "/api/tasks/clear":
            removed = clear_records()
            return self._send(200, {"code": 0, "removed": removed})
        if path.startswith("/api/tasks/") and path.endswith("/resume"):
            task_id = unquote(path[len("/api/tasks/"):-len("/resume")]).strip("/")
            if not task_id:
                return self._send(400, {"code": 1, "msg": "缺少任务 id"})
            task, err, code = resume_task(task_id)
            if err:
                return self._send(code, {"code": 1, "msg": err})
            return self._send(200, {"code": 0, "id": task_id,
                                    "name": task.get("name") or ""})
        if path.startswith("/api/tasks/") and path.endswith("/pause"):
            task_id = unquote(path[len("/api/tasks/"):-len("/pause")]).strip("/")
            if not task_id:
                return self._send(400, {"code": 1, "msg": "缺少任务 id"})
            task, err, code = pause_task(task_id)
            if err:
                return self._send(code, {"code": 1, "msg": err})
            return self._send(200, {"code": 0, "id": task_id,
                                    "name": task.get("name") or ""})
        if path != "/push":
            return self._send(404, {"code": 1, "msg": "not found"})
        if not self._auth(q):
            return self._send(403, {"code": 1, "msg": "token 错误"})
        try:
            n = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(min(n, 4 * 1024 * 1024)) if n else b""
            body = json.loads(raw.decode("utf-8", "replace")) if raw else {}
        except Exception as e:
            return self._send(400, {"code": 1, "msg": "请求体不是 JSON: %s" % e})
        if (body.get("action") or "") == "addKey":
            return self._send(200, {"code": 0, "msg": "忽略密钥"})
        data = body.get("data") if isinstance(body.get("data"), dict) else body
        url = (data.get("url") or body.get("url") or "").strip()
        name = (data.get("name") or data.get("title") or body.get("name") or "").strip()
        headers = data.get("requestHeaders") or data.get("request_headers") or {}
        dir_param = body.get("dir") or data.get("dir") or q.get("dir", [""])[0] or ""
        if not url:
            return self._send(400, {"code": 1, "msg": "没有 url"})
        t, dup = add_task(url, name, headers if isinstance(headers, dict) else {}, dir_param)
        return self._send(200, {"code": 0, "id": t["id"], "name": t["name"],
                                "file": t["final"], "dup": dup})

    def do_DELETE(self):
        u = urlparse(self.path)
        q = parse_qs(u.query, encoding="utf-8", errors="replace")
        path = u.path.rstrip("/") or "/"
        prefix = "/api/tasks/"
        if not path.startswith(prefix):
            return self._send(404, {"code": 1, "msg": "not found"})
        task_id = unquote(path[len(prefix):]).strip("/")
        if not task_id:
            return self._send(400, {"code": 1, "msg": "缺少任务 id"})
        files = (q.get("files", ["0"])[0] or "").lower() in ("1", "true", "yes")
        if not delete_task(task_id, files):
            return self._send(404, {"code": 1, "msg": "任务不存在"})
        return self._send(200, {"code": 0, "id": task_id, "files": files})


def main():
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(LOG_DIR, exist_ok=True)
    os.makedirs(CONF["download_dir"], exist_ok=True)
    load_tasks()
    migrate_legacy_artifacts()
    backfill_resolutions()
    for _ in range(max(1, int(CONF.get("workers") or 1))):
        threading.Thread(target=worker, daemon=True).start()
    print("%s 启动，端口 %d，下载根目录 %s，并发 %d，前端 /"
          % (now_str(), int(CONF["port"]), CONF["download_dir"],
             int(CONF.get("workers") or 1)), flush=True)
    ThreadingHTTPServer(("0.0.0.0", int(CONF["port"])), Handler).serve_forever()


if __name__ == "__main__":
    main()
