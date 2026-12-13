"""
WebUI 任务调度器：把 core 中的下载函数包装成可排队、可取消、可实时推送进度的 Job。
"""

import asyncio
import dataclasses
import datetime
import itertools
import json
import os
import re
import time
from collections import deque
from typing import Any, Deque, Dict, List, Optional, Set

from core import (
    AppConfig,
    DownloadProgress,
    TaskResult,
    TwitterAPI,
    download_replies,
    download_search,
    download_tweet,
    download_user_media,
    download_user_profile,
    download_user_text,
)


JOB_TYPES = {
    'user_media': '用户媒体',
    'list_media': '列表成员媒体',
    'tweet': '单条推文',
    'search': '标签 / 搜索',
    'replies': '评论区',
    'user_text': '纯文本推文',
    'profile': '主页资料',
}

FINAL_STATUSES = ('done', 'partial', 'failed', 'cancelled')
_SEQ = itertools.count(1)  # 全局递增序号：前端据此丢弃过期的任务快照


def _split_targets(raw: Any) -> List[str]:
    if isinstance(raw, str):
        parts = raw.replace('\n', ',').replace('，', ',').split(',')
    elif isinstance(raw, list):
        parts = [str(x) for x in raw]
    else:
        parts = []
    return [p.strip() for p in parts if p and p.strip()]


@dataclasses.dataclass
class Job:
    id: str
    type: str
    params: Dict[str, Any]
    targets: List[str]
    config: AppConfig
    title: str = ''
    status: str = 'queued'  # queued | running | done | partial | failed | cancelled
    created_at: float = dataclasses.field(default_factory=time.time)
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    current_index: int = 0
    progress: Optional[Dict[str, Any]] = None
    results: List[Dict[str, Any]] = dataclasses.field(default_factory=list)
    error: str = ''
    logs: Deque[Dict[str, Any]] = dataclasses.field(default_factory=lambda: deque(maxlen=3000))
    cancel_event: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)
    runner: Optional[asyncio.Task] = None

    def totals(self) -> Dict[str, int]:
        t = {'downloaded': 0, 'skipped': 0, 'failed': 0, 'records': 0, 'api_calls': 0}
        for r in self.results:
            t['downloaded'] += r.get('downloaded', 0)
            t['skipped'] += r.get('skipped', 0)
            t['failed'] += r.get('failed', 0)
            t['records'] += r.get('records_count', 0)
            t['api_calls'] += r.get('api_calls', 0)
        if self.status == 'running' and self.progress and len(self.results) <= self.current_index:
            p = self.progress
            t['downloaded'] += p.get('downloaded', 0)
            t['skipped'] += p.get('skipped', 0)
            t['failed'] += p.get('failed', 0)
            t['records'] += p.get('items_found', 0)
            t['api_calls'] += p.get('api_calls', 0)
        return t

    def failed_targets(self) -> List[Dict[str, str]]:
        """失败（且非取消）的目标列表，供前端展示哪些用户 / 目标失败。"""
        out: List[Dict[str, str]] = []
        for r in self.results:
            if r.get('success'):
                continue
            err = r.get('error')
            if not err or err == '已取消':
                continue
            out.append({'target': str(r.get('target', '')), 'error': str(err)})
        return out

    def summary(self) -> Dict[str, Any]:
        return {
            'id': self.id,
            'seq': next(_SEQ),
            'type': self.type,
            'type_label': JOB_TYPES.get(self.type, self.type),
            'title': self.title,
            'params': self.params,
            'targets': self.targets,
            'failed_targets': self.failed_targets(),
            'status': self.status,
            'created_at': self.created_at,
            'started_at': self.started_at,
            'finished_at': self.finished_at,
            'current_index': self.current_index,
            'progress': self.progress,
            'results': self.results,
            'totals': self.totals(),
            'error': self.error,
            'cancel_requested': self.cancel_event.is_set(),
            'log_count': len(self.logs),
        }


class TaskManager:
    def __init__(self, max_parallel: int = 1):
        self.jobs: Dict[str, Job] = {}
        self._order: List[str] = []
        self._counter = itertools.count(1)
        self._sem = asyncio.Semaphore(max(1, max_parallel))
        self._subscribers: Set[asyncio.Queue] = set()
        self._dirty: Set[str] = set()
        self._pending_logs: Dict[str, List[Dict[str, Any]]] = {}
        self._flusher: Optional[asyncio.Task] = None

    # ------------------------------------------------------------------ pub/sub
    def start(self):
        if self._flusher is None:
            self._flusher = asyncio.create_task(self._flush_loop())

    async def stop(self):
        for job in self.jobs.values():
            job.cancel_event.set()
        if self._flusher:
            self._flusher.cancel()

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=1000)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue):
        self._subscribers.discard(q)

    def broadcast(self, event: str, data: Any):
        """对外暴露的推送入口（供 Scheduler 等外部组件复用）。"""
        self._broadcast(event, data)

    def _broadcast(self, event: str, data: Any):
        for q in list(self._subscribers):
            try:
                q.put_nowait((event, data))
            except asyncio.QueueFull:
                # 慢客户端：丢弃事件，前端可通过刷新获取快照
                pass

    async def _flush_loop(self):
        """节流推送：进度最多每 300ms 推一次，日志批量推送。"""
        while True:
            await asyncio.sleep(0.3)
            self._flush()

    def _flush(self):
        if self._pending_logs:
            pending, self._pending_logs = self._pending_logs, {}
            for job_id, lines in pending.items():
                self._broadcast('log', {'job_id': job_id, 'lines': lines})
        if self._dirty:
            dirty, self._dirty = self._dirty, set()
            for job_id in dirty:
                job = self.jobs.get(job_id)
                if job:
                    self._broadcast('job', job.summary())

    def _mark(self, job: Job, immediate: bool = False):
        self._dirty.add(job.id)
        if immediate:
            self._flush()

    def _log(self, job: Job, msg: str, level: str = 'info'):
        entry = {'t': time.time(), 'msg': str(msg), 'level': level}
        job.logs.append(entry)
        self._pending_logs.setdefault(job.id, []).append(entry)

    # ------------------------------------------------------------------ CRUD
    def list_jobs(self) -> List[Dict[str, Any]]:
        return [self.jobs[jid].summary() for jid in reversed(self._order) if jid in self.jobs]

    def get_logs(self, job_id: str, limit: int = 1000) -> List[Dict[str, Any]]:
        job = self.jobs.get(job_id)
        if not job:
            return []
        return list(job.logs)[-limit:]

    def prepare(self, job_type: str, params: Dict[str, Any]) -> tuple:
        """校验并规范化任务参数，返回 (params, targets)。不创建任务，供 Scheduler 复用。"""
        if job_type not in JOB_TYPES:
            raise ValueError(f'未知任务类型: {job_type}')

        params = dict(params or {})
        if job_type == 'search':
            tag = str(params.get('tag', '')).strip()
            flt = str(params.get('filter', '')).strip()
            if not tag and not flt:
                raise ValueError('标签和高级搜索条件不能同时为空')
            targets = [f'{tag} {flt}'.strip()]
        else:
            targets = _split_targets(params.get('targets'))
            if job_type in ('user_media', 'list_media', 'user_text', 'profile'):
                targets = [t.lstrip('@') for t in targets]
            if not targets:
                raise ValueError('请至少输入一个目标（用户名 / 推文链接）')

        # 去重但保持顺序；非搜索类型把规范化后的 targets 写回 params
        targets = list(dict.fromkeys(targets))
        if job_type != 'search':
            params['targets'] = targets
        return params, targets

    def create_job(self, job_type: str, params: Dict[str, Any], config: AppConfig) -> Job:
        params, targets = self.prepare(job_type, params)

        job_id = f'{next(self._counter):04d}'
        title = f'{JOB_TYPES[job_type]} · ' + (', '.join(targets[:3]) + (f' 等 {len(targets)} 个' if len(targets) > 3 else ''))
        job = Job(
            id=job_id,
            type=job_type,
            params=params,
            targets=targets,
            config=dataclasses.replace(config, users=list(config.users)),
            title=title,
        )
        self.jobs[job_id] = job
        self._order.append(job_id)
        job.runner = asyncio.create_task(self._run_job(job))
        self._log(job, f'任务已创建，共 {len(targets)} 个目标，等待执行…')
        self._mark(job, immediate=True)
        return job

    def cancel_job(self, job_id: str) -> bool:
        job = self.jobs.get(job_id)
        if not job or job.status in FINAL_STATUSES:
            return False
        job.cancel_event.set()
        self._log(job, '已请求取消，正在停止…', 'warn')
        self._mark(job, immediate=True)
        if job.status == 'queued' and job.runner:
            job.runner.cancel()
        else:
            asyncio.create_task(self._force_cancel_later(job))
        return True

    async def _force_cancel_later(self, job: Job, delay: float = 15.0):
        await asyncio.sleep(delay)
        if job.status == 'running' and job.runner and not job.runner.done():
            self._log(job, '任务未能及时响应取消信号，强制终止。', 'warn')
            job.runner.cancel()

    def remove_job(self, job_id: str) -> bool:
        job = self.jobs.get(job_id)
        if not job or job.status not in FINAL_STATUSES:
            return False
        del self.jobs[job_id]
        self._order = [j for j in self._order if j != job_id]
        self._broadcast('remove', {'id': job_id})
        return True

    def clear_finished(self) -> int:
        ids = [jid for jid, j in self.jobs.items() if j.status in FINAL_STATUSES]
        for jid in ids:
            self.remove_job(jid)
        return len(ids)

    def retry_job(self, job_id: str, config: AppConfig) -> Job:
        job = self.jobs.get(job_id)
        if not job:
            raise ValueError('任务不存在')
        params = dict(job.params)
        return self.create_job(job.type, params, config)

    def retry_failed(self, job_id: str, config: AppConfig) -> Job:
        """仅把已结束任务中的失败目标重新入队，保留原下载参数。"""
        job = self.jobs.get(job_id)
        if not job:
            raise ValueError('任务不存在')
        if job.status not in FINAL_STATUSES:
            raise ValueError('任务尚未结束')
        failed = job.failed_targets()
        if not failed:
            raise ValueError('没有可重试的失败项')
        params = dict(job.params)
        if job.type != 'search':
            params['targets'] = [item['target'] for item in failed]
        return self.create_job(job.type, params, config)

    # ------------------------------------------------------------------ runner
    async def _run_job(self, job: Job):
        try:
            async with self._sem:
                if job.cancel_event.is_set():
                    raise asyncio.CancelledError()
                job.status = 'running'
                job.started_at = time.time()
                self._mark(job, immediate=True)
                await self._execute(job)
        except asyncio.CancelledError:
            job.status = 'cancelled'
            self._log(job, '任务已取消。', 'warn')
        except Exception as e:  # noqa: BLE001
            job.status = 'failed'
            job.error = f'{type(e).__name__}: {e}'
            self._log(job, f'[异常] {job.error}', 'error')
        else:
            if job.cancel_event.is_set():
                job.status = 'cancelled'
            elif job.results and all(r.get('success') for r in job.results):
                job.status = 'done'
            elif any(r.get('success') for r in job.results):
                job.status = 'partial'
            else:
                job.status = 'failed'
                if not job.error:
                    errs = [r.get('error') for r in job.results if r.get('error')]
                    job.error = errs[0] if errs else '任务失败'
        finally:
            job.finished_at = time.time()
            if job.progress and job.progress.get('phase') not in ('done', 'error', 'cancelled'):
                job.progress['phase'] = 'cancelled' if job.status == 'cancelled' else job.progress.get('phase')
            t = job.totals()
            msg = (
                f'任务结束 [{job.status}] | 已下 {t["downloaded"]} | 跳过 {t["skipped"]} '
                f'| 失败 {t["failed"]} | 记录 {t["records"]} | API {t["api_calls"]}'
            )
            failed = job.failed_targets()
            if failed:
                names = [f['target'] for f in failed[:20]]
                suffix = f' | 失败用户: {", ".join(names)}'
                if len(failed) > 20:
                    suffix += f' 等 {len(failed)} 个'
                msg += suffix
            self._log(
                job,
                msg,
                'success' if job.status == 'done' else ('warn' if job.status in ('partial', 'cancelled') else 'error'),
            )
            self._mark(job, immediate=True)

    async def _execute(self, job: Job):
        cfg = job.config
        p = job.params

        cookie_str, ct0 = cfg.resolve_auth()
        api = TwitterAPI(
            cookie_str,
            ct0,
            proxy=cfg.resolved_proxy(),
            wait_on_rate_limit=cfg.wait_on_rate_limit,
        )

        def on_progress(prog: DownloadProgress):
            job.progress = prog.to_dict()
            self._mark(job)

        def on_log(msg: str):
            level = 'error' if '[错误]' in msg or '失败' in msg else ('warn' if '限流' in msg or '跳过' in msg else 'info')
            self._log(job, msg, level)

        common = dict(api=api, on_progress=on_progress, on_log=on_log, cancel_event=job.cancel_event)

        try:
            for idx, target in enumerate(job.targets):
                if job.cancel_event.is_set():
                    break
                job.current_index = idx
                job.progress = None
                self._log(job, f'—— [{idx + 1}/{len(job.targets)}] 开始处理: {target}')
                self._mark(job, immediate=True)

                try:
                    res = await self._run_one(job.type, cfg, target, p, common)
                except asyncio.CancelledError:
                    if job.cancel_event.is_set():
                        res = TaskResult(task=target, success=False, error='已取消')
                    else:
                        raise
                except Exception as e:  # noqa: BLE001 单个目标异常不影响后续目标
                    res = TaskResult(task=target, success=False, error=f'{type(e).__name__}: {e}')

                job.results.append({**res.to_dict(), 'target': target})
                if res.success:
                    self._log(
                        job,
                        f'完成 {target} | 已下 {res.downloaded} | 跳过 {res.skipped} | 失败 {res.failed} '
                        f'| 记录 {res.records_count} | 耗时 {res.elapsed_seconds}s',
                        'success',
                    )
                elif res.error and res.error != '已取消':
                    self._log(job, f'失败 {target}: {res.error}', 'error')
                self._mark(job, immediate=True)
        finally:
            await api.close()

    @staticmethod
    async def _run_one(job_type: str, cfg: AppConfig, target: str, p: Dict[str, Any], common: dict) -> TaskResult:
        def _tr():
            v = p.get('time_range')
            return None if v is None else str(v).strip()

        if job_type in ('user_media', 'list_media'):
            return await download_user_media(cfg, target, mode=p.get('mode') or None, time_range=_tr(), **common)
        if job_type == 'tweet':
            return await download_tweet(cfg, target, **common)
        if job_type == 'search':
            limit = int(p.get('limit') or 100)
            return await download_search(
                cfg,
                str(p.get('tag', '')).strip(),
                filter_query=str(p.get('filter', '')).strip(),
                search_mode=p.get('search_mode') or 'media',
                limit=max(1, limit),
                **common,
            )
        if job_type == 'replies':
            return await download_replies(
                cfg,
                target,
                time_range=_tr() or '',
                media_down=bool(p.get('media_down', True)),
                **common,
            )
        if job_type == 'user_text':
            return await download_user_text(
                cfg, target, time_range=_tr(), include_retweet=bool(p.get('include_retweet', False)), **common,
            )
        if job_type == 'profile':
            return await download_user_profile(cfg, target, **common)
        raise ValueError(f'未知任务类型: {job_type}')


# ======================================================================
# 定时任务调度器
# ======================================================================

_TIME_RE = re.compile(r'^(\d{1,2}):(\d{2})$')


def compute_next_run(schedule: Optional[Dict[str, Any]], now: Optional[datetime.datetime] = None) -> Optional[datetime.datetime]:
    """根据调度规则计算下一次执行时间（naive 本地时间）。已过期 / 无效返回 None。

    支持的 kind:
      - once:   {'at': 'YYYY-MM-DDTHH:MM'}  只执行一次
      - daily:  {'time': 'HH:MM'}           每天
      - weekly: {'weekday': 0..6, 'time'}   每周（0=周一 … 6=周日）
    """
    s = schedule or {}
    kind = s.get('kind')
    now = now or datetime.datetime.now()

    if kind == 'once':
        at = s.get('at')
        if not at:
            return None
        try:
            dt = datetime.datetime.fromisoformat(str(at).replace('Z', ''))
        except ValueError:
            return None
        return dt if dt > now else None

    m = _TIME_RE.match(str(s.get('time') or '').strip())
    if not m:
        return None
    hh, mm = int(m.group(1)), int(m.group(2))
    if not (0 <= hh <= 23 and 0 <= mm <= 59):
        return None

    if kind == 'daily':
        nxt = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if nxt <= now:
            nxt += datetime.timedelta(days=1)
        return nxt

    if kind == 'weekly':
        try:
            wd = int(s.get('weekday'))
        except (TypeError, ValueError):
            return None
        if not 0 <= wd <= 6:
            return None
        nxt = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        nxt += datetime.timedelta(days=(wd - now.weekday()) % 7)
        if nxt <= now:
            nxt += datetime.timedelta(days=7)
        return nxt

    return None


@dataclasses.dataclass
class ScheduleItem:
    id: str
    job_type: str
    params: Dict[str, Any]
    schedule: Dict[str, Any]
    enabled: bool = True
    next_run: Optional[datetime.datetime] = None
    last_run: Optional[float] = None
    created_at: float = dataclasses.field(default_factory=time.time)

    def to_dict(self) -> Dict[str, Any]:
        return {
            'id': self.id,
            'type': self.job_type,
            'params': self.params,
            'schedule': self.schedule,
            'enabled': self.enabled,
            'next_run': self.next_run.timestamp() if self.next_run else None,
            'last_run': self.last_run,
            'created_at': self.created_at,
        }


class Scheduler:
    """把任务按时间表自动加入队列；状态持久化到 JSON，重启后恢复。"""

    POLL_SECONDS = 15

    def __init__(self, manager: TaskManager, get_config, path: str):
        self.manager = manager
        self._get_config = get_config
        self._path = os.path.abspath(path)
        self._items: Dict[str, ScheduleItem] = {}
        self._order: List[str] = []
        self._counter = itertools.count(1)
        self._task: Optional[asyncio.Task] = None
        self._load()

    # ------------------------------------------------------------ persistence
    def _load(self):
        try:
            with open(self._path, 'r', encoding='utf-8') as f:
                data = json.load(f)
        except (FileNotFoundError, json.JSONDecodeError, OSError):
            return
        if not isinstance(data, list):
            return
        max_n = 0
        for raw in data:
            if not isinstance(raw, dict):
                continue
            try:
                sid = str(raw['id'])
                item = ScheduleItem(
                    id=sid,
                    job_type=str(raw['type']),
                    params=dict(raw.get('params') or {}),
                    schedule=dict(raw.get('schedule') or {}),
                    enabled=bool(raw.get('enabled', True)),
                    last_run=raw.get('last_run'),
                    created_at=raw.get('created_at') or time.time(),
                )
            except (KeyError, TypeError, ValueError):
                continue
            n = int(sid[1:]) if sid.startswith('s') and sid[1:].isdigit() else 0
            max_n = max(max_n, n)
            if item.enabled:
                nxt = compute_next_run(item.schedule)
                if nxt is None:
                    item.enabled = False  # 服务停机期间已过期
                else:
                    item.next_run = nxt
            self._items[sid] = item
            self._order.append(sid)
        if max_n:
            self._counter = itertools.count(max_n + 1)

    def _save(self):
        try:
            os.makedirs(os.path.dirname(self._path) or '.', exist_ok=True)
            tmp = self._path + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump(
                    [self._items[i].to_dict() for i in self._order if i in self._items],
                    f, ensure_ascii=False, indent=2,
                )
            os.replace(tmp, self._path)
        except OSError:
            pass

    def _changed(self):
        self._save()
        self.manager.broadcast('schedules', self.list_items())

    # --------------------------------------------------------------- public
    def list_items(self) -> List[Dict[str, Any]]:
        return [self._items[i].to_dict() for i in reversed(self._order) if i in self._items]

    def get(self, sid: str) -> Optional[Dict[str, Any]]:
        item = self._items.get(sid)
        return item.to_dict() if item else None

    def add(self, job_type: str, params: Dict[str, Any], schedule: Dict[str, Any]) -> Dict[str, Any]:
        prepared, _ = self.manager.prepare(job_type, params)
        nxt = compute_next_run(schedule)
        if nxt is None:
            raise ValueError('定时时间已过期或无效，请设置一个未来的时间')
        sid = f's{next(self._counter):04d}'
        item = ScheduleItem(
            id=sid,
            job_type=job_type,
            params=prepared,
            schedule=dict(schedule or {}),
            enabled=True,
            next_run=nxt,
        )
        self._items[sid] = item
        self._order.append(sid)
        self._changed()
        return item.to_dict()

    def remove(self, sid: str) -> bool:
        if sid not in self._items:
            return False
        del self._items[sid]
        self._order = [i for i in self._order if i != sid]
        self._changed()
        return True

    def toggle(self, sid: str) -> Dict[str, Any]:
        item = self._items.get(sid)
        if not item:
            raise KeyError(sid)
        if item.enabled:
            item.enabled = False
            item.next_run = None
        else:
            nxt = compute_next_run(item.schedule)
            if nxt is None:
                raise ValueError('该定时任务已过期，无法启用')
            item.enabled = True
            item.next_run = nxt
        self._changed()
        return item.to_dict()

    def run_now(self, sid: str) -> Dict[str, Any]:
        item = self._items.get(sid)
        if not item:
            raise KeyError(sid)
        return self._fire(item, manual=True)

    # --------------------------------------------------------------- firing
    def _fire(self, item: ScheduleItem, manual: bool = False) -> Dict[str, Any]:
        cfg = self._get_config()
        job = self.manager.create_job(item.job_type, dict(item.params), cfg)
        item.last_run = time.time()
        if not manual:
            if item.schedule.get('kind') == 'once':
                item.enabled = False
                item.next_run = None
            else:
                item.next_run = compute_next_run(item.schedule)
        self._changed()
        return job.summary()

    # ---------------------------------------------------------------- loop
    def start(self):
        if self._task is None:
            self._task = asyncio.create_task(self._loop())

    async def stop(self):
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _loop(self):
        while True:
            try:
                await asyncio.sleep(self.POLL_SECONDS)
                now = datetime.datetime.now()
                for sid in list(self._order):
                    item = self._items.get(sid)
                    if not item or not item.enabled or not item.next_run:
                        continue
                    if item.next_run <= now:
                        try:
                            self._fire(item, manual=False)
                        except Exception:  # noqa: BLE001 单次触发失败不中断调度循环
                            continue
            except asyncio.CancelledError:
                raise
