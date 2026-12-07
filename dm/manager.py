"""Ядро менеджера загрузок: очередь задач, ограничение скорости, состояние.

Каждая задача имеет собственный лимит скорости (суммарный на все свои
соединения) и число потоков. При threads > 1 и поддержке Range сервером
файл делится на сегменты, которые качаются параллельно; лимит и число
потоков можно менять на лету.
"""
import asyncio
import json
import math
import os
import re
import ssl
import time
import uuid
from pathlib import Path
from urllib.parse import unquote, urlparse

import httpx

CHUNK = 1 << 16  # 64 KiB
MIN_SEGMENTED = 1 << 20  # дробить на сегменты только файлы от 1 МБ
RATE_BATCH_SECONDS = 0.025  # набирать порцию примерно за 25 мс
_INVALID_FILENAME = re.compile(r'[<>:"/\\|?*\x00-\x1f]')


class RateLimiter:
    """Ток-бакет для одной задачи. rate == 0 — без ограничения."""

    def __init__(self, rate: int = 0):
        self.rate = max(0, int(rate))  # байт/с
        self.capacity = max(self.rate // 2, 1 << 16)
        self.tokens = float(self.capacity)
        self.updated = time.monotonic()
        self._lock = asyncio.Lock()

    def set_rate(self, rate: int) -> None:
        self.rate = max(0, int(rate))
        self.capacity = max(self.rate // 2, 1 << 16)
        self.tokens = min(self.tokens, self.capacity)

    async def take(self, want: int) -> int:
        """Дождаться разрешения скачать 1..want байт, вернуть разрешённое число."""
        while True:
            if self.rate <= 0:
                return want
            async with self._lock:
                rate = self.rate
                if rate <= 0:
                    return want
                now = time.monotonic()
                self.tokens = min(self.capacity,
                                  self.tokens + (now - self.updated) * rate)
                self.updated = now
                # Выдача по одному байту при исчерпанном бакете создаёт лишние
                # пробуждения цикла событий и мелкие записи на диск.
                batch = min(want, self.capacity, max(1, int(rate * RATE_BATCH_SECONDS)))
                if self.tokens >= batch:
                    take = min(want, int(self.tokens))
                    self.tokens -= take
                    return take
                wait = (batch - self.tokens) / rate
            await asyncio.sleep(min(wait, 0.1))


class Task:
    """Одна задача на загрузку."""

    def __init__(self, url: str):
        self.id = uuid.uuid4().hex[:8]
        self.url = url
        self.filename = ''
        self.path = ''
        self.status = 'queued'  # queued|downloading|paused|completed|error|canceled
        self.error = ''
        self.total = 0          # 0 = неизвестно
        self.done = 0
        self.speed = 0.0
        self.created = time.time()
        self.speed_limit = 0    # байт/с, 0 = без ограничений
        self.threads = 1        # параллельных HTTP-соединений
        self.limiter = RateLimiter()
        # сегменты для многопоточной загрузки: [{'start','end','done'}]
        self.segments: list[dict] = []
        self.accept_ranges = False
        self._pause = False
        self._cancel = False
        self._replan = False    # перераспределить сегменты под новое число потоков
        self._fail: Exception | None = None
        self._job = None
        self._deleting = False

    def snapshot(self) -> dict:
        return {
            'id': self.id,
            'url': self.url,
            'filename': self.filename,
            'path': self.path,
            'status': self.status,
            'error': self.error,
            'total': self.total,
            'done': self.done,
            'speed': round(self.speed, 1),
            'created': self.created,
            'speed_limit': self.speed_limit,
            'threads': self.threads,
            'segments': self.segments,
        }


class FileAlreadyExists(ValueError):
    """В папке загрузок уже занято целевое имя."""


class DownloadManager:
    def __init__(self, state_file: Path, download_dir: Path):
        self.state_file = state_file
        self.download_dir = Path(download_dir)
        self.settings = {'speed_limit': 0, 'max_concurrent': 3}
        self.tasks: dict[str, Task] = {}
        self.active = 0
        self.global_speed = 0.0
        # Windows хранит доверенные сертификаты прокси и антивирусов в системном хранилище.
        # Явно заданные SSL_CERT_FILE и SSL_CERT_DIR по-прежнему обрабатывает httpx.
        verify = True
        if os.name == 'nt' and not (os.environ.get('SSL_CERT_FILE') or os.environ.get('SSL_CERT_DIR')):
            verify = ssl.create_default_context()
        self.client = httpx.AsyncClient(
            timeout=httpx.Timeout(30.0, read=None),
            follow_redirects=True,
            verify=verify,
            headers={'User-Agent': 'DownloadManager/1.0'},
        )

    # ---------------------------------------------------------------- store
    def load(self) -> None:
        try:
            data = json.loads(self.state_file.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return
        for key in self.settings:
            if key in data.get('settings', {}):
                self.settings[key] = data['settings'][key]
        if data.get('download_dir'):
            self.download_dir = Path(data['download_dir'])
        for raw in data.get('tasks', []):
            task = Task(raw.get('url', ''))
            for key in ('id', 'filename', 'path', 'error', 'total', 'done',
                        'created', 'speed_limit', 'threads', 'accept_ranges'):
                if key in raw:
                    setattr(task, key, raw[key])
            task.segments = raw.get('segments') or []
            task.status = raw.get('status', 'paused')
            if task.status == 'downloading':  # прервано перезапуском сервера
                task.status = 'paused'
            if not task.filename and task.url:
                task.filename = self._filename_from_url(task.url)
            task.limiter.set_rate(task.speed_limit)
            self.tasks[task.id] = task

    def save(self) -> None:
        data = {
            'settings': self.settings,
            'download_dir': str(self.download_dir),
            'tasks': [t.snapshot() for t in self.tasks.values()],
        }
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_file.with_suffix('.tmp')
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1),
                       encoding='utf-8')
        tmp.replace(self.state_file)

    # ---------------------------------------------------------------- names
    @staticmethod
    def _filename_from_url(url: str) -> str:
        name = unquote(urlparse(url).path.rsplit('/', 1)[-1]).strip()
        name = _INVALID_FILENAME.sub('', name).rstrip('. ')
        return name or 'download'

    def _unique_path(self, filename: str) -> Path:
        base = self.download_dir / filename
        reserved = {path for task in self.tasks.values() if task.path
                    for path in (Path(task.path), Path(task.path + '.part'))}

        def available(path: Path) -> bool:
            part = Path(str(path) + '.part')
            return (path not in reserved and part not in reserved
                    and not path.exists() and not path.is_symlink()
                    and not part.exists() and not part.is_symlink())

        if available(base):
            return base
        stem, suffix = base.stem, base.suffix
        for i in range(1, 1000):
            cand = self.download_dir / f'{stem} ({i}){suffix}'
            if available(cand):
                return cand
        raise ValueError('Не удалось подобрать свободное имя файла')

    @staticmethod
    def _check_destination(path: Path) -> None:
        if path.exists() or path.is_symlink():
            raise FileAlreadyExists(f'Файл «{path.name}» уже существует в папке загрузок')

    # ---------------------------------------------------------------- tasks
    def add(self, url: str, speed_limit: int = 0, threads: int = 1) -> Task:
        url = url.strip()
        if not re.match(r'^https?://', url, re.I):
            raise ValueError('URL должен начинаться с http:// или https://')
        task = Task(url)
        task.filename = self._filename_from_url(url)
        self._check_destination(self.download_dir / task.filename)
        task.speed_limit = max(0, int(speed_limit))
        task.threads = max(1, min(16, int(threads)))
        task.limiter.set_rate(task.speed_limit)
        self.tasks[task.id] = task
        self._spawn(task)
        self.save()
        return task

    def set_params(self, task_id: str, speed_limit: int | None = None,
                   threads: int | None = None, queue_position: int | None = None) -> Task:
        """Изменить лимит, число потоков или позицию в очереди."""
        task = self._get(task_id)
        if task.status in ('completed', 'canceled'):
            raise ValueError('Задача уже завершена')
        if queue_position is not None:
            waiting = list(self._waiting())
            if task not in waiting:
                raise ValueError('Позицию можно менять только у ожидающей задачи')
            if not 1 <= queue_position <= len(waiting):
                raise ValueError(f'Укажите позицию от 1 до {len(waiting)}')
            waiting.remove(task)
            waiting.insert(queue_position - 1, task)
            # Порядок задач в файле состояния сохраняет порядок очереди.
            for queued in waiting:
                self.tasks[queued.id] = self.tasks.pop(queued.id)
        if speed_limit is not None:
            task.speed_limit = max(0, int(speed_limit))
            task.limiter.set_rate(task.speed_limit)
        if threads is not None:
            threads = max(1, min(16, int(threads)))
            if threads != task.threads:
                task.threads = threads
                if task.status == 'downloading' and task.segments:
                    task._replan = True
        self.save()
        return task

    def pause(self, task_id: str) -> None:
        task = self._get(task_id)
        if task.status in ('queued', 'downloading'):
            task._pause = True
        elif task.status == 'paused':
            raise ValueError('Задача уже на паузе')
        else:
            raise ValueError('Нельзя поставить на паузу')

    def resume(self, task_id: str) -> None:
        task = self._get(task_id)
        if task.status in ('paused', 'error'):
            task.status = 'queued'
            task.error = ''
            task._pause = False
            task._cancel = False
            task._fail = None
            self.tasks[task.id] = self.tasks.pop(task.id)
            self._spawn(task)
            self.save()
        elif task.status in ('queued', 'downloading'):
            raise ValueError('Задача уже загружается')
        else:
            raise ValueError('Нельзя продолжить загрузку')

    def cancel(self, task_id: str) -> None:
        task = self._get(task_id)
        if task.status in ('queued', 'downloading'):
            task._cancel = True
        elif task.status in ('paused', 'error'):
            task.status = 'canceled'
            self.save()
        else:
            raise ValueError('Нельзя отменить')

    async def delete(self, task_id: str, delete_file: bool = False) -> None:
        task = self._get(task_id)
        task._deleting = True
        try:
            if task._job and not task._job.done():
                task._cancel = True
                task._job.cancel()
                await asyncio.gather(task._job, return_exceptions=True)
                task.status = 'canceled'
            if delete_file and task.path:
                path = Path(task.path if task.status == 'completed' else task.path + '.part')
                try:
                    path.unlink(missing_ok=True)
                except OSError as exc:
                    self.save()
                    raise ValueError(f'Не удалось удалить файл «{path.name}»') from exc
            del self.tasks[task_id]
            self.save()
        finally:
            task._deleting = False

    def _get(self, task_id: str) -> Task:
        task = self.tasks.get(task_id)
        if not task:
            raise KeyError(task_id)
        if task._deleting:
            raise ValueError('Задача уже удаляется')
        return task

    # ------------------------------------------------------------ downloads
    def _waiting(self):
        return (task for task in self.tasks.values()
                if task.status == 'queued' and not (task._cancel or task._pause or task._deleting))

    def start_queued(self) -> None:
        for task in self._waiting():
            self._spawn(task)

    def _spawn(self, task: Task) -> None:
        task._job = asyncio.create_task(self._run(task))

    async def _run(self, task: Task) -> None:
        while not (task._cancel or task._pause) and (
            self.active >= self.settings['max_concurrent']
            or next(self._waiting(), None) is not task
        ):
            await asyncio.sleep(0.25)
        if task._cancel:
            task.status = 'canceled'
            self.save()
            return
        if task._pause:
            task._pause = False
            task.status = 'paused'
            self.save()
            return

        self.active += 1
        task._fail = None
        try:
            task.status = 'downloading'
            task.error = ''
            self.save()
            await self._download(task)
        except httpx.HTTPError as exc:
            if not (task._cancel or task._pause):
                task.status = 'error'
                task.error = f'{type(exc).__name__}: {exc}'[:300]
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            if not (task._cancel or task._pause):
                task.status = 'error'
                task.error = str(exc)[:300]
        finally:
            self.active -= 1

        if task._cancel:
            task.status = 'canceled'
        elif task._pause:
            task.status = 'paused'
        self.save()

    async def _download(self, task: Task) -> None:
        self.download_dir.mkdir(parents=True, exist_ok=True)
        self._check_destination(Path(task.path) if task.path else self.download_dir / task.filename)
        # при продолжении загрузки используем то же целевое имя
        dest = Path(task.path) if task.path else self._unique_path(task.filename)
        task.path = str(dest)
        part = Path(str(dest) + '.part')

        if not task.segments:
            # первая проба: обычный GET (или Range-докачка однопоточного режима)
            pos = part.stat().st_size if part.exists() else 0
            # В старом состоянии могли потеряться сегменты предварительно выделенного файла.
            if task.total and pos >= task.total:
                pos = 0
            headers = {'Range': f'bytes={pos}-'} if pos else {}
            task.done = pos
            async with self.client.stream('GET', task.url, headers=headers) as resp:
                resp.raise_for_status()
                if not (pos and resp.status_code == 206):
                    pos, task.done = 0, 0
                length = resp.headers.get('content-length')
                task.total = pos + int(length) if length else 0
                ranges_ok = resp.headers.get('accept-ranges', '') == 'bytes'
                if task.threads > 1 and ranges_ok and task.total >= pos + MIN_SEGMENTED:
                    task.accept_ranges = True
                    task.segments = [{'start': pos, 'end': task.total - 1, 'done': 0}]
                else:
                    task.accept_ranges = False
                    mode = 'ab' if pos else 'wb'
                    with open(part, mode) as f:
                        await self._stream_sequential(task, resp, f)

        if task.segments:  # многопоточный режим (старт или продолжение)
            while not (task._pause or task._cancel):
                self._replan_segments(task)
                task._replan = False
                await self._run_pool(task, part)
                if not task._replan:
                    break

        if task._pause or task._cancel:
            return
        if task.total and task.done < task.total:
            raise httpx.HTTPError('Файл загружен не полностью')
        self._check_destination(dest)
        part.replace(dest)
        task.status = 'completed'

    async def _stream_sequential(self, task: Task, resp, f) -> None:
        flush_at = task.done + (1 << 20)
        async for chunk in resp.aiter_bytes(CHUNK):
            offset, size = 0, len(chunk)
            while offset < size:
                if task._cancel or task._pause:
                    return
                n = await task.limiter.take(min(size - offset, CHUNK))
                f.write(chunk[offset:offset + n])
                offset += n
                task.done += n
            if task.done >= flush_at:
                f.flush()
                flush_at = task.done + (1 << 20)

    # ------------------------------------------------------- multi-connection
    def _replan_segments(self, task: Task) -> None:
        """Пересобрать недозагруженные диапазоны под текущее число потоков."""
        ranges = []
        for seg in task.segments:
            start = seg['start'] + seg['done']
            if start <= seg['end']:
                ranges.append((start, seg['end']))
        n = max(1, min(16, task.threads))
        work = sum(e - s + 1 for s, e in ranges)
        piece = max(CHUNK, (work + n - 1) // n)
        new = []
        for s, e in ranges:
            length = e - s + 1
            step = (length + max(1, math.ceil(length / piece)) - 1) // \
                max(1, math.ceil(length / piece))
            a = s
            while a <= e:
                b = min(e, a + step - 1)
                new.append({'start': a, 'end': b, 'done': 0})
                a = b + 1
        task.segments = new

    async def _run_pool(self, task: Task, part: Path) -> None:
        queue: asyncio.Queue[dict] = asyncio.Queue()
        for seg in task.segments:
            queue.put_nowait(seg)
        partial: list[dict] = []

        if not part.exists():
            part.touch()  # в сегментном режиме файл ещё не создан
        with open(part, 'r+b') as f:
            f.truncate(task.total)  # предвыделение под весь файл
            flock = asyncio.Lock()
            workers = [asyncio.create_task(
                self._seg_worker(task, f, flock, queue, partial))
                for _ in range(min(task.threads, max(1, queue.qsize())))]
            await asyncio.gather(*workers, return_exceptions=True)

        left = []
        while not queue.empty():
            try:
                left.append(queue.get_nowait())
            except asyncio.QueueEmpty:
                break
        task.segments = left + partial
        self.save()
        if task._fail:
            raise task._fail

    async def _seg_worker(self, task: Task, f, flock, queue, partial) -> None:
        while not (task._pause or task._cancel or task._replan or task._fail):
            try:
                seg = queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            if task._pause or task._cancel or task._replan or task._fail:
                partial.append(seg)
                return
            start, end = seg['start'], seg['end']
            headers = {'Range': f'bytes={start + seg["done"]}-{end}'}
            try:
                async with self.client.stream('GET', task.url,
                                              headers=headers) as resp:
                    if resp.status_code != 206:
                        resp.raise_for_status()
                        raise httpx.HTTPError('Сервер не вернул диапазон (Range)')
                    async for chunk in resp.aiter_bytes(CHUNK):
                        offset, size = 0, len(chunk)
                        while offset < size:
                            if (task._pause or task._cancel or
                                    task._replan or task._fail):
                                partial.append(seg)
                                return
                            n = await task.limiter.take(min(size - offset, CHUNK))
                            async with flock:
                                f.seek(start + seg['done'])
                                f.write(chunk[offset:offset + n])
                            offset += n
                            seg['done'] += n
                            task.done += n
                    if start + seg['done'] <= end:
                        raise httpx.HTTPError('Сервер вернул неполный диапазон')
            except Exception as exc:  # noqa: BLE001
                if start + seg['done'] <= end:
                    partial.append(seg)
                if not (task._cancel or task._pause):
                    task._fail = exc if isinstance(exc, httpx.HTTPError) \
                        else httpx.HTTPError(str(exc))

    # --------------------------------------------------------------- speed
    async def ticker_loop(self) -> None:
        """Раз в секунду пересчитывает скорость задач и общую."""
        prev: dict[str, int] = {}
        total_prev = 0
        speed_ema = 0.0
        while True:
            await asyncio.sleep(1.0)
            total = 0
            for task in self.tasks.values():
                delta = max(0, task.done - prev.get(task.id, 0))
                if task.status == 'downloading' and delta:
                    task.speed = delta if task.speed <= 0 \
                        else task.speed * 0.6 + delta * 0.4
                else:
                    task.speed = 0.0
                prev[task.id] = task.done
                total += task.done
            inst = max(0, total - total_prev)
            total_prev = total
            active = any(t.status == 'downloading' for t in self.tasks.values())
            if not active:
                speed_ema = 0.0
            elif inst:
                speed_ema = inst if speed_ema <= 0 \
                    else speed_ema * 0.6 + inst * 0.4
            self.global_speed = speed_ema

    # ---------------------------------------------------------------- api
    def state(self) -> dict:
        positions = {task.id: position for position, task in enumerate(self._waiting(), 1)}
        return {
            'settings': {'max_concurrent': self.settings['max_concurrent']},
            'download_dir': str(self.download_dir),
            'global_speed': round(self.global_speed),
            'tasks': [dict(t.snapshot(), queue_position=positions.get(t.id)) for t in
                      sorted(self.tasks.values(),
                             key=lambda t: t.created, reverse=True)],
        }

    def apply_settings(self, speed_limit: int | None = None,
                       max_concurrent: int | None = None) -> None:
        if max_concurrent is not None:
            self.settings['max_concurrent'] = max(1, min(16, int(max_concurrent)))
        if speed_limit is not None:  # новый лимит для всех незавершённых задач
            limit = max(0, int(speed_limit))
            self.settings['speed_limit'] = limit
            for task in self.tasks.values():
                if task.status not in ('completed', 'canceled'):
                    task.speed_limit = limit
                    task.limiter.set_rate(limit)
        self.save()
