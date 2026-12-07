"""HTTP-слой менеджера загрузок (FastAPI) и раздача веб-интерфейса."""
import asyncio
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from .manager import DownloadManager, FileAlreadyExists

BASE = Path(__file__).resolve().parent
manager = DownloadManager(
    state_file=BASE / 'data' / 'state.json',
    download_dir=Path(os.environ.get('DM_DOWNLOAD_DIR', Path.cwd() / 'downloads')),
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    manager.load()
    manager.start_queued()
    ticker = asyncio.create_task(manager.ticker_loop())
    try:
        yield
    finally:
        ticker.cancel()
        await manager.client.aclose()


app = FastAPI(title='Download Manager', lifespan=lifespan)


class TaskIn(BaseModel):
    url: str
    speed_limit: int = 0     # байт/с, 0 = без ограничений
    threads: int = 1         # параллельных соединений


class TaskPatch(BaseModel):
    speed_limit: int | None = None
    threads: int | None = None
    queue_position: int | None = None


class SettingsIn(BaseModel):
    speed_limit: int | None = None     # байт/с, применить ко всем задачам
    max_concurrent: int | None = None


@app.get('/api/state')
async def get_state():
    return manager.state()


@app.post('/api/tasks')
async def add_task(body: TaskIn):
    try:
        task = manager.add(body.url, body.speed_limit, body.threads)
    except FileAlreadyExists as exc:
        raise HTTPException(409, str(exc))
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    return task.snapshot()


@app.patch('/api/tasks/{task_id}')
async def patch_task(task_id: str, body: TaskPatch):
    try:
        task = manager.set_params(task_id, body.speed_limit, body.threads, body.queue_position)
    except KeyError:
        raise HTTPException(404, 'Задача не найдена')
    except ValueError as exc:
        raise HTTPException(409, str(exc))
    return task.snapshot()


def _call(func, task_id: str):
    try:
        func(task_id)
    except KeyError:
        raise HTTPException(404, 'Задача не найдена')
    except ValueError as exc:
        raise HTTPException(409, str(exc))


@app.post('/api/tasks/{task_id}/pause')
async def pause_task(task_id: str):
    _call(manager.pause, task_id)


@app.post('/api/tasks/{task_id}/resume')
async def resume_task(task_id: str):
    _call(manager.resume, task_id)


@app.post('/api/tasks/{task_id}/cancel')
async def cancel_task(task_id: str):
    _call(manager.cancel, task_id)


@app.delete('/api/tasks/{task_id}')
async def delete_task(task_id: str, delete_file: bool = False):
    try:
        await manager.delete(task_id, delete_file)
    except KeyError:
        raise HTTPException(404, 'Задача не найдена')
    except ValueError as exc:
        raise HTTPException(409, str(exc))


@app.put('/api/settings')
async def put_settings(body: SettingsIn):
    manager.apply_settings(body.speed_limit, body.max_concurrent)
    return manager.state()['settings']


app.mount('/', StaticFiles(directory=BASE / 'static', html=True), name='static')
