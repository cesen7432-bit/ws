import asyncio
import uuid
import json
import os
import time
import logging
from datetime import datetime
from typing import Optional

import redis.asyncio as aioredis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from fastapi.responses import HTMLResponse, FileResponse
from fastapi.staticfiles import StaticFiles

# ─── Logging ──────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("ws_server")

# ─── App ──────────────────────────────────────────────────────────────────────

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

app = FastAPI(title="WS Multi-Canal")

# ─── Config via env ───────────────────────────────────────────────────────────

REDIS_URL      = os.getenv("REDIS_URL",      "redis://localhost:6379")
SESSION_TTL    = int(os.getenv("SESSION_TTL", "1800"))  # segundos (30 min)
RATE_LIMIT_MSG = int(os.getenv("RATE_LIMIT",  "10"))    # mensajes por ventana
RATE_LIMIT_WIN = float(os.getenv("RATE_WIN",  "1.0"))   # ventana en segundos

# ─── Redis ────────────────────────────────────────────────────────────────────

_redis: aioredis.Redis       = None
_pubsub_task: asyncio.Task   = None


def get_redis() -> aioredis.Redis:
    return _redis


# ─── Registro local de conexiones (por worker) ───────────────────────────────
#
#  Cada proceso worker mantiene solo SUS conexiones WebSocket activas.
#  La comunicación cross-worker se hace a través de Redis Pub/Sub.
#
class LocalRegistry:
    def __init__(self):
        self.chat:     dict[str, dict[str, WebSocket]] = {}  # room  → {token: ws}
        self.monitor:  dict[str, WebSocket]            = {}  # token → ws
        self.location: dict[str, dict[str, WebSocket]] = {}  # group → {token: ws}


registry = LocalRegistry()


# ─── Rate limiter (token bucket, en memoria por worker) ──────────────────────

class RateLimiter:
    """Limita a max_calls mensajes por ventana de tiempo, por token."""

    def __init__(self, max_calls: int, window: float):
        self.max_calls = max_calls
        self.window    = window
        self._log: dict[str, list[float]] = {}

    def is_allowed(self, key: str) -> bool:
        now   = time.monotonic()
        calls = [t for t in self._log.get(key, []) if now - t < self.window]
        if len(calls) >= self.max_calls:
            self._log[key] = calls
            return False
        calls.append(now)
        self._log[key] = calls
        return True

    def remove(self, key: str):
        self._log.pop(key, None)


rate_limiter = RateLimiter(RATE_LIMIT_MSG, RATE_LIMIT_WIN)


# ─── Helpers de envío ─────────────────────────────────────────────────────────

async def send_json(ws: WebSocket, **kwargs):
    try:
        await ws.send_text(json.dumps(kwargs, default=str))
    except Exception:
        pass


async def broadcast_local(connections: dict[str, WebSocket], payload: dict) -> list[str]:
    """
    Envía `payload` a todas las conexiones del dict de forma concurrente
    (asyncio.gather). Retorna la lista de tokens cuya conexión falló.
    """
    if not connections:
        return []

    raw     = json.dumps(payload, default=str)
    tokens  = list(connections.keys())
    results = await asyncio.gather(
        *[ws.send_text(raw) for ws in connections.values()],
        return_exceptions=True,
    )
    dead = [t for t, r in zip(tokens, results) if isinstance(r, Exception)]
    if dead:
        log.warning("broadcast_local: %d conexiones muertas eliminadas", len(dead))
    return dead


# ─── Sesiones en Redis ────────────────────────────────────────────────────────

async def get_or_create_session(token: Optional[str]) -> dict:
    r = get_redis()

    if token:
        raw = await r.hgetall(f"session:{token}")
        if raw:
            await r.expire(f"session:{token}", SESSION_TTL)
            log.debug("session: reconexion token=%s", token[:8])
            return {"token": token, **{k.decode(): v.decode() for k, v in raw.items()}}
        log.info("session: token no encontrado o expirado, creando nuevo")

    new_token = token or str(uuid.uuid4())
    now       = datetime.utcnow().isoformat()

    await r.hset(f"session:{new_token}", mapping={"created_at": now, "last_seen": now})
    await r.expire(f"session:{new_token}", SESSION_TTL)

    log.info("session: nueva sesion token=%s", new_token[:8])
    return {"token": new_token, "created_at": now, "last_seen": now}


async def touch_session(token: str):
    r   = get_redis()
    now = datetime.utcnow().isoformat()
    await r.hset(f"session:{token}", "last_seen", now)
    await r.expire(f"session:{token}", SESSION_TTL)


async def set_session_username(token: str, username: str):
    await get_redis().hset(f"session:{token}", "username", username)


async def get_session_username(token: str) -> str:
    val = await get_redis().hget(f"session:{token}", "username")
    return val.decode() if val else token[:8]


# ─── Ubicaciones en Redis ─────────────────────────────────────────────────────

async def save_location(group: str, token: str, location: dict):
    await get_redis().setex(
        f"loc:{group}:{token}", SESSION_TTL, json.dumps(location, default=str)
    )


async def get_location_snapshot(group: str) -> list[dict]:
    r    = get_redis()
    keys = await r.keys(f"loc:{group}:*")
    if not keys:
        return []
    values   = await r.mget(*keys)
    snapshot = []
    for key, val in zip(keys, values):
        if val:
            token = key.decode().rsplit(":", 1)[-1]
            snapshot.append({"token": token, **json.loads(val)})
    return snapshot


async def del_location(group: str, token: str):
    await get_redis().delete(f"loc:{group}:{token}")


# ─── Pub/Sub ──────────────────────────────────────────────────────────────────

async def publish(channel: str, payload: dict):
    await get_redis().publish(channel, json.dumps(payload, default=str))


async def pubsub_listener():
    """
    Tarea de fondo (una por worker): suscribe a todos los canales Redis
    y despacha los mensajes a las conexiones WebSocket locales.
    Usa su propia conexión Redis (decode_responses=True).
    """
    r  = await aioredis.from_url(REDIS_URL, decode_responses=True)
    ps = r.pubsub()
    await ps.psubscribe("chat:*", "monitor:*", "location:*")
    log.info("pubsub_listener: suscrito a chat:* monitor:* location:*")

    try:
        async for msg in ps.listen():
            if msg["type"] not in ("message", "pmessage"):
                continue

            channel: str = msg["channel"]

            try:
                payload: dict = json.loads(msg["data"])
            except Exception:
                log.warning("pubsub_listener: JSON invalido en canal %s", channel)
                continue

            # ── Chat ──────────────────────────────────────────────────────────
            if channel.startswith("chat:"):
                room  = channel[len("chat:"):]
                conns = dict(registry.chat.get(room, {}))
                dead  = await broadcast_local(conns, payload)
                for t in dead:
                    registry.chat.get(room, {}).pop(t, None)

            # ── Monitor ───────────────────────────────────────────────────────
            elif channel.startswith("monitor:"):
                conns = dict(registry.monitor)
                dead  = await broadcast_local(conns, payload)
                for t in dead:
                    registry.monitor.pop(t, None)

            # ── Location ──────────────────────────────────────────────────────
            elif channel.startswith("location:"):
                group  = channel[len("location:"):]
                sender = payload.get("token")
                # No reenviar al emisor
                conns  = {t: ws for t, ws in registry.location.get(group, {}).items()
                          if t != sender}
                dead   = await broadcast_local(conns, payload)
                for t in dead:
                    registry.location.get(group, {}).pop(t, None)

    except asyncio.CancelledError:
        log.info("pubsub_listener: tarea cancelada, cerrando conexion Redis")
    finally:
        await ps.punsubscribe()
        await r.aclose()


# ─── Startup / Shutdown ───────────────────────────────────────────────────────

@app.on_event("startup")
async def startup():
    global _redis, _pubsub_task
    _redis = await aioredis.from_url(REDIS_URL)

    # Verificar conexion a Redis
    try:
        await _redis.ping()
        log.info("startup: conexion Redis OK → %s", REDIS_URL)
    except Exception as e:
        log.error("startup: no se pudo conectar a Redis → %s", e)
        raise

    _pubsub_task = asyncio.create_task(pubsub_listener())
    log.info("startup: worker listo | rate_limit=%d msg/%.1fs", RATE_LIMIT_MSG, RATE_LIMIT_WIN)


@app.on_event("shutdown")
async def shutdown():
    global _pubsub_task, _redis

    if _pubsub_task and not _pubsub_task.done():
        _pubsub_task.cancel()
        try:
            await _pubsub_task
        except asyncio.CancelledError:
            pass

    if _redis:
        await _redis.aclose()

    log.info("shutdown: worker cerrado correctamente")


# ─── Canal: CHAT ──────────────────────────────────────────────────────────────
# wss://<host>/ws/chat?token=<token>&room=<sala>&username=<nombre>

@app.websocket("/ws/chat")
async def ws_chat(
    websocket: WebSocket,
    token:    Optional[str] = Query(default=None),
    room:     str           = Query(default="general"),
    username: Optional[str] = Query(default=None),
):
    await websocket.accept()

    session = await get_or_create_session(token)
    tok     = session["token"]

    if username:
        await set_session_username(tok, username)
    display = await get_session_username(tok)

    registry.chat.setdefault(room, {})[tok] = websocket
    log.info("chat: conectado username=%s room=%s token=%s", display, room, tok[:8])

    await send_json(websocket,
        type="init", channel="chat",
        token=tok, room=room, username=display,
    )
    await publish(f"chat:{room}", {
        "type": "user_joined", "channel": "chat",
        "room": room, "token": tok, "username": display,
        "ts": datetime.utcnow().isoformat(),
    })

    try:
        while True:
            raw = await websocket.receive_text()

            if not rate_limiter.is_allowed(tok):
                log.warning("chat: rate limit excedido token=%s room=%s", tok[:8], room)
                await send_json(websocket, type="error", detail="Rate limit excedido")
                continue

            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                payload = {"type": "message", "content": raw}

            msg_type = payload.get("type", "message")

            if msg_type == "message":
                await touch_session(tok)
                content = payload.get("content", "")
                log.debug("chat: mensaje room=%s from=%s len=%d", room, tok[:8], len(content))
                await publish(f"chat:{room}", {
                    "type": "message", "channel": "chat",
                    "room": room, "from": tok, "username": display,
                    "content": content,
                    "ts": datetime.utcnow().isoformat(),
                })

            elif msg_type == "ping":
                await touch_session(tok)
                await send_json(websocket, type="pong", ts=datetime.utcnow().isoformat())

            elif msg_type == "members":
                await send_json(websocket,
                    type="members", room=room,
                    members=list(registry.chat.get(room, {}).keys()),
                )

            else:
                log.warning("chat: tipo desconocido=%s token=%s", msg_type, tok[:8])
                await send_json(websocket, type="error", detail=f"Tipo desconocido: {msg_type}")

    except WebSocketDisconnect:
        registry.chat.get(room, {}).pop(tok, None)
        rate_limiter.remove(tok)
        log.info("chat: desconectado username=%s room=%s token=%s", display, room, tok[:8])
        await publish(f"chat:{room}", {
            "type": "user_left", "channel": "chat",
            "room": room, "token": tok, "username": display,
            "ts": datetime.utcnow().isoformat(),
        })


# ─── Canal: MONITOR ───────────────────────────────────────────────────────────
# wss://<host>/ws/monitor?token=<token>&role=subscriber|publisher

@app.websocket("/ws/monitor")
async def ws_monitor(
    websocket: WebSocket,
    token: Optional[str] = Query(default=None),
    role:  str           = Query(default="subscriber"),
):
    await websocket.accept()

    session = await get_or_create_session(token)
    tok     = session["token"]

    registry.monitor[tok] = websocket
    log.info("monitor: conectado token=%s role=%s total=%d", tok[:8], role, len(registry.monitor))

    await send_json(websocket,
        type="init", channel="monitor",
        token=tok, role=role,
        subscribers=len(registry.monitor),
    )

    try:
        while True:
            raw = await websocket.receive_text()

            if not rate_limiter.is_allowed(tok):
                log.warning("monitor: rate limit excedido token=%s", tok[:8])
                await send_json(websocket, type="error", detail="Rate limit excedido")
                continue

            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                await send_json(websocket, type="error", detail="JSON invalido")
                continue

            msg_type = payload.get("type", "metric")

            if msg_type == "metric":
                await touch_session(tok)
                log.debug("monitor: metrica from=%s keys=%s", tok[:8], list(payload.get("data", {}).keys()))
                await publish("monitor:all", {
                    "type": "metric", "channel": "monitor",
                    "from": tok,
                    "data": payload.get("data", {}),
                    "ts": datetime.utcnow().isoformat(),
                })

            elif msg_type == "alert":
                await touch_session(tok)
                level = payload.get("level", "info")
                log.warning("monitor: alerta level=%s from=%s msg=%s",
                            level, tok[:8], payload.get("message", ""))
                await publish("monitor:all", {
                    "type": "alert", "channel": "monitor",
                    "from": tok,
                    "level":   level,
                    "message": payload.get("message", ""),
                    "data":    payload.get("data", {}),
                    "ts": datetime.utcnow().isoformat(),
                })

            elif msg_type == "ping":
                await touch_session(tok)
                await send_json(websocket, type="pong", ts=datetime.utcnow().isoformat())

            elif msg_type == "status":
                await send_json(websocket,
                    type="status", channel="monitor",
                    subscribers=len(registry.monitor),
                    token=tok, role=role,
                )

            else:
                log.warning("monitor: tipo desconocido=%s token=%s", msg_type, tok[:8])
                await send_json(websocket, type="error", detail=f"Tipo desconocido: {msg_type}")

    except WebSocketDisconnect:
        registry.monitor.pop(tok, None)
        rate_limiter.remove(tok)
        log.info("monitor: desconectado token=%s role=%s", tok[:8], role)


# ─── Canal: LOCATION ──────────────────────────────────────────────────────────
# wss://<host>/ws/location?token=<token>&group=<grupo>

@app.websocket("/ws/location")
async def ws_location(
    websocket: WebSocket,
    token: Optional[str] = Query(default=None),
    group: str           = Query(default="default"),
):
    await websocket.accept()

    session = await get_or_create_session(token)
    tok     = session["token"]

    registry.location.setdefault(group, {})[tok] = websocket
    snapshot = await get_location_snapshot(group)

    log.info("location: conectado token=%s group=%s snapshot=%d", tok[:8], group, len(snapshot))

    await send_json(websocket,
        type="init", channel="location",
        token=tok, group=group, snapshot=snapshot,
    )

    try:
        while True:
            raw = await websocket.receive_text()

            if not rate_limiter.is_allowed(tok):
                log.warning("location: rate limit excedido token=%s group=%s", tok[:8], group)
                await send_json(websocket, type="error", detail="Rate limit excedido")
                continue

            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                await send_json(websocket, type="error", detail="JSON invalido")
                continue

            msg_type = payload.get("type", "location")

            if msg_type == "location":
                lat = payload.get("lat")
                lng = payload.get("lng")
                if lat is None or lng is None:
                    await send_json(websocket, type="error", detail="Faltan lat/lng")
                    continue

                await touch_session(tok)
                location = {
                    "lat":      lat,
                    "lng":      lng,
                    "accuracy": payload.get("accuracy"),
                    "speed":    payload.get("speed"),
                    "heading":  payload.get("heading"),
                    "altitude": payload.get("altitude"),
                    "ts":       datetime.utcnow().isoformat(),
                }
                log.debug("location: update token=%s group=%s lat=%.4f lng=%.4f",
                          tok[:8], group, lat, lng)
                await save_location(group, tok, location)
                await publish(f"location:{group}", {
                    "type": "location", "channel": "location",
                    "group": group, "token": tok,
                    **location,
                })
                await send_json(websocket, type="ack", ts=location["ts"])

            elif msg_type == "snapshot":
                snapshot = await get_location_snapshot(group)
                log.debug("location: snapshot solicitado group=%s count=%d", group, len(snapshot))
                await send_json(websocket,
                    type="snapshot", channel="location",
                    group=group, snapshot=snapshot,
                )

            elif msg_type == "ping":
                await touch_session(tok)
                await send_json(websocket, type="pong", ts=datetime.utcnow().isoformat())

            else:
                log.warning("location: tipo desconocido=%s token=%s", msg_type, tok[:8])
                await send_json(websocket, type="error", detail=f"Tipo desconocido: {msg_type}")

    except WebSocketDisconnect:
        registry.location.get(group, {}).pop(tok, None)
        rate_limiter.remove(tok)
        await del_location(group, tok)
        log.info("location: desconectado token=%s group=%s", tok[:8], group)
        await publish(f"location:{group}", {
            "type": "user_left", "channel": "location",
            "group": group, "token": tok,
            "ts": datetime.utcnow().isoformat(),
        })


# ─── REST ─────────────────────────────────────────────────────────────────────

@app.get("/status")
async def server_status():
    return {
        "chat": {
            room: list(members.keys())
            for room, members in registry.chat.items()
        },
        "monitor": {
            "subscribers": len(registry.monitor),
        },
        "location": {
            group: list(members.keys())
            for group, members in registry.location.items()
        },
    }


@app.get("/sessions")
async def list_sessions():
    r    = get_redis()
    keys = await r.keys("session:*")
    if not keys:
        return []
    result = []
    for key in keys:
        raw = await r.hgetall(key)
        if raw:
            token = key.decode().split(":", 1)[-1]
            result.append({"token": token, **{k.decode(): v.decode() for k, v in raw.items()}})
    return result


@app.get("/sessions/{token}")
async def get_session_info(token: str):
    raw = await get_redis().hgetall(f"session:{token}")
    if not raw:
        return {"error": "Sesion no encontrada"}
    return {k.decode(): v.decode() for k, v in raw.items()}


# ─── Archivos estáticos ───────────────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse)
async def index():
    path = os.path.join(BASE_DIR, "client.html")
    with open(path, "r", encoding="utf-8") as f:
        return f.read()


@app.get("/client.css")
async def client_css():
    return FileResponse(
        os.path.join(BASE_DIR, "client.css"),
        media_type="text/css",
    )
