# main.py
import os
import time
import uuid
import asyncio
from typing import Dict, Set, Optional, Any, List
from dataclasses import dataclass, asdict

import aiofiles
from fastapi import FastAPI, UploadFile, File, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.responses import FileResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

# -----------------------
# Config & helpers
# -----------------------
UPLOAD_DIR = "uploads"
os.makedirs(UPLOAD_DIR, exist_ok=True)

def make_id() -> str:
    return str(uuid.uuid4())[:8]

def now_ms() -> int:
    return int(time.time() * 1000)

# -----------------------
# Data models
# -----------------------
@dataclass
class User:
    user_id: str
    nickname: str
    ws: WebSocket              # stored in-memory for sending messages
    is_host: bool = False
    joined_at: int = 0

    def serialize(self) -> Dict[str, Any]:
        # Do not include ws in serialized payloads
        return {
            "user_id": self.user_id,
            "nickname": self.nickname,
            "is_host": self.is_host,
            "joined_at": self.joined_at,
        }

class RoomState(BaseModel):
    current_song: Optional[str] = None   # filename or song id
    position: float = 0.0                # seconds
    playing: bool = False
    host_id: Optional[str] = None
    updated_at: Optional[int] = None     # ms

# -----------------------
# In-memory storage
# -----------------------
# rooms_users: room_id -> user_id -> User
rooms_users: Dict[str, Dict[str, User]] = {}

# rooms_sockets: room_id -> set(WebSocket)  (maintained for convenience)
rooms_sockets: Dict[str, Set[WebSocket]] = {}

# locks per room to avoid race conditions
room_locks: Dict[str, asyncio.Lock] = {}

# playlists: room_id -> list of filenames (strings)
playlists: Dict[str, List[str]] = {}

# room states: room_id -> RoomState
room_states: Dict[str, RoomState] = {}

# -----------------------
# FastAPI app + CORS
# -----------------------
app = FastAPI(title="Collaborative Music Sync Backend")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # for production replace with specific origins
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# -----------------------
# Utility broadcast helpers
# -----------------------
async def get_lock(room_id: str) -> asyncio.Lock:
    if room_id not in room_locks:
        room_locks[room_id] = asyncio.Lock()
    return room_locks[room_id]

async def broadcast_json(room_id: str, message: dict, exclude_ws: Optional[WebSocket] = None):
    """Send JSON message to all sockets in a room (except exclude_ws)."""
    conns = list(rooms_sockets.get(room_id, set()))
    for conn in conns:
        if conn == exclude_ws:
            continue
        try:
            await conn.send_json(message)
        except Exception:
            # ignore send errors; cleanup will occur on disconnect
            pass

async def broadcast_user_list(room_id: str):
    users = [u.serialize() for u in rooms_users.get(room_id, {}).values()]
    payload = {"type": "user_list", "users": users}
    await broadcast_json(room_id, payload)

# -----------------------
# REST endpoints
# -----------------------

@app.post("/create_room")
async def create_room():
    room_id = make_id()
    rooms_users[room_id] = {}
    rooms_sockets[room_id] = set()
    playlists[room_id] = []
    room_states[room_id] = RoomState()
    room_locks[room_id] = asyncio.Lock()
    return {"room_id": room_id}

@app.get("/rooms/{room_id}")
async def get_room_info(room_id: str):
    if room_id not in room_states:
        raise HTTPException(status_code=404, detail="Room not found")
    state = room_states[room_id]
    users = [u.serialize() for u in rooms_users.get(room_id, {}).values()]
    playlist = playlists.get(room_id, [])
    return {
        "room_id": room_id,
        "state": state.dict(),
        "users": users,
        "playlist": playlist,
    }

@app.get("/rooms/{room_id}/users")
async def get_users(room_id: str):
    if room_id not in rooms_users:
        raise HTTPException(status_code=404, detail="Room not found")
    return {"users": [u.serialize() for u in rooms_users[room_id].values()]}

@app.get("/rooms/{room_id}/playlist")
async def get_playlist(room_id: str):
    if room_id not in playlists:
        raise HTTPException(status_code=404, detail="Room not found")
    return {"playlist": playlists[room_id]}

# -----------------------
# Playlist endpoints (multiple songs per room)
# -----------------------
@app.post("/rooms/{room_id}/songs")
async def upload_song(room_id: str, file: UploadFile = File(...)):
    """
    Upload a song into a room's playlist.
    Saves the file as: {room_id}__{uniqueid}{ext}
    Returns filename to be used for download and room state.
    """
    if room_id not in playlists:
        raise HTTPException(status_code=404, detail="Room not found")

    ext = os.path.splitext(file.filename)[1]
    fname = f"{room_id}__{make_id()}{ext}"
    save_path = os.path.join(UPLOAD_DIR, fname)

    async with aiofiles.open(save_path, "wb") as out_file:
        content = await file.read()
        await out_file.write(content)

    playlists[room_id].append(fname)
    # Broadcast playlist update
    await broadcast_json(room_id, {"type": "playlist_updated", "playlist": playlists[room_id]})
    return {"filename": fname}

@app.get("/rooms/{room_id}/download/{filename}")
async def download_song(room_id: str, filename: str):
    # ensure the file is in the room's playlist
    if room_id not in playlists or filename not in playlists[room_id]:
        raise HTTPException(status_code=404, detail="File not found in room playlist")
    path = os.path.join(UPLOAD_DIR, filename)
    if not os.path.exists(path):
        raise HTTPException(status_code=404, detail="File not found on server")
    # attempt to guess media type from ext; default to audio/mpeg
    return FileResponse(path, media_type="audio/mpeg", filename=filename)

@app.delete("/rooms/{room_id}/songs/{filename}")
async def delete_song(room_id: str, filename: str):
    if room_id not in playlists or filename not in playlists[room_id]:
        raise HTTPException(status_code=404, detail="File not found in room playlist")
    path = os.path.join(UPLOAD_DIR, filename)
    try:
        if os.path.exists(path):
            os.remove(path)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Unable to delete file: {e}")
    playlists[room_id].remove(filename)
    # if deleted file was current_song, clear it
    state = room_states.get(room_id)
    if state and state.current_song == filename:
        state.current_song = None
        state.playing = False
        state.position = 0.0
        state.host_id = None
        state.updated_at = now_ms()
    await broadcast_json(room_id, {"type": "playlist_updated", "playlist": playlists[room_id]})
    await broadcast_json(room_id, {"type": "room_state", "state": room_states.get(room_id).dict() if room_states.get(room_id) else {}})
    return {"detail": "deleted"}

# -----------------------
# Backwards-compatible single-file upload/download endpoints (kept for compatibility)
# If a client uses old single-file-per-room endpoints, we map them to new playlist system.
# -----------------------
@app.post("/upload/{room_id}")
async def upload_song_legacy(room_id: str, file: UploadFile = File(...)):
    if room_id not in playlists:
        raise HTTPException(status_code=404, detail="Room not found")
    # save as {room_id}__legacy__{id}{ext}
    ext = os.path.splitext(file.filename)[1]
    fname = f"{room_id}__legacy__{make_id()}{ext}"
    save_path = os.path.join(UPLOAD_DIR, fname)
    async with aiofiles.open(save_path, "wb") as out_file:
        content = await file.read()
        await out_file.write(content)
    # replace playlist with single file for backwards semantics OR append? we'll append.
    playlists[room_id].append(fname)
    await broadcast_json(room_id, {"type": "playlist_updated", "playlist": playlists[room_id]})
    return {"filename": fname}

@app.get("/download/{room_id}")
async def download_song_legacy(room_id: str):
    # return the first file in playlist that starts with room_id or legacy prefix
    for fname in playlists.get(room_id, []):
        if fname.startswith(room_id):
            path = os.path.join(UPLOAD_DIR, fname)
            if os.path.exists(path):
                return FileResponse(path, media_type="audio/mpeg", filename=fname)
    raise HTTPException(status_code=404, detail="No file for this room")

# -----------------------
# WebSocket endpoint (core sync + chat + user tracking)
# Expected incoming JSON messages (examples):
# - {"type": "join", "nickname": "Alice", "user_id": optional}
# - {"type": "host_announce", "user_id": "..."}
# - {"type": "play", "position": 12.3, "user_id": "..."}
# - {"type": "pause", "position": 15.0, "user_id": "..."}
# - {"type": "seek", "position": 30.0, "user_id": "..."}
# - {"type": "sync_update", "position": 10.1, "user_id": "..."}
# - {"type": "chat", "message": "hello", "user_id": "..."}
# - {"type": "set_current_song", "filename": "...", "user_id": "..."}
# - {"type": "leave", "user_id": "..."}  (optional; server will handle disconnects)
# -----------------------
@app.websocket("/ws/{room_id}")
async def websocket_endpoint(websocket: WebSocket, room_id: str):
    await websocket.accept()

    # ensure room exists
    if room_id not in rooms_users:
        # create room on the fly if needed (compatible with create_room)
        rooms_users[room_id] = {}
        rooms_sockets[room_id] = set()
        playlists[room_id] = []
        room_states[room_id] = RoomState()
        room_locks[room_id] = asyncio.Lock()

    # register websocket
    rooms_sockets[room_id].add(websocket)

    # We don't yet have a user entry until client sends "join"
    user_obj: Optional[User] = None

    try:
        while True:
            data = await websocket.receive_json()
            mtype = data.get("type")

            # --- Join handling ---
            if mtype == "join":
                nickname = data.get("nickname", "anon")
                client_supplied_id = data.get("user_id")
                user_id = client_supplied_id if client_supplied_id else make_id()
                joined_at = now_ms()
                is_host = False
                # If client wants to become host, client can send host_announce after join
                user_obj = User(user_id=user_id, nickname=nickname, ws=websocket, is_host=is_host, joined_at=joined_at)
                # store
                async with await get_lock(room_id):
                    rooms_users[room_id][user_id] = user_obj
                # respond to the joining client with assigned user_id and room info
                await websocket.send_json({
                    "type": "joined",
                    "user": user_obj.serialize(),
                    "room_state": room_states.get(room_id).dict() if room_states.get(room_id) else {},
                    "playlist": playlists.get(room_id, [])
                })
                # broadcast user list to others
                await broadcast_user_list(room_id)
                await broadcast_json(room_id, {"type": "user_joined", "user": user_obj.serialize()}, exclude_ws=websocket)
                continue

            # --- Host announce ---
            if mtype == "host_announce":
                announcer = data.get("user_id")
                async with await get_lock(room_id):
                    # mark host in users
                    if announcer in rooms_users[room_id]:
                        # clear previous host
                        for u in rooms_users[room_id].values():
                            u.is_host = (u.user_id == announcer)
                        # update room state
                        room_states[room_id].host_id = announcer
                        room_states[room_id].updated_at = now_ms()
                        await broadcast_json(room_id, {"type": "host_update", "host_id": announcer})
                        await broadcast_user_list(room_id)
                continue

            # --- Chat message ---
            if mtype == "chat":
                chat_msg = {
                    "type": "chat",
                    "user_id": data.get("user_id"),
                    "nickname": data.get("nickname"),
                    "message": data.get("message"),
                    "ts": now_ms(),
                }
                await broadcast_json(room_id, chat_msg)
                continue

            # --- Playback / Sync related events ---
            if mtype in ("play", "pause", "seek", "sync_update"):
                # update room state accordingly
                async with await get_lock(room_id):
                    state = room_states.get(room_id)
                    if not state:
                        state = RoomState()
                        room_states[room_id] = state

                    if mtype == "play":
                        state.playing = True
                        state.position = float(data.get("position", 0.0))
                    elif mtype == "pause":
                        state.playing = False
                        state.position = float(data.get("position", state.position or 0.0))
                    elif mtype == "seek":
                        state.position = float(data.get("position", state.position or 0.0))
                    elif mtype == "sync_update":
                        # sync_update may include more complex data; we just update position & playing
                        state.position = float(data.get("position", state.position or 0.0))
                        state.playing = bool(data.get("playing", state.playing))
                    state.updated_at = now_ms()
                    # if message carries current_song, update that too
                    if data.get("current_song"):
                        state.current_song = data.get("current_song")
                # broadcast to all
                payload = {"type": "playback", "event": mtype, "position": state.position, "playing": state.playing, "server_time": now_ms(), "user_id": data.get("user_id")}
                await broadcast_json(room_id, payload)
                # also broadcast updated room state for clients that want canonical state
                await broadcast_json(room_id, {"type": "room_state", "state": room_states[room_id].dict()})
                continue

            # --- Set current song (explicit) ---
            if mtype == "set_current_song":
                filename = data.get("filename")
                async with await get_lock(room_id):
                    state = room_states.get(room_id) or RoomState()
                    state.current_song = filename
                    state.position = float(data.get("position", 0.0))
                    state.playing = bool(data.get("playing", False))
                    state.updated_at = now_ms()
                    room_states[room_id] = state
                await broadcast_json(room_id, {"type": "room_state", "state": room_states[room_id].dict()})
                continue

            # --- Request for room info (on-demand) ---
            if mtype == "get_room_info":
                await websocket.send_json({
                    "type": "room_info",
                    "room_id": room_id,
                    "state": room_states.get(room_id).dict() if room_states.get(room_id) else {},
                    "playlist": playlists.get(room_id, []),
                    "users": [u.serialize() for u in rooms_users.get(room_id, {}).values()]
                })
                continue

            # --- Leave (optional) ---
            if mtype == "leave":
                leaving_id = data.get("user_id")
                if leaving_id and leaving_id in rooms_users.get(room_id, {}):
                    async with await get_lock(room_id):
                        removed = rooms_users[room_id].pop(leaving_id, None)
                        # if host left, clear host
                        if removed and removed.is_host:
                            if room_states.get(room_id):
                                room_states[room_id].host_id = None
                                room_states[room_id].updated_at = now_ms()
                    await broadcast_user_list(room_id)
                    await broadcast_json(room_id, {"type": "user_left", "user_id": leaving_id})
                continue

            # --- Default: just broadcast raw message to others ---
            await broadcast_json(room_id, {"type": "message", "payload": data}, exclude_ws=websocket)

    except WebSocketDisconnect:
        # cleanup: remove from rooms_sockets
        rooms_sockets[room_id].discard(websocket)
        # find and remove the associated user entry (if any)
        removed_user_id = None
        for uid, u in list(rooms_users.get(room_id, {}).items()):
            if u.ws == websocket:
                removed_user_id = uid
                # if host left, clear host and notify
                was_host = u.is_host
                # remove
                async with await get_lock(room_id):
                    rooms_users[room_id].pop(uid, None)
                    if was_host and room_states.get(room_id):
                        room_states[room_id].host_id = None
                        room_states[room_id].updated_at = now_ms()
                await broadcast_user_list(room_id)
                await broadcast_json(room_id, {"type": "user_left", "user_id": uid})
                if was_host:
                    await broadcast_json(room_id, {"type": "host_update", "host_id": None})
                break

        # if no more sockets and users, cleanup room structures optionally
        if not rooms_sockets.get(room_id) and not rooms_users.get(room_id):
            # optional: keep playlist/state, or delete everything. We'll keep for now.
            pass

# -----------------------
# Run (development)
# -----------------------
if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
