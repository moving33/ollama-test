# app.py
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from pydantic import BaseModel
from typing import Set, List , Optional
import asyncio, time, re

app = FastAPI()

OLLAMA_URL = "http://localhost:11434/api/generate"  # Docker 포트 매핑 그대로

# ----- 연결 관리 -----
class ConnectionManager:
    def __init__(self):
        self.active: Set[WebSocket] = set()

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.active.add(ws)
        # 연결 직후 준비 신호
        await ws.send_json({"type": "ready", "ts": time.time()})

    def disconnect(self, ws: WebSocket):
        self.active.discard(ws)

    async def broadcast(self, message: dict):
        dead: List[WebSocket] = []
        for ws in list(self.active):
            try:
                await ws.send_json(message)
            except Exception:
                dead.append(ws)
        for d in dead:
            self.active.discard(d)
        print(f"[BROADCAST] to={len(self.active)} msg={message}")

manager = ConnectionManager()

# ----- 단순 좌표 추출 (정규식 폴백) -----
coord_re = re.compile(r'(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)')

class IngestReq(BaseModel):
    text: str
    force_llm: Optional[bool] = False  # ← 추가 (기본 False)

def valid_latlon(lat: float, lon: float) -> bool:
    return -90 <= lat <= 90 and -180 <= lon <= 180


async def extract_with_llm(text: str) -> dict:
    """
    Ollama(로컬 LLM) 호출로 좌표 JSON 추출.
    - 출력은 반드시 JSON 문자열이어야 하며, 서버에서 유효성 검증.
    """
    prompt = f"""
너는 좌표 추출기다. 아래 규칙을 지켜라.
1) 반드시 JSON으로만 답한다. 추가 텍스트 금지.
2) 스키마: {{"lat": number, "lon": number, "label": string, "confidence": number}}
3) 위도는 -90~90, 경도는 -180~180. 불확실하면 confidence=0.0로.
입력: "{text}"
"""
    payload = {
        "model": "llama3.1:8b",
        "prompt": prompt,
        "format": "json",
        "stream": False,
        # "temperature": 0.1, "top_p": 0.9   # 필요 시 고정
    }
    async with httpx.AsyncClient(timeout=60) as client:
        r = await client.post(OLLAMA_URL, json=payload)
        r.raise_for_status()
        data = r.json()
        try:
            j = json.loads(data.get("response", "{}"))
        except json.JSONDecodeError:
            j = {}
        return j

# Simple test 활용 
# @app.post("/ingest")
# async def ingest(req: IngestReq):
#     m = coord_re.search(req.text)
#     if not m:
#         return {"ok": False, "reason": "no_valid_coordinate"}
#     lat, lon = float(m.group(1)), float(m.group(2))
#     if not valid_latlon(lat, lon):
#         return {"ok": False, "reason": "invalid_range"}
#     evt = {
#         "id": f"evt-{int(time.time()*1000)}",
#         "lat": lat, "lon": lon,
#         "label": req.text,
#         "confidence": 1.0,
#         "ts": time.time()
#     }
#     await manager.broadcast(evt)
#     return {"ok": True, "by": "regex", "event": evt}


@app.post("/ingest")
async def ingest(req: IngestReq):
    # 1) 정규식(콤마 구분) 우선 처리 — 속도/지연 최소화
    if not req.force_llm:
        m = coord_re.search(req.text)
        if m:
            lat, lon = float(m.group(1)), float(m.group(2))
            if valid_latlon(lat, lon):
                evt = {
                    "id": f"evt-{int(time.time()*1000)}",
                    "lat": lat, "lon": lon,
                    "label": req.text, "confidence": 1.0,
                    "ts": time.time()
                }
                await manager.broadcast(evt)
                return {"ok": True, "by": "regex", "event": evt}

    # 2) LLM 폴백 (또는 force_llm=true 일 때)
    j = await extract_with_llm(req.text)
    lat, lon = j.get("lat"), j.get("lon")
    if isinstance(lat, (int, float)) and isinstance(lon, (int, float)) and valid_latlon(lat, lon):
        evt = {
            "id": f"evt-{int(time.time()*1000)}",
            "lat": float(lat), "lon": float(lon),
            "label": j.get("label", req.text),
            "confidence": float(j.get("confidence", 0.0)),
            "ts": time.time()
        }
        await manager.broadcast(evt)
        return {"ok": True, "by": "llm", "event": evt}

    return {"ok": False, "reason": "no_valid_coordinate"}

# ----- WebSocket: /ws 와 /ws/ 모두 허용, 수신대기 없이 유휴 유지 -----
async def _ws_handler(ws: WebSocket):
    await manager.connect(ws)               # 여기서 {"type":"ready"} 전송
    try:
        while True:
            await asyncio.sleep(60)         # 아무 메시지 없이도 연결 유지
    except WebSocketDisconnect:
        manager.disconnect(ws)

@app.websocket("/ws")
async def ws_no_slash(ws: WebSocket):
    await _ws_handler(ws)

@app.websocket("/ws/")
async def ws_with_slash(ws: WebSocket):
    await _ws_handler(ws)

# 디버그: 현재 접속자 수
@app.get("/_clients")
def clients_count():
    return {"clients": len(manager.active)}
