import asyncio
import json
import time
from typing import Optional

import httpx
import websockets
from websockets.exceptions import ConnectionClosed, InvalidStatus, InvalidURI
from pydantic import BaseModel, Field, ValidationError

API_BASE = "http://127.0.0.1:8000"
WS_URL   = "ws://127.0.0.1:8000/ws"   # 서버와 정확히 일치

class GeoEvent(BaseModel):
    id: str
    lat: float
    lon: float
    label: Optional[str] = Field(default="")
    confidence: Optional[float] = Field(default=1.0)
    ts: float

async def ws_consumer(queue: asyncio.Queue, ready: asyncio.Event, stop: asyncio.Event):
    """
    - 서버와 WS 연결을 유지/재연결
    - 서버의 {"type":"ready"} 수신 시 ready.set()
    - GeoEvent JSON 수신 시 queue.put_nowait(evt)
    - stop.set() 되면 종료
    """
    backoff = 0.5
    while not stop.is_set():
        try:
            async with websockets.connect(WS_URL) as ws:
                # 연결 성공 시 백오프 리셋
                backoff = 0.5
                # 서버가 먼저 ready를 보내므로 별도 ping 불필요
                while not stop.is_set():
                    msg = await ws.recv()  # ConnectionClosed 시 예외 발생
                    try:
                        data = json.loads(msg)
                    except json.JSONDecodeError:
                        # 서버가 JSON이 아닌 텍스트를 보낼 일은 없음(방어)
                        continue
                    # ready ACK
                    if isinstance(data, dict) and data.get("type") == "ready":
                        print("[WS] ready ACK received")
                        ready.set()
                        continue
                    # 이벤트
                    try:
                        evt = GeoEvent(**data)
                        print(f"[WS] Received: id={evt.id} lat={evt.lat} lon={evt.lon} label='{evt.label}'")
                        queue.put_nowait(evt)
                    except ValidationError as e:
                        print(f"[WS] Invalid event payload: {data} | {e}")

        except (ConnectionClosed, OSError, InvalidStatus, InvalidURI) as e:
            # 연결 끊김 → 재연결
            print(f"[WS] disconnected/retry: {e}. Reconnecting in {backoff:.1f}s ...")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 3.0)  # 최대 3초

async def post_ingest(text: str):
    payload = {"text": text}
    async with httpx.AsyncClient(timeout=30) as client:
        r = await client.post(f"{API_BASE}/ingest", json=payload)
        r.raise_for_status()
        print(f"[HTTP] /ingest -> {r.status_code} {r.text}")
        return r.json()

async def main():
    # 공용 동기화 객체
    queue: asyncio.Queue = asyncio.Queue()
    ready = asyncio.Event()
    stop  = asyncio.Event()

    # WS 소비자 시작(백그라운드)
    consumer_task = asyncio.create_task(ws_consumer(queue, ready, stop))

    # ready 수신 대기 (최대 5초)
    try:
        await asyncio.wait_for(ready.wait(), timeout=5)
    except asyncio.TimeoutError:
        print("[WS] ready ACK timeout; continue anyway (재연결 로직이 유지 중)")

    # /ingest 테스트 2건 전송
    texts = [
        "남문 인근 37.12345,127.12345 5명 이동",
        "북문 서측 37.5201, 127.0223 수상자 2명"
    ]
    for t in texts:
        await post_ingest(t)
        await asyncio.sleep(0.2)

    # 이벤트 2건 수신 대기(최대 15초)
    received = []
    end = time.time() + 15
    while len(received) < 2 and time.time() < end:
        try:
            evt = await asyncio.wait_for(queue.get(), timeout=1.5)
            received.append(evt)
        except asyncio.TimeoutError:
            pass

    # 종료
    stop.set()
    try:
        await asyncio.wait_for(consumer_task, timeout=2)
    except asyncio.TimeoutError:
        consumer_task.cancel()

    print(f"[RESULT] 총 수신 이벤트: {len(received)}개")
    if not received:
        raise SystemExit(1)

if __name__ == "__main__":
    asyncio.run(main())
