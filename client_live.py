import asyncio
import json
import time
import argparse
import sys
from typing import Optional
import csv
import os

import httpx
import websockets
from websockets.exceptions import ConnectionClosed, InvalidStatus, InvalidURI
from pydantic import BaseModel, Field, ValidationError

class GeoEvent(BaseModel):
    id: str
    lat: float
    lon: float
    label: Optional[str] = Field(default="")
    confidence: Optional[float] = Field(default=1.0)
    ts: float

async def ws_consumer(ws_url: str,
                      queue: asyncio.Queue,
                      ready: asyncio.Event,
                      stop: asyncio.Event):
    """
    - 서버와 WS 연결 유지/재연결
    - 서버의 {"type":"ready"} 수신 시 ready.set()
    - GeoEvent JSON 수신 시 queue.put_nowait(evt)
    """
    backoff = 0.5
    while not stop.is_set():
        try:
            async with websockets.connect(ws_url) as ws:
                backoff = 0.5  # 성공 시 백오프 리셋
                while not stop.is_set():
                    msg = await ws.recv()  # 끊기면 예외
                    try:
                        data = json.loads(msg)
                    except json.JSONDecodeError:
                        continue
                    if isinstance(data, dict) and data.get("type") == "ready":
                        print("[WS] ready ACK received")
                        ready.set()
                        continue
                    try:
                        evt = GeoEvent(**data)
                        print(f"[WS] Received: id={evt.id} lat={evt.lat} lon={evt.lon} label='{evt.label}'")
                        queue.put_nowait(evt)
                    except ValidationError as e:
                        print(f"[WS] Invalid event payload: {data} | {e}")

        except (ConnectionClosed, OSError, InvalidStatus, InvalidURI) as e:
            print(f"[WS] disconnected/retry: {e}. Reconnecting in {backoff:.1f}s ...")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 3.0)  # 최대 3초

async def post_ingest(api_base: str, text: str):
    payload = {"text": text}
    async with httpx.AsyncClient(timeout=30) as client:
        r = await client.post(f"{api_base}/ingest", json=payload)
        r.raise_for_status()
        print(f"[HTTP] /ingest -> {r.status_code} {r.text}")
        return r.json()

def open_csv_writer(path: Optional[str]):
    if not path:
        return None, None
    exists = os.path.exists(path)
    f = open(path, "a", newline="", encoding="utf-8")
    w = csv.writer(f)
    if not exists:
        w.writerow(["id", "lat", "lon", "label", "confidence", "ts"])
    return f, w

async def main():
    p = argparse.ArgumentParser(description="Live WS client with optional ingest")
    p.add_argument("--api-base", default="http://127.0.0.1:8000")
    p.add_argument("--ws",       default="ws://127.0.0.1:8000/ws")
    p.add_argument("--ingest",   action="append", default=[], help="텍스트 보고 1건(여러 번 지정 가능)")
    p.add_argument("--ingest-file", type=str, help="한 줄당 한 건의 텍스트 보고가 담긴 파일")
    p.add_argument("--csv",      type=str, help="수신 이벤트를 CSV로 저장(추가 모드)")
    p.add_argument("--expected", type=int, default=0,
                   help="수신 후 종료할 이벤트 개수(0=무한)")
    p.add_argument("--ready-timeout", type=float, default=5.0,
                   help="ready ACK 대기 시간(초). 초과 시에도 계속 시도")
    args = p.parse_args()

    queue: asyncio.Queue = asyncio.Queue()
    ready = asyncio.Event()
    stop  = asyncio.Event()

    # WS 백그라운드 소비자
    consumer_task = asyncio.create_task(ws_consumer(args.ws, queue, ready, stop))

    # ready ACK 대기(선행 연결 보장)
    try:
        await asyncio.wait_for(ready.wait(), timeout=args.ready_timeout)
    except asyncio.TimeoutError:
        print("[WS] ready ACK timeout; continue anyway (재연결 로직이 유지 중)")

    # ingest 파일 병합
    ingest_texts = list(args.ingest or [])
    if args.ingest_file:
        try:
            with open(args.ingest_file, "r", encoding="utf-8") as f:
                for line in f:
                    t = line.strip()
                    if t and not t.startswith("#"):
                        ingest_texts.append(t)
        except FileNotFoundError:
            print(f"[WARN] ingest file not found: {args.ingest_file}")

    # 준비된 인입 텍스트 전송
    for t in ingest_texts:
        await post_ingest(args.api_base, t)
        await asyncio.sleep(0.2)

    # 수신 루프
    csv_file, csv_writer = open_csv_writer(args.csv)
    received = 0
    try:
        if args.expected and args.expected > 0:
            end = time.time() + 3600  # 넉넉한 상한
            while received < args.expected and time.time() < end:
                try:
                    evt: GeoEvent = await asyncio.wait_for(queue.get(), timeout=30)
                    received += 1
                    if csv_writer:
                        csv_writer.writerow([evt.id, evt.lat, evt.lon, evt.label, evt.confidence, evt.ts])
                except asyncio.TimeoutError:
                    pass
        else:
            # 무한 수신
            while True:
                evt: GeoEvent = await queue.get()
                if csv_writer:
                    csv_writer.writerow([evt.id, evt.lat, evt.lon, evt.label, evt.confidence, evt.ts])

    except KeyboardInterrupt:
        print("\n[INFO] Interrupted by user")
    finally:
        if csv_file:
            csv_file.close()
        stop.set()
        try:
            await asyncio.wait_for(consumer_task, timeout=2)
        except asyncio.TimeoutError:
            consumer_task.cancel()
        print(f"[RESULT] 종료")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as e:
        print(f"[FATAL] {e}", file=sys.stderr)
        sys.exit(1)

### test         
# 무한 수신만
# python client_live.py

# # 수신 + 테스트 인입 2건
# python client_live.py --ingest "남문 인근 37.12345,127.12345 5명 이동" --ingest "북문 서측 37.5201, 127.0223 수상자 2명"

# # 10건 수신 후 종료
# python client_live.py --expected 10

# # 수신 내용을 CSV로 저장
# python client_live.py --csv events.csv
