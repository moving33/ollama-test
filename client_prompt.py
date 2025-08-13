import asyncio
import json
import time
import sys
from typing import Optional

import httpx
import websockets
from websockets.exceptions import ConnectionClosed, InvalidStatus, InvalidURI
from pydantic import BaseModel, Field, ValidationError

API_BASE_DEFAULT = "http://127.0.0.1:8000"
WS_URL_DEFAULT   = "ws://127.0.0.1:8000/ws"

# ---- 모델(서버 브로드캐스트 이벤트) ----
class GeoEvent(BaseModel):
    id: str
    lat: float
    lon: float
    label: Optional[str] = Field(default="")
    confidence: Optional[float] = Field(default=1.0)
    ts: float

# ---- 공용 유틸 ----
async def post_ingest(api_base: str, text: str, force_llm: bool = False):
    payload = {"text": text, "force_llm": force_llm}
    async with httpx.AsyncClient(timeout=30) as client:
        r = await client.post(f"{api_base}/ingest", json=payload)
        r.raise_for_status()
        return r.json()

async def ws_consumer(ws_url: str, ready_evt: asyncio.Event, stop_evt: asyncio.Event):
    """WS로 서버 이벤트를 지속 수신(자동 재연결)."""
    backoff = 0.5
    while not stop_evt.is_set():
        try:
            async with websockets.connect(ws_url) as ws:
                backoff = 0.5
                while not stop_evt.is_set():
                    msg = await ws.recv()
                    try:
                        data = json.loads(msg)
                    except json.JSONDecodeError:
                        continue

                    if isinstance(data, dict) and data.get("type") == "ready":
                        print("[WS] 연결 준비(ready) 수신")
                        ready_evt.set()
                        continue

                    # 좌표 이벤트
                    try:
                        evt = GeoEvent(**data)
                        ts_local = time.strftime("%H:%M:%S", time.localtime(evt.ts))
                        print(f"[WS] {ts_local} | {evt.lat:.6f},{evt.lon:.6f} | {evt.label} (conf={evt.confidence})")
                    except ValidationError as e:
                        print(f"[WS] 수신 형식 오류: {data} | {e}")

        except (ConnectionClosed, OSError, InvalidStatus, InvalidURI) as e:
            if stop_evt.is_set(): break
            print(f"[WS] 연결 끊김: {e} → {backoff:.1f}s 후 재연결")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 3.0)

# ---- 인터랙티브 프롬프트 루프 ----
async def prompt_loop(api_base: str, force_llm_default: bool, ready_evt: asyncio.Event, stop_evt: asyncio.Event):
    """
    표준입력에서 한 줄씩 읽어 /ingest 전송.
    명령:
      /llm on|off  : force_llm 토글
      /quit        : 종료
      /help        : 도움말
    그 외는 그대로 보고문으로 전송
    """
    force_llm = force_llm_default

    def ask() -> str:
        # 표준 입력(블로킹)을 스레드에서 실행
        return input("입력> ").strip()

    print("=== 인터랙티브 모드 ===")
    print("보고문을 입력하면 서버로 전송합니다. (명령: /llm on|off, /help, /quit)")
    if force_llm:
        print("※ 현재 force_llm = ON (LLM 경로 강제)")

    # ready를 잠깐 기다려 WS 구독 확정 (없어도 동작)
    try:
        await asyncio.wait_for(ready_evt.wait(), timeout=5.0)
    except asyncio.TimeoutError:
        print("[WS] ready 신호 대기 초과(계속 진행)")

    while not stop_evt.is_set():
        try:
            line = await asyncio.get_running_loop().run_in_executor(None, ask)
        except (EOFError, KeyboardInterrupt):
            break

        if not line:
            continue

        if line.startswith("/"):
            cmd = line[1:].strip().lower()
            if cmd in ("quit", "exit"):
                break
            if cmd.startswith("llm"):
                parts = cmd.split()
                if len(parts) == 2 and parts[1] in ("on","off"):
                    force_llm = (parts[1] == "on")
                    print(f"[CLI] force_llm = {force_llm}")
                else:
                    print("[CLI] 사용법: /llm on | /llm off")
                continue
            if cmd in ("help","?"):
                print("명령 목록:")
                print("  /llm on|off  : 정규식 대신 LLM 경로 강제 사용 여부")
                print("  /quit        : 종료")
                print("  /help        : 도움말")
                continue

        # 일반 텍스트 → /ingest
        try:
            resp = await post_ingest(api_base, line, force_llm=force_llm)
            if not resp.get("ok"):
                print(f"[HTTP] 실패: {resp}")
            else:
                by = resp.get("by","?")
                evt = resp.get("event",{})
                print(f"[HTTP] OK(by={by}) -> id={evt.get('id')} lat={evt.get('lat')} lon={evt.get('lon')}")
        except httpx.HTTPStatusError as he:
            print(f"[HTTP] 오류: {he} | body={getattr(he.response,'text','')}")
        except Exception as e:
            print(f"[HTTP] 예외: {e}")

    stop_evt.set()

# ---- main ----
async def main():
    # 인자(간단히 상수로; 필요시 argparse 추가 가능)
    api_base = API_BASE_DEFAULT
    ws_url   = WS_URL_DEFAULT
    force_llm_default = False  # True로 두면 항상 LLM 경로로

    ready_evt = asyncio.Event()
    stop_evt  = asyncio.Event()

    # WS 소비자 태스크 시작
    ws_task   = asyncio.create_task(ws_consumer(ws_url, ready_evt, stop_evt))
    # 프롬프트 입력 루프
    try:
        await prompt_loop(api_base, force_llm_default, ready_evt, stop_evt)
    finally:
        stop_evt.set()
        try:
            await asyncio.wait_for(ws_task, timeout=2)
        except asyncio.TimeoutError:
            ws_task.cancel()
        print("[CLI] 종료합니다.")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[CLI] Interrupted")
        sys.exit(0)
    except Exception as e:
        print(f"[FATAL] {e}", file=sys.stderr)
        sys.exit(1)
