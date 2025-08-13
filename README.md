# Ollama Test Project

로컬에서 **Ollama** 모델을 빠르게 테스트하고, REST API/CLI/SDK(Python·Node.js)로 호출하는 예제를 모아둔 저장소입니다. Windows/PowerShell 중심으로 설명하며, Linux·macOS에서도 동일하게 동작합니다.

## 주요 기능

- Ollama 로컬 서버 구동 및 모델 관리(pull/run/list)
- REST API 호출 예제(cURL, PowerShell)
- 스트리밍/논스트리밍 응답 처리
- Python/Node.js 최소 예제
- 프롬프트/시스템 프롬프트 템플릿
- 간단 벤치마크 및 트러블슈팅 가이드

---

## 요구사항

- **Ollama** (v0.1.46+ 권장)
- (선택) **Python 3.10+** / **Node.js 18+**
- Windows PowerShell 5.1+ 또는 PowerShell 7+

---

## 설치 및 준비

### 1) Ollama 설치

- Windows: https://ollama.com/download 에서 설치
- macOS: `brew install --cask ollama`
- Linux: 공식 문서 참고

설치 후 서비스 시작:
```powershell
# Windows PowerShell
ollama serve
```

다른 터미널에서 서버 상태 확인:
```powershell
Invoke-RestMethod -Uri http://localhost:11434/api/tags -Method GET
```

### 2) 모델 받기(예시)

경량 + 범용:
```powershell
ollama pull llama3.1:8b
```

한국어/다국어 성능 고려:
```powershell
ollama pull qwen2.5:7b
```

코딩 보조 용도:
```powershell
ollama pull codellama:7b
```

> GPU가 있다면 자동으로 활용됩니다. VRAM이 부족하면 더 작은 사이즈를 사용하세요.

---

## 프로젝트 구조

```
.
├─ examples/           # REST, Python, Node 예제 스니펫
├─ scripts/            # 유틸 스크립트(모델 태그 확인/간이 벤치 등)
├─ src/                # 필요시 확장용 소스
├─ tests/              # 간단 테스트 코드
└─ README.md
```

---

## 빠른 시작(REST)

### 1) 단발 응답 (non-stream)

**cURL**
```bash
curl http://localhost:11434/api/generate   -d '{
    "model": "llama3.1:8b",
    "prompt": "Explain the difference between concurrency and parallelism in one paragraph.",
    "stream": false
  }'
```

**PowerShell**
```powershell
$body = @{
  model  = "llama3.1:8b"
  prompt = "한국어로 L2 정규화와 L1 정규화의 차이를 간단히 비교해줘."
  stream = $false
} | ConvertTo-Json

Invoke-RestMethod -Uri "http://localhost:11434/api/generate" -Method POST -ContentType "application/json" -Body $body
```

### 2) 스트리밍 응답

**cURL**
```bash
curl http://localhost:11434/api/generate   -d '{
    "model": "qwen2.5:7b",
    "prompt": "List 5 tips for productionizing LLM apps.",
    "stream": true
  }'
```

**PowerShell (원시 스트림 수신)**
```powershell
$body = @{
  model  = "qwen2.5:7b"
  prompt = "프로덕션 LLM 파이프라인 안정화 체크리스트 5가지만."
  stream = $true
} | ConvertTo-Json -Depth 5

# WebRequest는 chunk 처리에 제약이 있어 간단히 Invoke-WebRequest 사용
$r = Invoke-WebRequest -Uri "http://localhost:11434/api/generate" -Method POST -ContentType "application/json" -Body $body -UseBasicParsing
$r.Content  # 스트림 청크가 
로 구분된 JSON 라인으로 반환됨
```

---

## Python 예제

`examples/python_basic.py`
```python
import json, requests

URL = "http://localhost:11434/api/generate"
payload = {
    "model": "llama3.1:8b",
    "prompt": "Give me a one-line summary of the benefits of unit tests.",
    "stream": False,
}
res = requests.post(URL, json=payload, timeout=600)
res.raise_for_status()
data = res.json()
print(data.get("response", ""))
```

실행:
```bash
pip install requests
python examples/python_basic.py
```

---

## Node.js 예제

`examples/node_basic.mjs`
```javascript
import fetch from "node-fetch";

const URL = "http://localhost:11434/api/generate";

const payload = {
  model: "qwen2.5:7b",
  prompt: "Provide a short JSON example of a task object with id, title, and done.",
  stream: false,
};

const res = await fetch(URL, {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify(payload),
});
if (!res.ok) throw new Error(await res.text());
const data = await res.json();
console.log(data.response);
```

실행:
```bash
npm i node-fetch
node examples/node_basic.mjs
```

---

## 프롬프트 템플릿 예시

**시스템 프롬프트 포함**
```json
{
  "model": "llama3.1:8b",
  "system": "You are a concise and precise assistant. Answer in Korean with bullet points when appropriate.",
  "prompt": "쿠버네티스 HPA와 VPA의 차이를 4문장 이내로 요약",
  "stream": false
}
```

---

## 간단 벤치마크(선택)

토큰 256개 생성 속도 측정 예시:
```powershell
$body = @{
  model  = "llama3.1:8b"
  prompt = "Write exactly 256 random lowercase letters."
  stream = $false
} | ConvertTo-Json

$sw = [System.Diagnostics.Stopwatch]::StartNew()
$r  = Invoke-RestMethod -Uri "http://localhost:11434/api/generate" -Method POST -ContentType "application/json" -Body $body
$sw.Stop()
"Elapsed(ms): {0}" -f $sw.ElapsedMilliseconds
$r.evaluation
```

---

## 트러블슈팅

1) **`ping` 미응답**
- ICMP 차단일 수 있음. REST 포트(기본 11434) 접근을 확인:
  ```powershell
  Test-NetConnection -ComputerName 127.0.0.1 -Port 11434
  ```

2) **`connection refused`**
- `ollama serve` 가 실행 중인지 확인  
- 방화벽에서 11434 허용(로컬/원격 접근 시)

3) **`model not found`**
- `ollama pull <model:tag>` 로 먼저 모델 다운로드

4) **GPU 메모리 부족**
- 더 작은 모델 사용(ex: `llama3.2:3b`)  
- KV cache 축소나 `num_ctx` 조정(응답 길이 제한)

5) **스트리밍 파싱 문제**
- Ollama는 줄 단위 JSON을 스트리밍합니다. 클라이언트에서 라인 단위로 파싱하세요.

---

## 개발 메모

- 환경변수:
  - `OLLAMA_HOST` (기본 `127.0.0.1:11434`)
  - 원격 접속 시 포트를 포워딩하거나 방화벽 예외를 등록하세요.
- Windows 서비스 형태로 상주시킬 경우 NSSM 등으로 `ollama serve` 래핑 가능

---

## 라이선스

- 코드 스니펫은 MIT (필요 시 수정)

---

## 변경 이력(예시)

- 2025-08-13: README 초기 작성 — REST/PowerShell/Python/Node 예제 추가

---

## 연락/기여

- 이슈/PR 환영. 내부 테스트 스크립트는 `scripts/` 참고.
