# 訓練克隆聲音管家 · Voice Clone Butler

> A self-hosted job butler for voice-clone TTS: submit a job ticket, and it rotates GPU tenants, generates, measures, self-checks every take, and returns only the takes worth a human listen. Dual engine: **IndexTTS 2.5** + **CosyVoice 3**. Pure Python 3.11 standard library — no pip installs.

一個跑在自有 GPU 主機上的常駐小管家：控制器（人或 agent）隔網下任務單，它自己辦完「輪換租戶 → 生成 → 量測 → 出件自查 → 回件」全程，耳朵只聽過關件。

![一輪實況](assets/funnel.svg)

## 它做什麼

- **雙引擎**：IndexTTS 2.5（容器內 runner 直調 `infer`）、CosyVoice 3（走其 HTTP 服務口，instruct 模式、音文配對）。
- **GPU 租戶輪換**：白名單只許停啟兩個引擎容器，永不 prune、永不碰其他容器；Index 開跑前驗 GPU 直通，失效自動重啟容器一次再驗；功耗牆只讀記錄進日誌，不改。
- **自動量測**：每件算時長、採樣率、RMS／peak、首尾靜默、最長內部靜默、字數與字速，寫入 `results.json` 與 `run_log.txt`。
- **出件自查（三級漏斗）**：
  1. *初級預判（管家層）*——硬傷排除：異常截斷、不可解析、整段缺失（ASR 回讀覆蓋率 <50%）；其餘一律標「存疑」送判：非句界停頓、一切文字差異（單字／數字詞／專名）不單憑 ASR 定罪——ASR 的系統性錯寫在多掷間是相關誤差，互校一致不等於模型真錯（實證曾致整段全滅）；短語字速大幅出帶者降級。
  2. *agent 初選*——過關件中由 agent 為每段選最佳一件。
  3. *人工初審*——只把初選件與存疑標記件送到人耳前。
- **一輪三次＋自動補掷**：每段預設 3 掷；某段無候選時自動補掷，累計上限 6；被排除件留檔並註明原因，不刪檔。每件成品在 `results.json` 附 md5，同輸入的位元級重複件一眼可辨。
- **單 worker 串行佇列**：一張卡一次只跑一單，狀態 `queued/running/done/failed` 可查；單任務總時限 3600 秒，逾時段標存疑、不判整單失敗。
- **組裝交付（v1.4 新增）**：除生成單外還接 `kind="assemble"` 組裝單——把各段入選散件按 `picks` 順序幀原樣拼成全本，產出 `full.wav`（宿主有 ffmpeg 時另轉 `full.mp3`）與 `assemble_manifest.json`（逐段起點／時長留檔）。每件必須帶 `ear_verified: true`：**散件先過人耳才准組裝**，缺標記或非 true 者受理期即 400 拒收、不入隊——人耳驗散件這道關由流程約定變成機器硬閘。組裝是純機械活，不碰 GPU 與容器。

## 運行環境

- Linux 宿主機 + Docker；Python 3.11+（僅標準庫）。
- 兩個引擎容器：`indextts`（IndexTTS 2.5，checkpoints 在容器內 `/workspace/indextts/checkpoints`）、`cosyvoice`（CosyVoice 3 服務，宿主機可達其 8000 埠）。
- 自查②需要一個相容的 ASR 腳本 `asr.py`（CLI：`python3 asr.py <wav>`，stdout 末行輸出含 `transcript` 的 JSON；本專案使用阿里雲百煉 `qwen3-asr-flash`，金鑰由其同目錄 `asr.env` 提供）。缺失時全件標存疑送判，不誤殺。

## 快速開始

```bash
# 1) 備好工作根目錄，放參考聲到 indextts 目錄
# 2) （可選）用環境變量改綁定與路徑；預設只綁 127.0.0.1:8910
export VOICE_BUTLER_BIND=127.0.0.1,<你的 Tailscale IP>
# 3) 啟動（首啟會在工作根目錄自動生成 token.txt，權限 600）
sudo nohup python3 butler.py >> nohup.out 2>&1 &
```

## API

| 端點 | 說明 |
|---|---|
| `GET /health` | 200 `{"ok": true, "version": "1.4"}`（仍需 X-Token） |
| `POST /jobs` | 收任務單 JSON，回 `job_id`，背景執行 |
| `GET /jobs` | 列各任務狀態 |
| `GET /jobs/<id>` | 任務狀態＋`results.json` 內容 |
| `GET /jobs/<id>/files/<name>` | 下載輸出檔（wav／mp3／results.json／run_log.txt／assemble_manifest.json），只許裸檔名 |

每個請求必帶 `X-Token` 頭，值即 `token.txt` 內容。

### 任務單示例

IndexTTS：

```json
{"engine": "indextts", "ref": "ref.wav", "duration_factor": 1.10, "throws": 3,
 "segments": [{"id": "seg01", "text": "梅江從山裡來，穿過這座城，向東去。"}]}
```

CosyVoice（多帶指令與參考原文，音文配對）：

```json
{"engine": "cosyvoice", "ref": "ref.wav", "throws": 3,
 "instruct_text": "請用溫柔親切的語氣說話，像輕聲跟老朋友講述自己的家鄉。",
 "prompt_text": "<參考聲的逐字原文>",
 "segments": [{"id": "seg01", "text": "梅江從山裡來，穿過這座城，向東去。"}]}
```

組裝（把各段已耳驗的入選件拼成全本；`gap_s` 為段間靜音秒數，選填）：

```json
{"kind": "assemble", "gap_s": 1.2,
 "picks": [{"segment": "seg01", "source_job": "<來源任務 id>", "file": "seg01_t1.wav", "ear_verified": true},
           {"segment": "seg02", "source_job": "<來源任務 id>", "file": "seg02_t3.wav", "ear_verified": true}]}
```

## 配置（環境變量）

| 變量 | 預設 | 說明 |
|---|---|---|
| `VOICE_BUTLER_BIND` | `127.0.0.1` | 綁定位址，逗號分隔 |
| `VOICE_BUTLER_PORT` | `8910` | 服務埠 |
| `VOICE_BUTLER_WORK_ROOT` | `/vol1/1000/ai/voicejobs` | 任務輸出／日誌／token 所在 |
| `VOICE_BUTLER_INDEXTTS_DIR` | `/vol1/1000/ai/indextts` | 參考聲與 runner 所在 |
| `VOICE_BUTLER_COSYVOICE_DIR` | `/vol1/1000/ai/cosyvoice` | CosyVoice 工作根 |

## 界面

沒有 Web UI——它是給 agent 與腳本驅動的 API 服務，這是刻意的：下單、查狀態、取檔全走 HTTP＋JSON，人只在漏斗最後一級聽音判音。

## 授權

MIT，見 [LICENSE](LICENSE)。設計規格見 [DESIGN.md](DESIGN.md)。
