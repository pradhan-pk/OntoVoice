# 🎙️ OntoVoice — Real-Time Enterprise Ontology Voice Agent

> A domain-agnostic, full-duplex voice-to-voice **Enterprise Knowledge & Decision Agent**, demonstrated on an Investment Banking & Markets Sales workflow.

OntoVoice pairs **Google ADK** and the **Gemini Live API** with an on-device **YAML/Pydantic + NetworkX + SQLite** Enterprise Ontology, local hybrid search, a Kafka-style write-back event bus, and live **Google Cloud Model Armor** DLP and prompt-injection screening.

---

## 🏗️ Architecture & Cost Footprint

| Layer | Technology | Details |
| :--- | :--- | :--- |
| **Voice & Reasoning** | Gemini Developer API (`gemini-3.8-live`) | Google ADK `runner.run_live()` + `LiveRequestQueue` (billed to your GCP $100 credit project) |
| **Security Gate** | Google Cloud Model Armor REST API | Free tier up to 2M text tokens/month; screens write payloads before graph commit |
| **Data Stack** | 100% Local / Zero-Cost | • Pluggable Ontology Schema (`ontology/ib_sales.yaml`)<br>• Operational Property Graph (`NetworkX` + `SQLite` write-through at `data/ontovoice.db`)<br>• Cross-Language Hybrid Search (`rank-bm25` + NumPy trigram cosine similarity + RRF)<br>• Kafka-Envelope Event Bus (`data/kafka_events.jsonl` append-only log + async subscribers) |

---

## 📁 Project Structure

```text
ontovoice/
├── .env                          # API keys, model choice, Model Armor template
├── README.md
├── requirements.txt
├── ontology/
│   └── ib_sales.yaml             # Pluggable domain ontology schema
├── data/                         # Auto-created on first boot
│   ├── ontovoice.db              # Persistent SQLite graph store
│   └── kafka_events.jsonl        # Append-only write-back event log
├── backend/
│   ├── __init__.py
│   ├── config.py                 # Loads .env and resolves local paths
│   ├── realtime_hub.py           # Broadcasts graph/DLP/Kafka deltas to browser
│   ├── ontology_engine.py        # Schema validator + NetworkX + SQLite engine
│   ├── hybrid_search.py          # Local BM25 + semantic RRF over English research
│   ├── event_bus.py              # Local Kafka-envelope pub/sub broker
│   ├── model_armor.py            # Live GCP Model Armor text sanitizer
│   ├── seed_data.py              # Pre-seeded IB Sales entities & FX research docs
│   ├── tools.py                  # ADK read tools & 2-phase commit write tools
│   ├── agent.py                  # Google ADK LlmAgent, Runner, BIDI RunConfig
│   └── main.py                   # FastAPI server + /ws/live PCM bridge
└── static/
    ├── index.html                # 3-pane demo UI
    ├── pcm-worklets.js           # 16kHz recorder + 24kHz instant-flush player
    └── app.js                    # WebSocket client, live graph, noise simulator
```

---

## ✅ Prerequisites

- **Python 3.10+**
- **Chrome or Edge browser** (required for Web Audio `AudioWorklet` + mic access on `localhost`)
- **Google Cloud CLI (`gcloud`)** authenticated locally for Model Armor

---

## 🚀 Setup Instructions

### 1. Link Gemini API Key to Your Billing Project

1. Open **Google AI Studio → API Keys → Create API key**.
2. Select your billing-linked GCP project (`gen-lang-client-0529094634`).
3. Copy the generated key.

### 2. Verify Local ADC Credentials for Model Armor

```bash
gcloud auth application-default login
gcloud auth application-default set-quota-project gen-lang-client-0529094634
```

Confirm your Model Armor template exists at:

```text
projects/gen-lang-client-0529094634/locations/us-central1/templates/ontovoice-guard
```

### 3. Install Python Dependencies

Run all commands from inside the `ontovoice/` folder:

```bash
cd ontovoice
python -m venv .venv

# Windows (PowerShell / CMD)
.venv\Scripts\activate
# macOS / Linux
source .venv/bin/activate

pip install -r requirements.txt
```

### 4. Configure `.env`

Create `ontovoice/.env` and paste your AI Studio key into both `GOOGLE_API_KEY` and `GEMINI_API_KEY`:

```dotenv
GOOGLE_GENAI_USE_VERTEXAI=FALSE
GOOGLE_API_KEY=YOUR_AI_STUDIO_API_KEY
GEMINI_API_KEY=YOUR_AI_STUDIO_API_KEY

LIVE_MODEL=gemini-3.8-live
VOICE_NAME=Aoede

ENABLE_MODEL_ARMOR=TRUE
MODEL_ARMOR_LOCATION=us-central1
MODEL_ARMOR_TEMPLATE=projects/gen-lang-client-0529094634/locations/us-central1/templates/ontovoice-guard

ONTOLOGY_SCHEMA_PATH=ontology/ib_sales.yaml
SQLITE_DB_PATH=data/ontovoice.db
EVENT_LOG_PATH=data/kafka_events.jsonl
```
