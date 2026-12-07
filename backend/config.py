import os
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

os.environ.setdefault("GOOGLE_GENAI_USE_VERTEXAI", os.getenv("GOOGLE_GENAI_USE_VERTEXAI", "FALSE"))

# Ensure both GOOGLE_API_KEY (used by ADK) and GEMINI_API_KEY (used by google-genai) are populated
API_KEY = os.getenv("GOOGLE_API_KEY") or os.getenv("GEMINI_API_KEY") or ""
if API_KEY:
    os.environ["GOOGLE_API_KEY"] = API_KEY
    os.environ["GEMINI_API_KEY"] = API_KEY

LIVE_MODEL = os.getenv("LIVE_MODEL", "gemini-3.8-live")
VOICE_NAME = os.getenv("VOICE_NAME", "Aoede")

ENABLE_MODEL_ARMOR = os.getenv("ENABLE_MODEL_ARMOR", "TRUE").lower() == "true"
MODEL_ARMOR_LOCATION = os.getenv("MODEL_ARMOR_LOCATION", "us-central1")
MODEL_ARMOR_TEMPLATE = os.getenv(
    "MODEL_ARMOR_TEMPLATE",
    "projects/gen-lang-client-0529094634/locations/us-central1/templates/ontovoice-guard",
)

ONTOLOGY_SCHEMA_PATH = BASE_DIR / os.getenv("ONTOLOGY_SCHEMA_PATH", "ontology/ib_sales.yaml")
SQLITE_DB_PATH = BASE_DIR / os.getenv("SQLITE_DB_PATH", "data/ontovoice.db")
EVENT_LOG_PATH = BASE_DIR / os.getenv("EVENT_LOG_PATH", "data/kafka_events.jsonl")

SQLITE_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
EVENT_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)