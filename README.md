# AI-Powered Climate Policy Debate Simulator

An interactive, multi-agent AI debate simulator built with **FastAPI**, **Ollama**, and **ChromaDB**. This application simulates structured, round-based debates between representative AI agents (USA, EU, and China) on various climate policies. To ground their arguments, the agents utilize Retrieval-Augmented Generation (RAG) to query their respective local policy documents.

---

## Features

- **Multi-Agent Simulation**: Sequentially simulates turns for the USA, EU, and China.
- **RAG-Grounded Arguments**: Policy documents are read, chunked, embedded using Ollama, and stored in a local ChromaDB collection. Agents fetch context relative to the debate topic and the conversation history on their turns.
- **Robust Error Handling**: Real-world fallbacks are implemented to ensure that a debate finishes even if the local LLM is temporarily unreachable.
- **Modern Dashboard UI**: A dark-themed, glassmorphic web dashboard with suggestion buttons, range controls, loading skeletons, policy references, and color-coded stance badges (supportive, opposed, neutral) that animate in one by one.
- **Fully Containerized**: Ready for one-command startup with Docker Compose for both the API service and local Ollama server.

---

## Directory Structure

```
climate_debate_simulator/
├── .env.example        # Environment variables template
├── docker-compose.yml  # Container orchestration config
├── Dockerfile          # Dockerfile for FastAPI api service
├── requirements.txt    # Python dependencies list
├── main.py             # FastAPI server entry point
├── README.md           # Documentation
├── agents/
│   ├── __init__.py
│   └── debater.py      # LLM turn generation and prompt engineering logic
├── core/
│   ├── __init__.py
│   └── rag_service.py  # Ingestion, custom embedding, and RAG retrieval
├── data/
│   └── policies/
│       ├── usa_policy.json
│       ├── eu_policy.json
│       └── china_policy.json
├── static/             # Frontend assets
│   ├── index.html
│   ├── style.css
│   └── script.js
└── tests/              # Test suite
    ├── __init__.py
    └── test_debate.py
```

---

## Configuration & Environment

The application is configured using a `.env` file at the root.

1. **`OLLAMA_BASE_URL`**: Base endpoint where the Ollama service is listening (e.g., `http://ollama:11434` for Docker, or `http://localhost:11434` for local development).
2. **`LLM_MODEL_NAME`**: Name of the model pulled and utilized (defaults to `llama3:8b`).

---

## Getting Started

### Prerequisites

- [Docker](https://www.docker.com/) and Docker Compose installed.

### Option 1: Docker Compose (Recommended)

To start the entire application (FastAPI and Ollama) with a single command:

```bash
docker-compose up --build -d
```

At startup:
1. The `ollama` container starts.
2. The `api` container waits until `ollama` is healthy.
3. The FastAPI startup event checks if the specified `LLM_MODEL_NAME` (e.g., `llama3:8b`) is downloaded in the Ollama volume. If not, it pulls the model automatically.
4. The RAG service initializes the database, ingests the JSON files under `data/policies/`, embeds the segments, and registers them to ChromaDB.
5. The web app is accessible at [http://localhost:8000](http://localhost:8000).

### Option 2: Local Development (Manual Setup)

If you have Ollama running natively on your machine:

1. **Start Ollama** and pull your model:
   ```bash
   ollama pull llama3:8b
   ```

2. **Create a Python Virtual Environment**:
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

3. **Install Dependencies**:
   ```bash
   pip install -r requirements.txt
   ```

4. **Run the FastAPI App**:
   ```bash
   uvicorn main:app --reload --host 127.0.0.1 --port 8000
   ```

5. Visit [http://localhost:8000](http://localhost:8000) in your browser.

---

## API Endpoints

### 1. Health Check
- **Endpoint**: `GET /health`
- **Response**: `{"status": "ok"}`

### 2. Get Country Policies
- **Endpoint**: `GET /policies/{country_code}`
- **Path Parameters**: `country_code` (`usa`, `eu`, or `china`)
- **Response**: Full JSON policy document content for the requested geopolitical entity.

### 3. Start Debate Simulation
- **Endpoint**: `POST /debate/start`
- **Request Body**:
  ```json
  {
    "topic": "Transitioning to 100% renewable electricity by 2040",
    "rounds": 2
  }
  ```
- **Response**:
  ```json
  {
    "messages": [
      {
        "round": 1,
        "agent": "USA",
        "message": "...",
        "stance": "supportive",
        "timestamp": "2026-07-18T14:22:01.123456+00:00"
      },
      ...
    ]
  }
  ```

---

## Running Tests

We have created unit and integration tests using `pytest` to test health checks, policy schemas, error states, and the sequential turn loop order (which are mocked to avoid external Ollama HTTP issues).

To run tests:

```bash
pytest
```
