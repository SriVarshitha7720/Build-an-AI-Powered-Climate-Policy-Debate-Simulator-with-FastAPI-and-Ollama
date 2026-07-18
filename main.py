import os
import logging
from fastapi import FastAPI, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from typing import List
from pathlib import Path
from datetime import datetime, timezone
import json
from dotenv import load_dotenv
from contextlib import asynccontextmanager

# Load environment variables
load_dotenv()

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

from core.rag_service import RAGService
from agents.debater import DebaterAgent

# Global RAG service instance
rag_service = None

import asyncio

async def initialize_db_async():
    try:
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, rag_service.initialize_database)
        logger.info("RAG Service initialized successfully in background.")
    except Exception as e:
        logger.error(f"Failed to initialize RAG database in background: {e}")

@asynccontextmanager
async def lifespan(app: FastAPI):
    global rag_service
    # Startup: Initialize RAG database
    base_url = os.getenv("OLLAMA_BASE_URL", "http://ollama:11434")
    model_name = os.getenv("LLM_MODEL_NAME", "llama3:8b")
    policies_dir = Path("data/policies")
    
    logger.info(f"App startup: initializing RAG service with model {model_name} and URL {base_url}")
    rag_service = RAGService(base_url, model_name, policies_dir)
    
    # Run database initialization asynchronously to not block Uvicorn listening
    asyncio.create_task(initialize_db_async())
    yield
    # Shutdown: Clean up if necessary
    logger.info("App shutdown: cleaning up services")

app = FastAPI(
    title="AI-Powered Climate Policy Debate Simulator",
    description="Simulates climate policy debate between USA, EU, and China with RAG.",
    version="1.0.0",
    lifespan=lifespan
)

# CORS middleware for testing
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Models
class DebateRequest(BaseModel):
    topic: str = Field(..., min_length=3, description="Topic of the debate")
    rounds: int = Field(..., ge=1, le=5, description="Number of rounds (between 1 and 5)")

class DebateMessage(BaseModel):
    round: int
    agent: str
    message: str
    stance: str
    timestamp: str

class DebateResponse(BaseModel):
    messages: List[DebateMessage]

# Endpoints
@app.get("/health")
async def health_check():
    """Health check endpoint to confirm API is running."""
    return {"status": "ok"}

@app.get("/policies/{country_code}")
async def get_policy(country_code: str):
    """Retrieve the policy document for a given country code (usa, eu, or china)."""
    code = country_code.lower().strip()
    if code not in ["usa", "eu", "china"]:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Country code must be 'usa', 'eu', or 'china'."
        )
    
    policy_file = Path("data/policies") / f"{code}_policy.json"
    if not policy_file.exists():
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Policy document for {country_code} not found on the server."
        )
    
    try:
        with open(policy_file, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data
    except Exception as e:
        logger.error(f"Error reading policy file: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to read the country policy document."
        )

@app.post("/debate/start", response_model=DebateResponse)
async def start_debate(request: DebateRequest):
    """Initiate the climate policy debate simulation."""
    global rag_service
    if not rag_service:
        # Fallback in case lifespan context failed or was bypassed in testing
        base_url = os.getenv("OLLAMA_BASE_URL", "http://ollama:11434")
        model_name = os.getenv("LLM_MODEL_NAME", "llama3:8b")
        rag_service = RAGService(base_url, model_name, Path("data/policies"))
        try:
            rag_service.initialize_database()
        except Exception as e:
            logger.error(f"Failed to initialize RAG database: {e}")

    base_url = os.getenv("OLLAMA_BASE_URL", "http://ollama:11434")
    model_name = os.getenv("LLM_MODEL_NAME", "llama3:8b")

    # Instantiate agents
    usa_agent = DebaterAgent("USA", base_url, model_name)
    eu_agent = DebaterAgent("EU", base_url, model_name)
    china_agent = DebaterAgent("China", base_url, model_name)

    agents = [usa_agent, eu_agent, china_agent]
    messages_history = []

    try:
        # Run turns sequentially: USA -> EU -> China for each round
        for r in range(1, request.rounds + 1):
            for agent in agents:
                # Query context combines topic and the last speaker's point to maintain continuity
                query_context = request.topic
                if messages_history:
                    query_context += " " + messages_history[-1]["message"]
                
                # Retrieve RAG context
                policy_context = rag_service.retrieve_policy_context(agent.country, query_context)
                
                # Generate agent's statement
                response_dict = agent.generate_response(request.topic, messages_history, policy_context)
                
                # Record response with timestamp
                timestamp = datetime.now(timezone.utc).isoformat()
                message_obj = {
                    "round": r,
                    "agent": agent.country,
                    "message": response_dict["message"],
                    "stance": response_dict["stance"],
                    "timestamp": timestamp
                }
                messages_history.append(message_obj)
                logger.info(f"Round {r}: {agent.country} completed turn with stance {response_dict['stance']}")

        return DebateResponse(messages=messages_history)

    except Exception as e:
        logger.error(f"Uncaught error during debate simulation: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An error occurred during debate simulation: {str(e)}"
        )

# Serve static files
# Mount static files at /static
static_dir = Path("static")
static_dir.mkdir(exist_ok=True)
app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/")
async def serve_index():
    """Serves the index.html frontend page on root."""
    index_file = static_dir / "index.html"
    if not index_file.exists():
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Frontend files are not present."
        )
    return FileResponse(index_file)
