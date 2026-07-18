import os
import json
import logging
import httpx
import chromadb
from chromadb import EmbeddingFunction, Documents, Embeddings
from pathlib import Path

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class OllamaEmbeddingFunction(EmbeddingFunction):
    def __init__(self, base_url: str, model_name: str):
        self.base_url = base_url.rstrip("/")
        self.model_name = model_name

    def __call__(self, input: Documents) -> Embeddings:
        embeddings = []
        for text in input:
            try:
                # Try the newer /api/embed endpoint first
                response = httpx.post(
                    f"{self.base_url}/api/embed",
                    json={"model": self.model_name, "input": text},
                    timeout=30.0
                )
                if response.status_code == 200:
                    data = response.json()
                    # Response format: {"embeddings": [[...]]}
                    embeddings.append(data["embeddings"][0])
                    continue
            except Exception as e:
                logger.warning(f"Ollama /api/embed failed, trying /api/embeddings. Error: {e}")

            try:
                # Fallback to older /api/embeddings endpoint
                response = httpx.post(
                    f"{self.base_url}/api/embeddings",
                    json={"model": self.model_name, "prompt": text},
                    timeout=30.0
                )
                if response.status_code == 200:
                    data = response.json()
                    # Response format: {"embedding": [...]}
                    embeddings.append(data["embedding"])
                else:
                    raise RuntimeError(f"Ollama embeddings API returned status {response.status_code}: {response.text}")
            except Exception as e:
                logger.error(f"Failed to generate embedding for text: '{text[:30]}...'. Error: {e}")
                # Fallback to dummy embedding of size 4096 (or 3072 depending on model) if Ollama is unreachable
                # We return a list of zeros to prevent complete failure if Ollama has a transient error
                embeddings.append([0.0] * 4096)
        return embeddings


class RAGService:
    def __init__(self, base_url: str, model_name: str, policies_dir: Path):
        self.base_url = base_url.rstrip("/")
        self.model_name = model_name
        self.policies_dir = policies_dir
        self.db_client = chromadb.EphemeralClient()
        self.embedding_fn = OllamaEmbeddingFunction(self.base_url, self.model_name)
        self.collection = None

    def pull_model_if_missing(self):
        """Checks if the required LLM model is available on Ollama, and pulls it if missing."""
        try:
            logger.info(f"Checking Ollama for model: {self.model_name} at {self.base_url}")
            response = httpx.get(f"{self.base_url}/api/tags", timeout=10.0)
            if response.status_code == 200:
                models = response.json().get("models", [])
                model_names = [m["name"] for m in models]
                # Match exact name or name with :latest
                if self.model_name in model_names or f"{self.model_name}:latest" in model_names:
                    logger.info(f"Model {self.model_name} is already available.")
                    return

            logger.info(f"Model {self.model_name} not found. Initiating pull from Ollama...")
            # Run pull synchronously at startup
            with httpx.stream("POST", f"{self.base_url}/api/pull", json={"name": self.model_name}, timeout=None) as r:
                for chunk in r.iter_text():
                    # Stream response to keep connection alive and log progress if verbose
                    pass
            logger.info(f"Model {self.model_name} pulled successfully.")
        except Exception as e:
            logger.error(f"Error checking/pulling model from Ollama: {e}. Attempting to proceed...")

    def initialize_database(self):
        """Initializes ChromaDB, loads policy JSONs, and ingests them."""
        # Ensure the model is available first
        self.pull_model_if_missing()

        # Create or clear collection
        try:
            self.collection = self.db_client.create_collection(
                name="climate_policies",
                embedding_function=self.embedding_fn
            )
        except Exception as e:
            logger.warning(f"Collection might exist, fetching collection instead. Error: {e}")
            self.collection = self.db_client.get_collection(
                name="climate_policies",
                embedding_function=self.embedding_fn
            )

        # Ingest documents
        self.ingest_policies()

    def ingest_policies(self):
        """Reads JSON policy files and adds them to ChromaDB."""
        if not self.policies_dir.exists():
            logger.error(f"Policies directory {self.policies_dir} does not exist.")
            return

        documents = []
        metadatas = []
        ids = []

        # We load policies for each country (usa, eu, china)
        for policy_file in self.policies_dir.glob("*.json"):
            try:
                with open(policy_file, "r", encoding="utf-8") as f:
                    policy_data = json.load(f)

                country = policy_data.get("country", policy_file.stem.split("_")[0].upper())
                key_positions = policy_data.get("key_positions", [])
                red_lines = policy_data.get("red_lines", [])

                # Add key positions
                for idx, pos in enumerate(key_positions):
                    documents.append(f"Position: {pos}")
                    metadatas.append({"country": country.lower(), "type": "key_position"})
                    ids.append(f"{country.lower()}_pos_{idx}")

                # Add red lines
                for idx, red in enumerate(red_lines):
                    documents.append(f"Red Line: {red}")
                    metadatas.append({"country": country.lower(), "type": "red_line"})
                    ids.append(f"{country.lower()}_red_{idx}")

                logger.info(f"Loaded {len(key_positions)} positions and {len(red_lines)} red lines for {country}")
            except Exception as e:
                logger.error(f"Failed to parse policy file {policy_file}: {e}")

        if documents:
            try:
                self.collection.add(
                    documents=documents,
                    metadatas=metadatas,
                    ids=ids
                )
                logger.info(f"Ingested {len(documents)} policy documents into ChromaDB.")
            except Exception as e:
                logger.error(f"Failed to write documents to ChromaDB: {e}")

    def retrieve_policy_context(self, country: str, query: str, limit: int = 3) -> str:
        """Retrieves top-k relevant policy points for a country given a query."""
        if not self.collection:
            logger.warning("RAG database not initialized. Returning empty context.")
            return ""

        try:
            results = self.collection.query(
                query_texts=[query],
                n_results=limit,
                where={"country": country.lower()}
            )
            # Extracted documents
            docs = results.get("documents", [[]])[0]
            if docs:
                return "\n".join(f"- {doc}" for doc in docs)
            return "No specific policy points found for this topic."
        except Exception as e:
            logger.error(f"Error querying ChromaDB for country {country}: {e}")
            return "Error retrieving policy documents."
