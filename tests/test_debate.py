import pytest
from fastapi.testclient import TestClient
from unittest.mock import patch, MagicMock
from main import app

client = TestClient(app)

def test_health():
    """Test health check endpoint."""
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}

def test_get_policies():
    """Test policies endpoints for correct schemas and country names."""
    # Test valid countries
    for country in ["usa", "eu", "china"]:
        response = client.get(f"/policies/{country}")
        assert response.status_code == 200
        data = response.json()
        assert "country" in data
        assert data["country"].lower() == country
        assert isinstance(data["key_positions"], list)
        assert isinstance(data["red_lines"], list)

    # Test invalid country
    response = client.get("/policies/invalid")
    assert response.status_code == 404

@patch("httpx.post")
@patch("core.rag_service.RAGService.initialize_database")
def test_start_debate(mock_init_db, mock_post):
    """Test debate loop orchestration, turn order, message schema, and round count."""
    # Define custom mock responses depending on the endpoint called
    def side_effect(url, **kwargs):
        res = MagicMock()
        res.status_code = 200
        url_str = str(url)
        if "api/chat" in url_str:
            res.json.return_value = {
                "message": {
                    "content": "Mocked climate debate statement. Stance: supportive"
                }
            }
        elif "api/embeddings" in url_str or "api/embed" in url_str:
            res.json.return_value = {
                "embeddings": [[0.0] * 128],
                "embedding": [0.0] * 128
            }
        return res

    mock_post.side_effect = side_effect
    mock_init_db.return_value = None

    # Request a 2-round debate (should result in 6 messages total)
    response = client.post(
        "/debate/start",
        json={"topic": "Banning internal combustion engines", "rounds": 2}
    )
    assert response.status_code == 200
    
    data = response.json()
    assert "messages" in data
    messages = data["messages"]
    
    # 2 rounds * 3 agents = 6 messages
    assert len(messages) == 6

    # Verify fixed turn order: USA -> EU -> China -> USA -> EU -> China
    expected_order = ["USA", "EU", "China", "USA", "EU", "China"]
    for idx, msg in enumerate(messages):
        assert msg["agent"] == expected_order[idx]
        assert msg["round"] == (idx // 3) + 1
        assert msg["message"] == "Mocked climate debate statement."
        assert msg["stance"] == "supportive"
        assert "timestamp" in msg
