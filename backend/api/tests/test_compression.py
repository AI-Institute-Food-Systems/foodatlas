"""Tests for gzip compression of API responses."""

from fastapi.testclient import TestClient


def test_large_response_is_gzipped(client: TestClient) -> None:
    response = client.get("/openapi.json", headers={"Accept-Encoding": "gzip"})
    assert response.headers["content-encoding"] == "gzip"
    assert "accept-encoding" in response.headers["vary"].lower()
    assert int(response.headers["content-length"]) < len(response.content)
    assert response.json()["info"]["title"] == "FoodAtlas API"
    assert response.headers["x-content-type-options"] == "nosniff"


def test_client_without_gzip_gets_plain_response(client: TestClient) -> None:
    response = client.get("/openapi.json", headers={"Accept-Encoding": "identity"})
    assert "content-encoding" not in response.headers


def test_small_response_is_not_gzipped(client: TestClient) -> None:
    response = client.get("/health", headers={"Accept-Encoding": "gzip"})
    assert "content-encoding" not in response.headers
