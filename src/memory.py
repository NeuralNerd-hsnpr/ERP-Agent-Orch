"""Conversation memory: past turns in a vector store, retrieved per request.

Each completed turn (request plus answer) is one document. Before a request is
classified, the most similar earlier turns from the same session are retrieved
and prepended as context for both the classifier and the crew.

Embeddings are a hashed bag of words computed locally. That keeps the demo to
one API key and no model downloads, at the price of lexical rather than
semantic similarity: "invoice" and "bill" do not match. The store and the
retrieval path are the real thing; only the embedding function is a stand-in.
"""

import hashlib
import math
import re
from uuid import uuid4

import chromadb
from chromadb import Documents, EmbeddingFunction, Embeddings, Settings

from src.config import CONFIG

DIMENSIONS = 256


class HashedWords(EmbeddingFunction):
    # chroma stores the embedding function's name and config with the collection
    # and rebuilds it on reopen, so these four methods are its contract.
    def __init__(self) -> None:
        pass

    @staticmethod
    def name() -> str:
        return "hashed_words"

    def get_config(self) -> dict:
        return {}

    @staticmethod
    def build_from_config(config: dict) -> "HashedWords":
        return HashedWords()

    def __call__(self, input: Documents) -> Embeddings:
        vectors = []
        for text in input:
            vector = [0.0] * DIMENSIONS
            for word in re.findall(r"[a-z0-9]+", text.lower()):
                vector[int(hashlib.md5(word.encode()).hexdigest(), 16) % DIMENSIONS] += 1.0
            norm = math.sqrt(sum(x * x for x in vector)) or 1.0
            vectors.append([x / norm for x in vector])
        return vectors


class Memory:
    def __init__(self) -> None:
        # Telemetry off: the demo should make no network calls except to the model API.
        client = chromadb.PersistentClient(
            path=str(CONFIG.memory_path), settings=Settings(anonymized_telemetry=False)
        )
        self.turns = client.get_or_create_collection("turns", embedding_function=HashedWords())

    def recall(self, session: str, request: str) -> list[str]:
        stored = self.turns.get(where={"session": session}, include=[])["ids"]
        if not stored:
            return []
        hits = self.turns.query(
            query_texts=[request], n_results=min(CONFIG.memory_top_k, len(stored)), where={"session": session}
        )
        return hits["documents"][0]

    def remember(self, session: str, request: str, answer: str) -> None:
        self.turns.add(
            ids=[str(uuid4())],
            documents=[f"User: {request}\nAssistant: {answer}"],
            metadatas=[{"session": session}],
        )
