import re
from typing import Any, Dict, List
import numpy as np
from rank_bm25 import BM25Okapi


def _tokenize(text: str) -> List[str]:
    return re.findall(r"[a-z0-9]+", text.lower())


class LocalHybridSearch:
    """Zero-cost on-device BM25 + char/word n-gram cosine similarity with Reciprocal Rank Fusion."""

    def __init__(self, documents: List[Dict[str, Any]]) -> None:
        self.docs = documents
        self._tokenized = [_tokenize(f"{d['title']} {d['text']} {' '.join(d.get('tags', []))}") for d in documents]
        self._bm25 = BM25Okapi(self._tokenized)
        self._vocab = self._build_vocab()
        self._doc_matrix = np.vstack([self._embed(tokens) for tokens in self._tokenized])

    def _build_vocab(self) -> Dict[str, int]:
        vocab: Dict[str, int] = {}
        for tokens in self._tokenized:
            for t in tokens:
                if t not in vocab:
                    vocab[t] = len(vocab)
                # Add 3-char trigrams for fuzzy cross-lingual/Hinglish robustness
                for i in range(max(0, len(t) - 2)):
                    tri = f"_{t[i:i+3]}_"
                    if tri not in vocab:
                        vocab[tri] = len(vocab)
        return vocab

    def _embed(self, tokens: List[str]) -> np.ndarray:
        vec = np.zeros(len(self._vocab), dtype=np.float32)
        for t in tokens:
            if t in self._vocab:
                vec[self._vocab[t]] += 2.0
            for i in range(max(0, len(t) - 2)):
                tri = f"_{t[i:i+3]}_"
                if tri in self._vocab:
                    vec[self._vocab[tri]] += 0.5
        norm = np.linalg.norm(vec)
        return vec / norm if norm > 0 else vec

    def search(self, query: str, top_k: int = 3) -> List[Dict[str, Any]]:
        q_tokens = _tokenize(query)
        if not q_tokens:
            return []

        bm25_scores = self._bm25.get_scores(q_tokens)
        bm25_ranks = np.argsort(-bm25_scores)

        q_vec = self._embed(q_tokens)
        dense_scores = self._doc_matrix @ q_vec
        dense_ranks = np.argsort(-dense_scores)

        rrf_scores: Dict[int, float] = {}
        k = 60.0
        for rank, idx in enumerate(bm25_ranks):
            rrf_scores[int(idx)] = rrf_scores.get(int(idx), 0.0) + 1.0 / (k + rank + 1)
        for rank, idx in enumerate(dense_ranks):
            rrf_scores[int(idx)] = rrf_scores.get(int(idx), 0.0) + 1.0 / (k + rank + 1)

        ranked_indices = sorted(rrf_scores.keys(), key=lambda i: rrf_scores[i], reverse=True)[:top_k]
        results = []
        for idx in ranked_indices:
            doc = self.docs[idx]
            results.append(
                {
                    "doc_id": doc["doc_id"],
                    "source": doc["source"],
                    "page": doc["page"],
                    "title": doc["title"],
                    "snippet": doc["text"],
                    "score": round(rrf_scores[idx], 4),
                }
            )
        return results