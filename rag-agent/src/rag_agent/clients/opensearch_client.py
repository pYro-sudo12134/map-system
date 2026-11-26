import logging
from opensearchpy import OpenSearch, exceptions
from typing import Optional, Dict, Any
from ..config import settings
from ..embeddings import embedding_generator
from ..models import StoredQuery

logger = logging.getLogger(__name__)

class OpenSearchClient:
    def __init__(self):
        self.client: Optional[OpenSearch] = None
        self.index_name = settings.opensearch_index

    def connect(self):
        connection_params = {
            "hosts": [settings.opensearch_url],
            "http_compress": True,
            "use_ssl": settings.opensearch_use_ssl,
            "verify_certs": settings.opensearch_verify_certs,
            "timeout": 30
        }

        if settings.opensearch_password:
            connection_params["http_auth"] = (settings.opensearch_user, settings.opensearch_password)
            logger.info(f"Connecting to OpenSearch with authentication: {settings.opensearch_user}")
        else:
            logger.warning("Connecting to OpenSearch WITHOUT authentication (insecure)")

        self.client = OpenSearch(**connection_params)
        logger.info(f"Connected to OpenSearch: {settings.opensearch_url}")
        self._create_index_if_not_exists()

    def _create_index_if_not_exists(self):
        if not self.client.indices.exists(index=self.index_name):
            index_settings = {
                "settings": {
                    "index": {
                        "knn": True,
                        "knn.algo_param.ef_search": 100
                    }
                },
                "mappings": {
                    "properties": {
                        "text_vector": {
                            "type": "knn_vector",
                            "dimension": 384,
                            "method": {
                                "name": "hnsw",
                                "space_type": "cosinesimil",
                                "engine": "nmslib",
                                "parameters": {
                                    "ef_construction": 128,
                                    "m": 24
                                }
                            }
                        },
                        "text": {"type": "text"},
                        "request_id": {"type": "keyword"},
                        "parsed_query": {"type": "object"},
                        "language": {"type": "keyword"},
                        "success": {"type": "boolean"},
                        "user_feedback": {"type": "boolean"},
                        "created_at": {"type": "date"}
                    }
                }
            }
            self.client.indices.create(index=self.index_name, body=index_settings)
            logger.info(f"Created index {self.index_name} with KNN")

    def find_similar(self, text: str, language: str, threshold: float = None) -> Optional[Dict[str, Any]]:
        if threshold is None:
            threshold = settings.similarity_threshold

        vector = embedding_generator.encode(text)

        knn_query = {
            "size": 1,
            "query": {
                "bool": {
                    "must": [
                        {
                            "knn": {
                                "text_vector": {
                                    "vector": vector,
                                    "k": 5
                                }
                            }
                        }
                    ],
                    "filter": [
                        {
                            "term": {"language": language}
                        }
                    ]
                }
            },
            "_source": ["text", "parsed_query", "success", "user_feedback", "language"]
        }

        try:
            response = self.client.search(index=self.index_name, body=knn_query)
            hits = response.get("hits", {}).get("hits", [])

            if hits:
                hit = hits[0]
                score = hit.get("_score", 0)

                if score >= threshold:
                    logger.info(f"Found similar query. Score: {score}, Language: {language}")
                    source = hit.get("_source", {})
                    return {
                        "text": source.get("text"),
                        "parsed_query": source.get("parsed_query"),
                        "score": score,
                        "language": source.get("language")
                    }
            return None
        except Exception as e:
            logger.error(f"KNN search error: {e}")
            return None

    def save_query(self, stored: StoredQuery) -> bool:
        try:
            vector = embedding_generator.encode(stored.text)

            doc = stored.model_dump()
            doc["text_vector"] = vector

            self.client.index(
                index=self.index_name,
                id=stored.request_id,
                body=doc,
                refresh=True
            )
            logger.info(f"Query saved: {stored.request_id}, Language: {stored.language}")
            return True
        except Exception as e:
            logger.error(f"Failed to save query: {e}")
            return False

os_client = OpenSearchClient()
