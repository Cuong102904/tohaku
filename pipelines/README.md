# Pipelines

| Thư mục | Nội dung | Trạng thái |
|---|---|---|
| [ingestion/debezium/](ingestion/debezium/README.md) | CDC PostgreSQL → Kafka cho `payment_intent`, `payment_attempt` | Code xong; nghiệm thu nguồn và benchmark BLOCKED |

Mỗi pipeline là một module Python độc lập (`pyproject.toml` + `uv.lock` riêng), không dùng uv
workspace ở gốc repo. Code và comment viết tiếng Anh; tài liệu viết tiếng Việt.
