# Electro-Save documentation

| Document | Contents |
|---|---|
| [Architecture](architecture.md) | Goals, components, write and read paths, delivery guarantees, failure modes, design decisions and trade-offs, scaling, known limitations |
| [Data model](data-model.md) | MySQL tables and daily partitions, message format and validation rules, MQTT and Kafka topics, dead-letter headers, Redis keys |
| [API reference](api.md) | `read-api` endpoints, parameters, example responses, caching header, errors |
| [Operations](operations.md) | Running the stack, configuration, logs and metrics, alerting, consumer lag, dead letters, database and Redis tasks, scaling, troubleshooting |
| [architecture.drawio](architecture.drawio) | Editable diagrams |

## Diagrams

[`architecture.drawio`](architecture.drawio) has four pages:

1. **System architecture**: every component, grouped by layer, with the write path (solid arrows) and read path (dashed arrows).
2. **Write path (one batch)**: what the ingest worker does per Kafka poll, including the dead-letter branch, the single transaction, and the retry loop.
3. **Read path**: cache-aside with request coalescing, plus the Redis fallback.
4. **Data model**: MySQL tables, message and topic formats, Redis keys, and the daily partition layout.

GitHub doesn't render `.drawio` files. To view or edit them, use one of these:

- [app.diagrams.net](https://app.diagrams.net): *File → Open from → Device*, then pick the file.
- VS Code with the *Draw.io Integration* extension (`hediet.vscode-drawio`), which opens `.drawio` files in the editor.
- The draw.io desktop app.

The Markdown pages include Mermaid versions of the same diagrams, which GitHub renders inline. When the architecture changes, update both.
