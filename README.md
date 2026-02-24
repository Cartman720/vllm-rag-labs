# vLLM RAG Lab

A showcase/lab project demonstrating a modern RAG (Retrieval-Augmented Generation) stack with custom LLM inference, async message processing via Temporal, and vector search.

## Table of Contents

- [Architecture](#architecture)
- [Streaming](#streaming)
- [Project Structure](#project-structure)
- [Tech Stack](#tech-stack)
- [Getting Started](#getting-started)
- [Commit Messages](#commit-messages)

## Architecture

```mermaid
flowchart TB
    subgraph ClientLayer
        Frontend[Frontend]
    end

    subgraph APILayer
        FastAPI[FastAPI API]
        ThreadsRouter[Threads Router]
    end

    subgraph OrchestrationLayer
        Temporal[Temporal Server]
        Worker[Temporal Worker]
    end

    subgraph DataLayer
        Postgres[(PostgreSQL)]
        Redis[(Redis Streams)]
    end

    subgraph AgentLayer
        ChatWorkflow[ChatAgentWorkflow]
        TemporalAgent[TemporalAgent]
        PydanticAgent[Pydantic AI Agent]
        LLM[LLM Provider]
    end

    Frontend -->|HTTP/SSE| FastAPI
    ThreadsRouter --> Temporal
    ThreadsRouter --> Postgres
    ThreadsRouter -->|XREAD| Redis
    Temporal --> Worker
    Worker --> ChatWorkflow
    ChatWorkflow --> TemporalAgent
    TemporalAgent --> PydanticAgent
    PydanticAgent --> LLM
    ChatWorkflow --> Postgres
    ChatWorkflow -->|XADD stream| Redis
```

### Component Descriptions

**FastAPI API** – Receives HTTP requests, creates messages in the database, starts Temporal workflows, and serves SSE streams. The threads router handles thread and message CRUD plus the streaming endpoint.

**Temporal** – Provides durable workflow orchestration. Workflows survive process restarts and support automatic retries. The ChatAgentWorkflow runs under Temporal and coordinates the agent execution.

**Temporal Worker** – Runs workflows and activities. Hosts the ChatAgentWorkflow and activities such as `update_message_status`, `get_chat_history`, `update_assistant_message_content`, and `push_final_stream_state`.

**ChatAgentWorkflow** – Coordinates the agent run. Passes `stream_key` and `redis_url` via `StreamDeps` to the TemporalAgent for streaming. Manages message status updates and persistence.

**Redis Streams** – Pub/sub bridge between the worker (writer) and the API (reader). The worker XADDs streaming chunks; the API XREADs and forwards them as SSE events to the client.

**PostgreSQL** – Stores threads and messages. Used for chat history and message persistence.

### Configuration

| Variable    | Description              | Default                    |
|-------------|--------------------------|----------------------------|
| `REDIS_URL` | Redis connection URL     | `redis://localhost:6379/0` |
| Temporal    | Temporal server address  | Configured in worker/client |

## Streaming

The system streams token-by-token (chunk-by-chunk) display of LLM output to the client via Server-Sent Events (SSE).

### High-Level Flow

```mermaid
flowchart LR
    subgraph Client
        Browser[Browser/Frontend]
    end

    subgraph API
        POST[POST /threads/message]
    end

    subgraph Worker
        Workflow[ChatAgentWorkflow]
        ModelActivity[Model Stream Activity]
        EventHandler[event_stream_handler]
    end

    subgraph Redis
        Stream[(Redis Stream)]
    end

    Browser -->|1. Send message| POST
    POST -->|2. Start workflow| Workflow
    POST -->|3. 200 + SSE stream| Browser
    Workflow --> ModelActivity
    ModelActivity -->|4. Stream events| EventHandler
    EventHandler -->|5. XADD chunks| Stream
    POST -->|6. XREAD block| Stream
    POST -->|7. SSE events| Browser
```

### Request Lifecycle

```mermaid
sequenceDiagram
    participant Client
    participant API
    participant Temporal
    participant Worker
    participant Redis
    participant LLM

    Client->>API: POST /threads/message
    API->>API: Create user_message, assistant_message
    API->>API: Set stream_key, commit
    API->>Temporal: Start ChatAgentWorkflow
    API-->>Client: 200 + SSE stream (meta event then content)

    Worker->>Worker: Execute workflow
    Worker->>LLM: Model request (stream)
    loop Each token/chunk
        LLM-->>Worker: PartDeltaEvent
        Worker->>Redis: XADD streaming payload
        Redis-->>API: XREAD returns new entry
        API-->>Client: SSE data
    end

    LLM-->>Worker: Final result
    Worker->>Worker: push_final_stream_state
    Worker->>Redis: XADD completed payload
    API-->>Client: SSE completed, close connection
```

### Stream Key Format

```
chat-{thread_id}-{user_message_id}-{assistant_message_id}
```

### Payload Format

First SSE event (metadata):

```json
{"type": "meta", "thread_id": "...", "user_message_id": "...", "assistant_message_id": "..."}
```

While streaming:

```json
{"text": "accumulated text so far", "status": "streaming"}
```

On completion:

```json
{"text": "Full assistant response.", "status": "completed"}
```

- **text**: Accumulated response text. Each push contains the full text up to that point.
- **status**: `"streaming"` while generating, `"completed"` when done.

### API Endpoints

**POST /threads/message** – Creates user and assistant messages, starts ChatAgentWorkflow, and returns an SSE stream. The first event is a meta payload with `thread_id`, `user_message_id`, and `assistant_message_id`; subsequent events are streaming content until `status: "completed"`.

**GET /threads/{thread_id}/message/{message_id}/stream** – Reconnect to an existing assistant message stream (e.g. after a disconnect). `message_id` must be the assistant message ID.

### Component Roles

- **Event stream handler** ([apps/worker/src/worker/workflows/agent_workflow.py](apps/worker/src/worker/workflows/agent_workflow.py)) – Runs in model activity, accumulates text from PartDeltaEvent/PartEndEvent, pushes to Redis on each text change.
- **push_final_stream_state** ([apps/worker/src/worker/activities/messages.py](apps/worker/src/worker/activities/messages.py)) – Fallback activity that pushes full `result.output` to Redis when workflow completes.
- **_stream_sse** ([apps/api/src/routes/threads.py](apps/api/src/routes/threads.py)) – Reads Redis stream via XREAD, yields SSE-formatted events.

## Project Structure

```
vllm-rag-lab/
├── apps/
│   ├── api/         # FastAPI (threads, messages, SSE)
│   └── worker/      # Temporal worker (ChatAgentWorkflow)
├── packages/
│   ├── agent/       # Pydantic AI agent
│   └── db/          # SQLAlchemy models, Alembic
└── README.md
```

## Tech Stack

| Layer          | Technology                          |
|----------------|-------------------------------------|
| **API**        | FastAPI                             |
| **Orchestration** | Temporal                         |
| **Agent**      | Pydantic AI (vLLM model)            |
| **Streaming**  | Redis Streams + SSE                 |
| **Persistence** | PostgreSQL                         |
| **LLM**        | vLLM (custom/self-hosted inference) |

## Getting Started

### Prerequisites

- Python 3.13+
- Redis
- PostgreSQL with pgvector extension
- Temporal Server
- vLLM (for local model inference)

### Backend API

```bash
cd apps/api
uv sync
uv run uvicorn main:app --reload
```

### Temporal Worker

```bash
cd apps/worker
uv sync
uv run python main.py
```

### Database migrations

From project root (requires Postgres running):

```bash
uv run alembic upgrade head
```

Or from the db package:

```bash
cd packages/db && uv run alembic upgrade head
```

### Environment

Create `.env` files in each app with the appropriate configuration (Redis URL, PostgreSQL connection string, Temporal address, vLLM endpoint, etc.).

## Commit Messages

This project uses [Conventional Commits](https://www.conventionalcommits.org/) enforced via [pre-commit](https://pre-commit.com/) and [Commitizen](https://commitizen-tools.github.io/commitizen/) (Python-based, no Node.js required).

### Setup (one-time)

```bash
uv tool run pre-commit install --hook-type commit-msg
```

### Format

```
<type>(<scope>): <description>

[optional body]
[optional footer]
```

**Types:** `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`, `build`, `ci`, `chore`

**Examples:**
- `feat: add pgvector RAG tool`
- `fix(api): resolve Redis connection timeout`
- `docs: update architecture diagram`

### Interactive commit (optional)

```bash
uv tool run cz commit
```

## License

MIT
