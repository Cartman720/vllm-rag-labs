# vLLM RAG Lab

A showcase/lab project demonstrating a modern RAG (Retrieval-Augmented Generation) stack with custom LLM inference, async message processing, and vector search.

## Tech Stack

| Layer | Technology |
|-------|------------|
| **Backend** | FastAPI (initiates agent via Redis) |
| **Agent** | Pydantic AI (vLLM model, pgvector tool) |
| **Message Queue** | Redis (async agent execution) |
| **RAG** | pgvector (agent tool for document retrieval) |
| **LLM** | vLLM (custom/self-hosted inference) |
| **Frontend** | Next.js (chat UI) |

## Architecture

FastAPI receives requests and initiates the Pydantic AI agent via Redis. The agent runs asynchronously, uses vLLM for inference, and has tools like pgvector for RAG retrieval.

```mermaid
flowchart TD
    subgraph Client
        NextJS[Next.js Chat UI]
    end

    subgraph Backend
        FastAPI[FastAPI initiates agent]
        Redis[(Redis enqueue agent)]
    end

    subgraph Agent["Pydantic AI Agent"]
        vLLM[vLLM model]
        pgvector[pgvector RAG tool]
    end

    NextJS --> FastAPI
    FastAPI --> Redis
    Redis --> Agent
    Agent --> vLLM
    Agent --> pgvector
```

## Project Structure

```
vllm-rag-lab/
├── apps/
│   ├── backend/     # FastAPI (agent init via Redis)
│   └── frontend/    # Next.js chat interface
└── README.md
```

## Prerequisites

- Python 3.13+
- Node.js 18+
- Redis
- PostgreSQL with pgvector extension
- vLLM (for local model inference)

## Getting Started

### Backend

```bash
cd apps/backend
uv sync
uv run uvicorn main:app --reload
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

### Frontend

```bash
cd apps/frontend
npm install
npm run dev
```

### Environment

Create `.env` files in each app with the appropriate configuration (Redis URL, PostgreSQL connection string, vLLM endpoint, etc.).

## Commit Messages

This project uses [Conventional Commits](https://www.conventionalcommits.org/) enforced via [pre-commit](https://pre-commit.com/) and [Commitizen](https://commitizen-tools.github.io/commitizen/) (Python-based, no Node.js required).

### Setup (one-time)

```bash
# Install pre-commit (Python) and enable the commit-msg hook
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
- `fix(backend): resolve Redis connection timeout`
- `docs: update architecture diagram`

### Interactive commit (optional)

```bash
uv tool run cz commit
```

## License

MIT
