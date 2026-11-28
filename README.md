# Python Data Ingestion Pipeline

Pipeline de dados que coleta registros de uma API REST, valida e transforma com Pandas e carrega no PostgreSQL de forma idempotente (UPSERT).

> Projeto demonstrativo. A fonte padrão é a [JSONPlaceholder](https://jsonplaceholder.typicode.com/), uma API pública com dados fictícios. Não há dados reais de clientes.

## Fluxo

```mermaid
flowchart LR
    A[API REST] --> B[Extract<br/>timeout + retry]
    B --> C[Validate<br/>campos, e-mail, tipos]
    C --> D[Transform<br/>Pandas]
    D --> E[Load<br/>UPSERT em lotes]
    E --> F[(PostgreSQL)]
```

## Recursos

- **Extração resiliente:** timeout, retentativas com backoff e `raise_for_status`.
- **Qualidade de dados:** normalização de JSON aninhado, limpeza de strings, validação de e-mail e deduplicação por chave de origem.
- **Carga idempotente:** `INSERT ... ON CONFLICT DO UPDATE` em lotes de 500; reprocessar não duplica registros.
- **Observabilidade:** logs com registros recebidos, válidos, rejeitados e duração da execução.
- **Testes** da etapa de transformação.

## Stack

Python 3.10+, Requests, Pandas, SQLAlchemy, PostgreSQL.

## Como executar

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env             # ajuste o DATABASE_URL
python main.py
```

## Testes

```bash
pip install -r requirements-dev.txt
pytest
```

## Vídeo de apresentação

O script que gera o vídeo do projeto está em `video/gen_video.py` (requer `numpy`, `Pillow` e `ffmpeg`).

## Estrutura

```
.
├── main.py              # extract, transform, load
├── tests/               # testes da transformação
├── video/gen_video.py   # gerador do vídeo de apresentação
├── requirements.txt
├── requirements-dev.txt
└── .env.example
```
