import logging
import os
from datetime import datetime, timezone

import pandas as pd
import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table, create_engine
from sqlalchemy.dialects.postgresql import insert as pg_insert
from urllib3.util.retry import Retry

load_dotenv()
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("ingestion")

API_URL = os.getenv("API_URL", "https://jsonplaceholder.typicode.com/users")
DATABASE_URL = os.getenv("DATABASE_URL")
EMAIL_REGEX = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"

metadata = MetaData()
users = Table(
    "ingested_users",
    metadata,
    Column("source_id", Integer, primary_key=True),
    Column("name", String(160), nullable=False),
    Column("email", String(255), nullable=False),
    Column("city", String(120)),
    Column("company", String(160)),
    Column("ingested_at", DateTime(timezone=True), nullable=False),
)


def extract():
    """Coleta os dados da API com timeout e retentativas."""
    retry = Retry(
        total=4,
        backoff_factor=0.7,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    response = session.get(API_URL, timeout=(5, 30))
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, list):
        raise ValueError("A API não retornou uma lista JSON.")
    log.info("Registros recebidos: %s", len(data))
    return data


def transform(records):
    """Normaliza, valida e deduplica. Retorna (DataFrame limpo, total rejeitado)."""
    df = pd.json_normalize(records).rename(
        columns={"id": "source_id", "address.city": "city", "company.name": "company"}
    )
    for col in ["source_id", "name", "email", "city", "company"]:
        if col not in df:
            df[col] = None

    df["name"] = df["name"].astype("string").str.strip()
    df["email"] = df["email"].astype("string").str.strip().str.lower()
    df["source_id"] = pd.to_numeric(df["source_id"], errors="coerce")

    valid = (
        df["source_id"].notna()
        & df["name"].notna()
        & df["name"].ne("")
        & df["email"].str.match(EMAIL_REGEX, na=False)
    )
    rejected = int((~valid).sum())

    clean = df.loc[valid, ["source_id", "name", "email", "city", "company"]].copy()
    clean["source_id"] = clean["source_id"].astype(int)

    before = len(clean)
    clean = clean.drop_duplicates("source_id", keep="last")
    rejected += before - len(clean)

    clean = clean.astype(object).where(clean.notna(), None)  # NaN/NA -> NULL no banco
    clean["ingested_at"] = datetime.now(timezone.utc)
    log.info("Válidos: %s | rejeitados: %s", len(clean), rejected)
    return clean, rejected


def load(df, engine):
    """Carga em lotes com UPSERT (idempotente)."""
    if df.empty:
        return 0
    rows = df.to_dict(orient="records")
    with engine.begin() as conn:
        for start in range(0, len(rows), 500):
            stmt = pg_insert(users).values(rows[start : start + 500])
            stmt = stmt.on_conflict_do_update(
                index_elements=["source_id"],
                set_={
                    c: getattr(stmt.excluded, c)
                    for c in ["name", "email", "city", "company", "ingested_at"]
                },
            )
            conn.execute(stmt)
    return len(rows)


def main():
    if not DATABASE_URL:
        raise RuntimeError("Configure DATABASE_URL no arquivo .env")
    engine = create_engine(DATABASE_URL, pool_pre_ping=True)
    metadata.create_all(engine)
    started = datetime.now(timezone.utc)
    try:
        raw = extract()
        clean, rejected = transform(raw)
        loaded = load(clean, engine)
        log.info(
            "Concluído | recebidos=%d | carregados=%d | rejeitados=%d | duração=%s",
            len(raw),
            loaded,
            rejected,
            datetime.now(timezone.utc) - started,
        )
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
