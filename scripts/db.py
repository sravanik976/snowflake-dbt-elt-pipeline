import os

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

load_dotenv()


def source_url() -> str:
    return (
        "postgresql+psycopg2://"
        f"{os.getenv('SOURCE_DB_USER', 'tlc')}:{os.getenv('SOURCE_DB_PASSWORD', 'tlc')}"
        f"@{os.getenv('SOURCE_DB_HOST', 'localhost')}:{os.getenv('SOURCE_DB_PORT', '5433')}"
        f"/{os.getenv('SOURCE_DB_NAME', 'tlc_oltp')}"
    )


def source_engine() -> Engine:
    return create_engine(source_url(), pool_pre_ping=True)
