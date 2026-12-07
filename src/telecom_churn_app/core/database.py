from functools import lru_cache
from typing import Iterator

from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from telecom_churn_app.core.config import settings


@lru_cache(maxsize=1)
def get_engine():
    """Create and reuse the SQLAlchemy database engine."""

    return create_engine(
        settings.database_url,
        pool_pre_ping=True,
    )


@lru_cache(maxsize=1)
def get_session_factory():
    """Create and reuse the SQLAlchemy session factory."""

    return sessionmaker(
        bind=get_engine(),
        autoflush=False,
        expire_on_commit=False,
    )


def get_db() -> Iterator[Session]:
    """Provide a database session and close it after use."""

    session = get_session_factory()()

    try:
        yield session
    finally:
        session.close()
