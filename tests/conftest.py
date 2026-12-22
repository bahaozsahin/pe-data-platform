import os

import psycopg
import pytest
from psycopg.rows import dict_row

from pe_platform import storage


@pytest.fixture
def connect(monkeypatch):
    """Keep synthetic publication and warehouse tests in the disposable database."""
    if not os.getenv("PUBLICATION_TEST_HOST"):
        pytest.skip("needs publication_test")

    def connect():
        return psycopg.connect(
            dbname="publication_test",
            host=os.environ["PUBLICATION_TEST_HOST"],
            user="warehouse",
            password=os.environ["WAREHOUSE_PASSWORD"],
            row_factory=dict_row,
        )

    monkeypatch.setattr(storage, "warehouse", connect)
    return connect
