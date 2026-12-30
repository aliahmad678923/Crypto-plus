"""PostgreSQL connection, used by the ingestor, the workers and the API."""
import psycopg
from psycopg.rows import dict_row

from settings import settings

# database
def connect() -> psycopg.Connection:
    """Open a new connection. Rows come back as dictionaries."""
    return psycopg.connect(settings.database_url, row_factory=dict_row)
