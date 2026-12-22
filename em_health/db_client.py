# **************************************************************************
# *
# * Authors:     Grigory Sharov (gsharov@mrclmb.ac.uk) [1]
# *
# * [1] MRC Laboratory of Molecular Biology (MRC-LMB)
# *
# * This program is free software; you can redistribute it and/or modify
# * it under the terms of the GNU General Public License as published by
# * the Free Software Foundation; either version 3 of the License, or
# * (at your option) any later version.
# *
# * This program is distributed in the hope that it will be useful,
# * but WITHOUT ANY WARRANTY; without even the implied warranty of
# * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# * GNU General Public License for more details.
# *
# * You should have received a copy of the GNU General Public License
# * along with this program; if not, write to the Free Software
# * Foundation, Inc., 59 Temple Place, Suite 330, Boston, MA
# * 02111-1307  USA
# *
# *  All comments concerning this program package may be sent to the
# *  e-mail address 'gsharov@mrclmb.ac.uk'
# *
# **************************************************************************

import os
import re
import logging
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Literal, Any
import psycopg
from psycopg import sql

from em_health.config import SQL_DIR
from em_health.utils.tools import logger, PG_LOG_LEVELS

# psql-style quoted variable, e.g. :'var_data_chunk_size'
SQL_VARIABLE_RE = re.compile(r":'(var_\w+)'")
# Latest schema version = highest migrations/NNN.sql (same rule as init-db.sh and reset-db.sh)
SCHEMA_VERSION = max(int(p.stem) for p in (SQL_DIR / "migrations").glob("[0-9][0-9][0-9].sql"))


class BaseDBClient(ABC):
    """Abstract base class for a database client."""
    def __init__(self,
                 db_name: str,
                 default_port: int,
                 **kwargs):
        self.db_name = db_name
        if "username" in kwargs:
            self.username = kwargs["username"]
            self.password = os.getenv(kwargs["password"])
        else:
            self.username = "emhealth"
            self.password = os.getenv("POSTGRES_EMHEALTH_PASSWORD")
        self.port = default_port
        # only migrate() connects to a database with another schema version
        self.check_schema = kwargs.get("check_schema", True)
        self._conn: psycopg.Connection | None = None
        self._cur: psycopg.Cursor | None = None

        if not self.password:
            raise ValueError("Password is not set")

    @property
    def conn(self) -> psycopg.Connection:
        if self._conn is None:
            raise RuntimeError("Database is not connected")
        return self._conn

    @property
    def cur(self) -> psycopg.Cursor:
        if self._cur is None:
            raise RuntimeError("Database is not connected")
        return self._cur

    def __enter__(self):
        try:
            self.connect()
            return self
        except Exception as e:
            logger.error("Connection failed: %s", e)
            raise

    def __exit__(self, exc_type, exc_value, traceback):
        """ Close the connection. The connection is in autocommit mode: statements that must succeed
        or fail together run in a conn.transaction() block, which commits or rolls back by itself. """
        if self._conn:
            self._conn.close()
            logger.info("Connection closed.")

    @abstractmethod
    def connect(self):
        ...

    @staticmethod
    def get_path(target: str) -> Path:
        """Build a full path starting from the em_health/sql directory.
        :param target: Relative path to the target file (e.g. "folder1/folder2/file.sql").
        :return: Absolute Path object.
        """
        return (SQL_DIR / Path(target)).resolve()


class PgClient(BaseDBClient):
    """ PostgreSQL DB client. """
    def __init__(self, db_name: str, **kwargs):
        super().__init__(db_name, 5432, **kwargs)
        self.host = 'localhost'

    @staticmethod
    def postgres_notice_handler(notice):
        # severity_nonlocalized is always English, severity depends on the server lc_messages
        level = PG_LOG_LEVELS.get(notice.severity_nonlocalized, logging.INFO)
        logger.log(level, notice.message_primary)

    def connect(self):
        self._conn = psycopg.connect(
            host=self.host,
            port=self.port,
            dbname=self.db_name,
            user=self.username,
            password=self.password,
            application_name="EMHealth",
            autocommit=True
        )
        self._conn.add_notice_handler(self.postgres_notice_handler)
        self._cur = self._conn.cursor()
        logger.info("Connected to PostgreSQL %s@%s: database %s",
                    self.username, self.host, self.db_name)
        if self.check_schema:
            self.check_schema_version()

    def check_schema_version(self) -> None:
        """ Stop if the database schema version differs from the application one. """
        db_ver = self.run_query("SELECT version FROM public.schema_info", fetch="one")[0]
        if db_ver < SCHEMA_VERSION:
            raise RuntimeError(f"Database {self.db_name} schema v{db_ver} is older than the application "
                               f"schema v{SCHEMA_VERSION}. Run 'emhealth update'")
        if db_ver > SCHEMA_VERSION:
            raise RuntimeError(f"Database {self.db_name} schema v{db_ver} is newer than the application "
                               f"schema v{SCHEMA_VERSION}. Upgrade EMHealth: 'pip install -U em_health'")

    def execute_file(self,
                     fn,
                     variables: dict[str, str] | None = None) -> None:
        """ Execute an SQL file.
        Variables use psql syntax :'var_name', so the same file also works with 'psql -v'.
        Values are quoted as SQL literals, so quotes inside a value cannot end the string.
        :param fn: Path to the .sql file.
        :param variables: Dictionary of variable names and values.
        """
        if not os.path.exists(fn):
            raise FileNotFoundError(fn)
        with open(fn) as f:
            raw_sql = f.read()

        variables = variables or {}

        def substitute(match: re.Match) -> str:
            name = match.group(1)
            if name not in variables:
                raise ValueError(f"SQL variable '{name}' in {fn} has no value")
            return sql.Literal(variables[name]).as_string(self.conn)

        raw_sql = SQL_VARIABLE_RE.sub(substitute, raw_sql)

        # several statements without parameters are sent in one message, which Postgres runs as one transaction
        self.cur.execute(raw_sql)

    def run_query(
            self,
            query: str,
            identifiers: dict[str, str] | None = None,
            strings: dict[str, Any] | None = None,
            values: tuple | None = None,
            fetch: Literal["one", "all", None] = None
    ):
        """
        Execute an SQL query and optionally return results. The connection is in autocommit mode,
        so the query is committed right away unless it runs inside a conn.transaction() block.

        :param query: SQL query string with placeholders for identifiers and literals.
        :param identifiers: dict for table/column identifiers, safely quoted.
        :param strings: dict for literal values embedded in the query text with sql.Literal.
            Use only where Postgres does not accept bound parameters (DDL such as
            CREATE SERVER / USER MAPPING options). Everything else should use values.
        :param values: tuple for parameterized query values (%s placeholders).
        :param fetch: "one" returns one row, "all" all rows, None nothing.
        """
        # Compose SQL query with identifiers and literals
        format_args: dict[str, sql.Composable] = {}

        if identifiers:
            format_args.update({k: sql.Identifier(*v.split(".")) for k, v in identifiers.items()})
        if strings:
            format_args.update({k: sql.Literal(v) for k, v in strings.items()})

        sql_query = sql.SQL(query).format(**format_args)

        # don't render strings (e.g. FDW passwords) into the log
        masked_args = {**format_args, **{k: sql.SQL("'***'") for k in strings or {}}}
        log_query = sql.SQL(query).format(**masked_args).as_string(self.conn)
        logger.debug("Executing query: %s\n\tvalues: %r", log_query, values)

        self.cur.execute(sql_query, values)

        if fetch == "one":
            return self.cur.fetchone()
        if fetch == "all":
            return self.cur.fetchall()
        return None
