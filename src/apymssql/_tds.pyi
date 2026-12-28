"""Type stubs for apymssql._tds Cython module."""

import threading
from typing import Optional, Tuple, List, Any

# Constants
ENCRYPTION_DEFAULT: int
ENCRYPTION_OFF: int
ENCRYPTION_REQUEST: int
ENCRYPTION_REQUIRE: int

TDS_4_2: int
TDS_5_0: int
TDS_7_0: int
TDS_7_1: int
TDS_7_2: int
TDS_7_3: int
TDS_7_4: int

ROW_FORMAT_TUPLE: int
ROW_FORMAT_DICT: int

def initialize() -> None: ...
def shutdown() -> None: ...
def get_dbversion() -> str: ...
def set_login_timeout(timeout: int) -> None: ...
def set_query_timeout(timeout: int) -> None: ...
def get_last_error() -> Tuple[int, int, int, int, str, str, str]: ...

class TDSConnection:
    dbproc: Any
    lock: threading.RLock
    request: int
    
    def __init__(
        self,
        server: str = ...,
        port: int = ...,
        user: Optional[str] = ...,
        password: Optional[str] = ...,
        database: str = ...,
        charset: str = ...,
        appname: Optional[str] = ...,
        login_timeout: int = ...,
        tds_version: Optional[int] = ...,
        encryption: Optional[int] = ...,
        read_only: bool = ...,
    ) -> None: ...
    
    @property
    def connected(self) -> bool: ...
    
    @property
    def tds_version(self) -> Optional[Tuple[int, int]]: ...
    
    def close(self) -> None: ...
    def cancel(self) -> None: ...
    def set_query_timeout(self, timeout: int) -> None: ...
    def is_alive(self) -> bool: ...
    def execute_sql(self, sql: bytes) -> int: ...
    def reset(self, sql: bytes = ...) -> None: ...
    def fetch_row(self, row_format: int = ..., request: Optional[int] = ...) -> Any: ...
    def fetch_block(
        self, row_format: int, size: Optional[int], request: Optional[int], rows: List[Any],
    ) -> bool: ...
    def fetch_rows(
        self, row_format: int = ..., size: Optional[int] = ..., request: Optional[int] = ...,
        rows: Optional[List[Any]] = ...,
    ) -> List[Any]: ...
    def next_result(self, request: Optional[int] = ...) -> bool: ...
    def get_column_descriptions(self) -> List[Tuple]: ...
    
    @property
    def rows_affected(self) -> int: ...
    
    def __enter__(self) -> TDSConnection: ...
    def __exit__(self, exc_type, exc_val, exc_tb) -> None: ...
