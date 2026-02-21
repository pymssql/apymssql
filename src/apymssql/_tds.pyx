# cython: language_level=3
# cython: boundscheck=False
# cython: wraparound=False
# cython: cdivision=True
"""
Low-level Cython bindings for FreeTDS/db-lib.
This module provides the core TDS connection functionality.
"""

import asyncio
import datetime
import decimal
import socket
import uuid
from cpython.bytes cimport PyBytes_AS_STRING
from cpython.mem cimport PyMem_Malloc, PyMem_Free
from cpython.unicode cimport PyUnicode_DecodeUTF8
from libc.stdio cimport fprintf, snprintf, stderr
from libc.string cimport memcpy, memset, strlen, strncpy

from apymssql._tds cimport (
    DBINT, DBPROCESS, LOGINREC, RETCODE, BYTE,
    DBDATEREC2, DBCOL, DBDATETIME,
    SUCCEED, FAIL, NO_MORE_ROWS, NO_MORE_RESULTS, REG_ROW,
    INT_CANCEL, DBNOERR, DBNULL,
    SYBCHAR, SYBVARCHAR, SYBINT1, SYBINT2, SYBINT4, SYBINT8,
    SYBFLT8, SYBREAL, SYBBIT, SYBDATETIME, SYBDATETIME4,
    SYBDECIMAL, SYBNUMERIC, SYBTEXT, SYBIMAGE, SYBBINARY, SYBVARBINARY,
    SYBMSDATETIMEOFFSET,
    dbinit, dbexit, dblogin, dbloginfree, dbopen, dbclose, dbcancel,
    dbcmd, dbsqlexec, dbsqlsend, dbsqlok, dbiordesc,
    dbresults, dbnextrow, dbnumcols, dbcolname, dbcoltype, dbcollen,
    dbdatlen, dbdata, dbcount, dbconvert, dbanydatecrack,
    dbsetlogintime, dbsettime, dbtds,
    dberrhandle, dbmsghandle, EHANDLEFUNC, MHANDLEFUNC,
    DBSETLUSER, DBSETLPWD, DBSETLAPP, DBSETLCHARSET, DBSETLDBNAME,
    DBSETLENCRYPT, DBSETLVERSION, DBSETLREADONLY,
    FD_ZERO, FD_SET, fd_set, select,
)

# Constants
cdef int MAX_MSG_SIZE = 8192
cdef int MAX_CHARSET_SIZE = 100
cdef int NUMERIC_BUF_SIZE = 45

# Module state
cdef bint _initialized = False
cdef object _loop = None

# SQL Server type constants matching types.py
cdef int SQLCHAR = SYBCHAR
cdef int SQLVARCHAR = SYBVARCHAR
cdef int SQLINT1 = SYBINT1
cdef int SQLINT2 = SYBINT2
cdef int SQLINT4 = SYBINT4
cdef int SQLINT8 = SYBINT8
cdef int SQLFLT8 = SYBFLT8
cdef int SQLREAL = SYBREAL
cdef int SQLBIT = SYBBIT
cdef int SQLDATETIME = SYBDATETIME
cdef int SQLDATETIM4 = SYBDATETIME4
cdef int SQLDECIMAL = SYBDECIMAL
cdef int SQLNUMERIC = SYBNUMERIC
cdef int SQLTEXT = SYBTEXT
cdef int SQLIMAGE = SYBIMAGE
cdef int SQLBINARY = SYBBINARY
cdef int SQLVARBINARY = SYBVARBINARY
cdef int SQLDATETIMEOFFSET = SYBMSDATETIMEOFFSET

# Date/time types (SQL Server 2008+)
cdef int SQLDATE = 40
cdef int SQLTIME = 41
cdef int SQLDATETIME2 = 42

# Encryption levels
ENCRYPTION_DEFAULT = 0
ENCRYPTION_OFF = 1
ENCRYPTION_REQUEST = 2
ENCRYPTION_REQUIRE = 3

# TDS versions
TDS_4_2 = 4
TDS_5_0 = 6
TDS_7_0 = 8
TDS_7_1 = 9
TDS_7_2 = 10
TDS_7_3 = 11
TDS_7_4 = 12

# Row formats
ROW_FORMAT_TUPLE = 1
ROW_FORMAT_DICT = 2


# Error handling globals
cdef int _last_msg_no = 0
cdef int _last_msg_severity = 0
cdef int _last_msg_state = 0
cdef int _last_msg_line = 0
cdef char *_last_msg_str = <char *>PyMem_Malloc(MAX_MSG_SIZE)
cdef char *_last_msg_srv = <char *>PyMem_Malloc(MAX_MSG_SIZE)
cdef char *_last_msg_proc = <char *>PyMem_Malloc(MAX_MSG_SIZE)

# Initialize message buffers
_last_msg_str[0] = 0
_last_msg_srv[0] = 0
_last_msg_proc[0] = 0


cdef void log_debug(const char *message) noexcept:
    """Debug logging (disabled by default)."""
    # Uncomment for debugging:
    # fprintf(stderr, "DEBUG: %s\n", message)
    pass


cdef int err_handler(DBPROCESS *dbproc, int severity, int dberr, int oserr,
                     char *dberrstr, char *oserrstr) noexcept nogil:
    """Error handler for db-lib."""
    cdef char msg_buf[MAX_MSG_SIZE]

    if dberrstr == NULL:
        dberrstr = ""
    if oserrstr == NULL:
        oserrstr = ""

    # Store error information for later retrieval
    global _last_msg_no, _last_msg_severity, _last_msg_state, _last_msg_line
    global _last_msg_str, _last_msg_srv, _last_msg_proc

    if severity > _last_msg_severity:
        _last_msg_severity = severity
        _last_msg_no = dberr
        _last_msg_state = oserr

    if oserr != DBNOERR and oserr != 0:
        snprintf(msg_buf, MAX_MSG_SIZE,
                 "DB-Lib error %d, severity %d: %s (OS error: %s, code: %d)",
                 dberr, severity, dberrstr, oserrstr, oserr)
    else:
        snprintf(msg_buf, MAX_MSG_SIZE,
                 "DB-Lib error %d, severity %d: %s",
                 dberr, severity, dberrstr)

    strncpy(_last_msg_str, msg_buf, MAX_MSG_SIZE - 1)
    _last_msg_str[MAX_MSG_SIZE - 1] = 0

    return INT_CANCEL


cdef int msg_handler(DBPROCESS *dbproc, DBINT msgno, int msgstate,
                     int severity, char *msgtext, char *srvname,
                     char *procname, int line) noexcept nogil:
    """Message handler for db-lib (SQL Server messages)."""
    global _last_msg_no, _last_msg_severity, _last_msg_state, _last_msg_line
    global _last_msg_str, _last_msg_srv, _last_msg_proc

    # Only store messages with severity >= 6
    if severity < 6:
        return 0

    if severity > _last_msg_severity:
        _last_msg_severity = severity
        _last_msg_no = msgno
        _last_msg_state = msgstate
        _last_msg_line = line

        if msgtext != NULL:
            strncpy(_last_msg_str, msgtext, MAX_MSG_SIZE - 1)
            _last_msg_str[MAX_MSG_SIZE - 1] = 0
        if srvname != NULL:
            strncpy(_last_msg_srv, srvname, MAX_MSG_SIZE - 1)
            _last_msg_srv[MAX_MSG_SIZE - 1] = 0
        if procname != NULL:
            strncpy(_last_msg_proc, procname, MAX_MSG_SIZE - 1)
            _last_msg_proc[MAX_MSG_SIZE - 1] = 0

    return 0


cdef void clear_error() noexcept:
    """Clear stored error information."""
    global _last_msg_no, _last_msg_severity, _last_msg_state, _last_msg_line
    global _last_msg_str, _last_msg_srv, _last_msg_proc

    _last_msg_no = 0
    _last_msg_severity = 0
    _last_msg_state = 0
    _last_msg_line = 0
    _last_msg_str[0] = 0
    _last_msg_srv[0] = 0
    _last_msg_proc[0] = 0


def get_last_error():
    """Get the last error as a tuple (number, severity, state, line, message)."""
    return (
        _last_msg_no,
        _last_msg_severity,
        _last_msg_state,
        _last_msg_line,
        _last_msg_str.decode('utf-8', errors='replace') if _last_msg_str[0] else "",
        _last_msg_srv.decode('utf-8', errors='replace') if _last_msg_srv[0] else "",
        _last_msg_proc.decode('utf-8', errors='replace') if _last_msg_proc[0] else "",
    )


def initialize() -> None:
    """Initialize db-lib. Must be called before any other operations."""
    global _initialized

    if _initialized:
        return

    # Set up error and message handlers
    dberrhandle(<EHANDLEFUNC>err_handler)
    dbmsghandle(<MHANDLEFUNC>msg_handler)

    if dbinit() == FAIL:
        raise RuntimeError("Failed to initialize db-lib")

    _initialized = True


def shutdown() -> None:
    """Shutdown db-lib. Call when done with all connections."""
    global _initialized

    if _initialized:
        dbexit()
        _initialized = False


cdef class TDSConnection:
    """
    Low-level connection to SQL Server via FreeTDS.

    This class wraps db-lib's DBPROCESS and provides both sync and async
    methods for query execution.
    """

    cdef DBPROCESS *dbproc
    cdef bint _connected
    cdef bytes _charset
    cdef int _query_timeout
    cdef object _loop

    def __cinit__(self):
        self.dbproc = NULL
        self._connected = False
        self._charset = b'UTF-8'
        self._query_timeout = 0

    def __init__(self,
                  server: str = "localhost",
                  port: int = 1433,
                  user: str | None = None,
                  password: str | None = None,
                  database: str = "",
                  charset: str = "UTF-8",
                  appname: str | None = None,
                  login_timeout: int = 60,
                  tds_version: int | None = None,
                  encryption: int | None = None,
                  read_only: bool = False):
        """
        Create a new connection to SQL Server.

        Args:
            server: Server hostname or IP address.
            port: TCP port number.
            user: Username for authentication.
            password: Password for authentication.
            database: Initial database to connect to.
            charset: Character set for the connection.
            appname: Application name for SQL Server.
            login_timeout: Login timeout in seconds.
            tds_version: TDS protocol version (use TDS_* constants).
            encryption: Encryption level (use ENCRYPTION_* constants).
            read_only: Connect as read-only (Application Intent).
        """
        cdef LOGINREC *login
        cdef RETCODE rtc
        cdef bytes server_bytes
        cdef bytes user_bytes
        cdef bytes password_bytes
        cdef bytes appname_bytes
        cdef bytes dbname_bytes
        cdef bytes charset_bytes

        initialize()
        clear_error()

        self._charset = charset.encode('utf-8')

        # Create login record
        login = dblogin()
        if login == NULL:
            raise MemoryError("Failed to allocate login record")

        try:
            # Set login parameters
            if user:
                user_bytes = user.encode('utf-8')
                DBSETLUSER(login, <const char *>user_bytes)

            if password:
                password_bytes = password.encode('utf-8')
                DBSETLPWD(login, <const char *>password_bytes)

            # Set application name
            appname = appname or f"apymssql"
            appname_bytes = appname.encode('utf-8')
            DBSETLAPP(login, <const char *>appname_bytes)

            # Set charset
            charset_bytes = charset.encode('utf-8')
            DBSETLCHARSET(login, <const char *>charset_bytes)

            # Set database in login record (helps with Azure connections)
            if database:
                dbname_bytes = database.encode('utf-8')
                DBSETLDBNAME(login, <const char *>dbname_bytes)

            # Set TDS version
            if tds_version is not None:
                DBSETLVERSION(login, tds_version)

            # Set encryption
            if encryption is not None:
                DBSETLENCRYPT(login, encryption)

            # Set read-only intent
            if read_only:
                DBSETLREADONLY(login, 1)

            # Set login timeout
            dbsetlogintime(login_timeout)

            # Build server string
            server_str = f"{server}:{port}"
            server_bytes = server_str.encode('utf-8')

            # Connect
            self.dbproc = dbopen(login, <const char *>server_bytes)

            if self.dbproc == NULL:
                err_no, err_sev, err_state, err_line, err_msg, err_srv, err_proc = get_last_error()
                raise ConnectionError(
                    f"Failed to connect to {server}:{port}: {err_msg}"
                )

            self._connected = True

        finally:
            dbloginfree(login)

    def __dealloc__(self):
        self.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    @property
    def connected(self) -> bool:
        """Check if connection is open."""
        return self._connected

    @property
    def tds_version(self) -> tuple[int, int] | None:
        """Get TDS protocol version as tuple."""
        cdef int version = dbtds(self.dbproc)

        version_map = {
            12: (7, 4),
            11: (7, 3),
            10: (7, 2),
            9: (7, 1),
            8: (7, 0),
            6: (5, 0),
            4: (4, 2),
        }
        return version_map.get(version)

    def close(self) -> None:
        """Close the connection."""
        if self.dbproc != NULL:
            dbclose(self.dbproc)
            self.dbproc = NULL
        self._connected = False

    def cancel(self) -> None:
        """Cancel the current query."""
        if self.dbproc != NULL:
            dbcancel(self.dbproc)

    def set_query_timeout(self, timeout: int) -> None:
        """Set query timeout in seconds (0 = no timeout)."""
        if timeout < 0:
            raise ValueError("Timeout must be >= 0")
        self._query_timeout = timeout
        dbsettime(timeout)

    cdef RETCODE _execute_sql(self, const char *sql) except? FAIL:
        """Execute SQL statement (internal sync method)."""
        cdef RETCODE rtc

        clear_error()

        rtc = dbcmd(self.dbproc, sql)
        if rtc != SUCCEED:
            raise RuntimeError("Failed to set SQL command")

        rtc = dbsqlexec(self.dbproc)
        return rtc

    async def execute_sql_async(self, sql: bytes) -> None:
        """
        Execute SQL statement asynchronously.

        Args:
            sql: SQL statement as bytes.
        """
        cdef RETCODE rtc
        cdef int fd
        cdef fd_set read_fds

        clear_error()

        # Set command
        rtc = dbcmd(self.dbproc, <const char *>sql)
        if rtc != SUCCEED:
            raise RuntimeError("Failed to set SQL command")

        # Send command (non-blocking)
        rtc = dbsqlsend(self.dbproc)
        if rtc != SUCCEED:
            raise RuntimeError("Failed to send SQL command")

        # Wait for response asynchronously
        fd = dbiordesc(self.dbproc)

        loop = asyncio.get_running_loop()

        # Wait for socket to be readable
        await loop.sock_recv(
            socket.socket(fileno=fd),
            0  # We just want to wait, not actually read
        )

        # Check result
        rtc = dbsqlok(self.dbproc)
        if rtc != SUCCEED:
            err_no, err_sev, err_state, err_line, err_msg, err_srv, err_proc = get_last_error()
            raise RuntimeError(f"SQL execution failed: {err_msg}")

    def execute_sql(self, sql: bytes) -> None:
        """
        Execute SQL statement synchronously.

        Args:
            sql: SQL statement as bytes.
        """
        cdef RETCODE rtc
        rtc = self._execute_sql(<const char *>sql)
        if rtc != SUCCEED:
            err_no, err_sev, err_state, err_line, err_msg, err_srv, err_proc = get_last_error()
            raise RuntimeError(f"SQL execution failed: {err_msg}")

    cdef bint _has_results(self) noexcept nogil:
        """Check if there are results available."""
        return dbresults(self.dbproc) == SUCCEED

    cdef int _num_columns(self) noexcept nogil:
        """Get number of columns in result set."""
        return dbnumcols(self.dbproc)

    cdef tuple _get_column_info(self, int col) noexcept:
        """Get column name and type."""
        cdef char *name
        cdef int dbtype

        name = dbcolname(self.dbproc, col)
        dbtype = dbcoltype(self.dbproc, col)

        col_name = name.decode('utf-8') if name != NULL and name[0] != 0 else ""
        return (col_name, dbtype)

    cdef object _convert_value(self, BYTE *data, int dbtype, int length):
        """Convert database value to Python object."""
        cdef char buf[NUMERIC_BUF_SIZE]
        cdef int converted_len
        cdef DBDATEREC2 di

        if data == NULL or length == 0:
            return None

        # Boolean
        if dbtype == SQLBIT:
            return bool((<int *>data)[0])

        # Integer types
        if dbtype == SQLINT1:
            return int((<unsigned char *>data)[0])
        if dbtype == SQLINT2:
            return int((<short *>data)[0])
        if dbtype == SQLINT4:
            return int((<int *>data)[0])
        if dbtype == SQLINT8:
            return int((<long long *>data)[0])

        # Float types
        if dbtype == SQLREAL:
            return float((<float *>data)[0])
        if dbtype == SQLFLT8:
            return float((<double *>data)[0])

        # Decimal/Numeric
        if dbtype in (SQLDECIMAL, SQLNUMERIC):
            converted_len = dbconvert(
                self.dbproc, dbtype, data, -1,
                SYBCHAR, <BYTE *>buf, NUMERIC_BUF_SIZE
            )
            if converted_len > 0:
                with decimal.localcontext() as ctx:
                    ctx.prec = 28
                    return decimal.Decimal(buf[:converted_len].decode('utf-8'))
            return None

        # Date/time types
        if dbtype in (SQLDATETIME, SQLDATETIM4, SQLDATETIME2, SQLDATE, SQLTIME, SQLDATETIMEOFFSET):
            dbanydatecrack(self.dbproc, &di, dbtype, data)

            microseconds = di.nanosecond // 1000 if di.nanosecond else 0

            if dbtype == SQLDATE:
                return datetime.date(di.year, di.month, di.day)

            if dbtype == SQLTIME:
                return datetime.time(di.hour, di.minute, di.second, microseconds)

            if dbtype == SQLDATETIMEOFFSET:
                tz = datetime.timezone(datetime.timedelta(minutes=di.tzone))
                return datetime.datetime(
                    di.year, di.month, di.day,
                    di.hour, di.minute, di.second, microseconds, tz
                )

            return datetime.datetime(
                di.year, di.month, di.day,
                di.hour, di.minute, di.second, microseconds
            )

        # Character types
        if dbtype in (SQLCHAR, SQLVARCHAR, SQLTEXT):
            if self._charset:
                return (<char *>data)[:length].decode(self._charset, errors='replace')
            return (<char *>data)[:length]

        # Binary types
        if dbtype in (SQLBINARY, SQLVARBINARY, SQLIMAGE):
            return bytes((<char *>data)[:length])

        # UUID
        if dbtype == 36:  # SQLUNIQUEIDENTIFIER
            return uuid.UUID(bytes_le=bytes((<char *>data)[:length]))

        # Default: return as bytes
        return bytes((<char *>data)[:length])

    cdef object _fetch_row(self, int row_format):
        """Fetch next row from result set."""
        cdef int rtc
        cdef int num_cols
        cdef int col
        cdef BYTE *data
        cdef int length
        cdef int dbtype
        cdef list row_list
        cdef dict row_dict
        cdef str col_name

        rtc = dbnextrow(self.dbproc)

        if rtc == NO_MORE_ROWS:
            return None

        if rtc == FAIL:
            return None

        num_cols = dbnumcols(self.dbproc)

        if row_format == ROW_FORMAT_TUPLE:
            row_list = []
            for col in range(1, num_cols + 1):
                data = dbdata(self.dbproc, col)
                length = dbdatlen(self.dbproc, col)
                dbtype = dbcoltype(self.dbproc, col)
                row_list.append(self._convert_value(data, dbtype, length))
            return tuple(row_list)

        else:  # ROW_FORMAT_DICT
            row_dict = {}
            for col in range(1, num_cols + 1):
                data = dbdata(self.dbproc, col)
                length = dbdatlen(self.dbproc, col)
                dbtype = dbcoltype(self.dbproc, col)
                col_name = dbcolname(self.dbproc, col).decode('utf-8') if dbcolname(self.dbproc, col) else ""
                if col_name:
                    row_dict[col_name] = self._convert_value(data, dbtype, length)
            return row_dict

    def fetch_row(self, row_format: int = ROW_FORMAT_TUPLE):
        """Fetch next row (sync)."""
        return self._fetch_row(row_format)

    cdef int _rows_affected(self) noexcept nogil:
        """Get number of rows affected by last query."""
        return dbcount(self.dbproc)

    @property
    def rows_affected(self) -> int:
        """Number of rows affected by last query."""
        return self._rows_affected()

    cdef bint _next_result(self) noexcept nogil:
        """Move to next result set."""
        return dbresults(self.dbproc) == SUCCEED

    def next_result(self) -> bool:
        """Move to next result set."""
        return self._next_result()

    def get_column_descriptions(self) -> list[tuple]:
        """
        Get column descriptions for DB-API cursor.description.

        Returns list of tuples: (name, type_code, display_size,
                                 internal_size, precision, scale, null_ok)
        """
        cdef int num_cols
        cdef int col
        cdef char *name
        cdef int dbtype
        cdef int max_len

        if not self._has_results():
            return []

        num_cols = dbnumcols(self.dbproc)
        descriptions = []

        for col in range(1, num_cols + 1):
            name = dbcolname(self.dbproc, col)
            dbtype = dbcoltype(self.dbproc, col)
            max_len = dbcollen(self.dbproc, col)

            col_name = name.decode('utf-8') if name != NULL and name[0] != 0 else ""

            # Map SQL Server type to DB-API type code
            type_code = self._map_type_to_api(dbtype)

            # For numeric types, get precision and scale
            precision = None
            scale = None
            if dbtype in (SQLDECIMAL, SQLNUMERIC):
                precision = 18  # Default, should get from metadata
                scale = 0

            descriptions.append((
                col_name,
                type_code,
                None,  # display_size
                max_len,
                precision,
                scale,
                None,  # null_ok
            ))

        return descriptions

    cdef int _map_type_to_api(self, int dbtype) noexcept nogil:
        """Map SQL Server type to DB-API type code."""
        if dbtype in (SQLCHAR, SQLVARCHAR, SQLTEXT):
            return 1  # STRING
        if dbtype in (SQLBINARY, SQLVARBINARY, SQLIMAGE):
            return 2  # BINARY
        if dbtype in (SQLINT1, SQLINT2, SQLINT4, SQLINT8, SQLBIT, SQLREAL, SQLFLT8):
            return 3  # NUMBER
        if dbtype in (SQLDATETIME, SQLDATETIM4, SQLDATE, SQLTIME, SQLDATETIME2):
            return 4  # DATETIME
        if dbtype in (SQLDECIMAL, SQLNUMERIC):
            return 5  # DECIMAL
        return 1  # Default to STRING


# Module-level functions for DB-API compatibility
def get_dbversion() -> str:
    """Get db-lib version string."""
    return "FreeTDS via apymssql"


def set_login_timeout(timeout: int) -> None:
    """Set default login timeout in seconds."""
    dbsetlogintime(timeout)


def set_query_timeout(timeout: int) -> None:
    """Set default query timeout in seconds."""
    dbsettime(timeout)
