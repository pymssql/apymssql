# cython: language_level=3
# cython: boundscheck=False
# cython: wraparound=False
# cython: cdivision=True
"""
Low-level Cython bindings for FreeTDS/db-lib.
This module provides the core TDS connection functionality.
"""

import datetime
import decimal
import uuid
from cpython.mem cimport PyMem_Malloc, PyMem_Free
from libc.stdio cimport snprintf
from libc.string cimport strncpy

from apymssql._tds cimport (
    DBINT, DBPROCESS, LOGINREC, RETCODE, BYTE,
    SUCCEED, FAIL, NO_MORE_ROWS,
    INT_CANCEL, DBNOERR,
    SYBCHAR, SYBVARCHAR, SYBINT1, SYBINT2, SYBINT4, SYBINT8,
    SYBFLT8, SYBREAL, SYBBIT, SYBDATETIME, SYBDATETIME4,
    SYBDECIMAL, SYBNUMERIC, SYBTEXT, SYBIMAGE, SYBBINARY, SYBVARBINARY,
    dbinit, dbexit, dblogin, dbloginfree, dbopen, dbclose, dbcancel,
    dbcmd, dbsqlexec, dbsqlsend, dbsqlok, dbiordesc,
    dbresults, dbnextrow, dbnumcols, dbcolname, dbcoltype, dbcollen,
    dbdatlen, dbdata, dbcount, dbconvert,
    dbsetlogintime, dbsettime, dbtds,
    dberrhandle, dbmsghandle, EHANDLEFUNC, MHANDLEFUNC,
    DBSETLUSER, DBSETLPWD, DBSETLAPP, DBSETLCHARSET, DBSETLDBNAME,
    DBSETLENCRYPT, DBSETLVERSION, DBSETLREADONLY,
)

# Compile-time constants
DEF MAX_MSG_SIZE = 8192
DEF NUMERIC_BUF_SIZE = 45

# Module state
cdef bint _initialized = False

# SQL Server type constants (runtime, from .pxd)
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
cdef char *_last_msg_str = NULL
cdef char *_last_msg_srv = NULL
cdef char *_last_msg_proc = NULL


cdef void _init_msg_buffers():
    """Initialize message buffers."""
    global _last_msg_str, _last_msg_srv, _last_msg_proc
    if _last_msg_str == NULL:
        _last_msg_str = <char *>PyMem_Malloc(MAX_MSG_SIZE)
        if _last_msg_str != NULL:
            _last_msg_str[0] = 0
    if _last_msg_srv == NULL:
        _last_msg_srv = <char *>PyMem_Malloc(MAX_MSG_SIZE)
        if _last_msg_srv != NULL:
            _last_msg_srv[0] = 0
    if _last_msg_proc == NULL:
        _last_msg_proc = <char *>PyMem_Malloc(MAX_MSG_SIZE)
        if _last_msg_proc != NULL:
            _last_msg_proc[0] = 0


cdef int err_handler(DBPROCESS *dbproc, int severity, int dberr, int oserr,
                     char *dberrstr, char *oserrstr) noexcept nogil:
    """Error handler for db-lib."""
    global _last_msg_no, _last_msg_severity, _last_msg_state, _last_msg_line
    global _last_msg_str

    cdef char *err_str
    # Use C-style conditional
    if dberrstr != NULL:
        err_str = dberrstr
    else:
        err_str = ""

    if severity > _last_msg_severity:
        _last_msg_severity = severity
        _last_msg_no = dberr
        _last_msg_state = oserr

    if _last_msg_str != NULL:
        if oserr != DBNOERR and oserr != 0:
            snprintf(_last_msg_str, MAX_MSG_SIZE,
                     "DB-Lib error %d, severity %d: %s (OS error: %d)",
                     dberr, severity, err_str, oserr)
        else:
            snprintf(_last_msg_str, MAX_MSG_SIZE,
                     "DB-Lib error %d, severity %d: %s",
                     dberr, severity, err_str)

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

        if msgtext != NULL and _last_msg_str != NULL:
            strncpy(_last_msg_str, msgtext, MAX_MSG_SIZE - 1)
            _last_msg_str[MAX_MSG_SIZE - 1] = 0
        if srvname != NULL and _last_msg_srv != NULL:
            strncpy(_last_msg_srv, srvname, MAX_MSG_SIZE - 1)
            _last_msg_srv[MAX_MSG_SIZE - 1] = 0
        if procname != NULL and _last_msg_proc != NULL:
            strncpy(_last_msg_proc, procname, MAX_MSG_SIZE - 1)
            _last_msg_proc[MAX_MSG_SIZE - 1] = 0

    return 0


cdef void clear_error():
    """Clear stored error information."""
    global _last_msg_no, _last_msg_severity, _last_msg_state, _last_msg_line
    global _last_msg_str, _last_msg_srv, _last_msg_proc

    _last_msg_no = 0
    _last_msg_severity = 0
    _last_msg_state = 0
    _last_msg_line = 0
    if _last_msg_str != NULL:
        _last_msg_str[0] = 0
    if _last_msg_srv != NULL:
        _last_msg_srv[0] = 0
    if _last_msg_proc != NULL:
        _last_msg_proc[0] = 0


def get_last_error():
    """Get the last error as a tuple (number, severity, state, line, message, server, procedure)."""
    cdef str msg = ""
    cdef str srv = ""
    cdef str proc = ""

    if _last_msg_str != NULL and _last_msg_str[0] != 0:
        msg = _last_msg_str.decode('utf-8', errors='replace')
    if _last_msg_srv != NULL and _last_msg_srv[0] != 0:
        srv = _last_msg_srv.decode('utf-8', errors='replace')
    if _last_msg_proc != NULL and _last_msg_proc[0] != 0:
        proc = _last_msg_proc.decode('utf-8', errors='replace')

    return (
        _last_msg_no,
        _last_msg_severity,
        _last_msg_state,
        _last_msg_line,
        msg,
        srv,
        proc,
    )


def initialize() -> None:
    """Initialize db-lib. Must be called before any other operations."""
    global _initialized

    if _initialized:
        return

    _init_msg_buffers()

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
    """

    cdef DBPROCESS *dbproc
    cdef bint _connected
    cdef object _charset
    cdef int _query_timeout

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
        """Create a new connection to SQL Server."""
        cdef LOGINREC *login
        cdef RETCODE rtc
        cdef bytes server_bytes
        cdef bytes user_bytes = b""
        cdef bytes password_bytes = b""
        cdef bytes appname_bytes
        cdef bytes dbname_bytes = b""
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
            appname = appname or "apymssql"
            appname_bytes = appname.encode('utf-8')
            DBSETLAPP(login, <const char *>appname_bytes)

            # Set charset
            charset_bytes = charset.encode('utf-8')
            DBSETLCHARSET(login, <const char *>charset_bytes)

            # Set database in login record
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
    def tds_version(self) -> tuple | None:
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

    def execute_sql(self, sql: bytes) -> None:
        """Execute SQL statement synchronously."""
        cdef RETCODE rtc

        clear_error()

        rtc = dbcmd(self.dbproc, <const char *>sql)
        if rtc != SUCCEED:
            raise RuntimeError("Failed to set SQL command")

        rtc = dbsqlexec(self.dbproc)
        if rtc != SUCCEED:
            err_no, err_sev, err_state, err_line, err_msg, err_srv, err_proc = get_last_error()
            raise RuntimeError(f"SQL execution failed: {err_msg}")

    def has_results(self) -> bool:
        """Check if there are results available."""
        return dbresults(self.dbproc) == SUCCEED

    def num_columns(self) -> int:
        """Get number of columns in result set."""
        return dbnumcols(self.dbproc)

    def get_column_name(self, int col) -> str:
        """Get column name."""
        cdef char *name = dbcolname(self.dbproc, col)
        if name != NULL and name[0] != 0:
            return name.decode('utf-8')
        return ""

    def get_column_type(self, int col) -> int:
        """Get column type."""
        return dbcoltype(self.dbproc, col)

    def get_column_len(self, int col) -> int:
        """Get column max length."""
        return dbcollen(self.dbproc, col)

    cdef object _convert_value(self, BYTE *data, int dbtype, int length):
        """Convert database value to Python object."""
        cdef char buf[NUMERIC_BUF_SIZE]
        cdef int converted_len
        cdef double dval
        cdef float fval
        cdef int ival
        cdef long long llval
        cdef short sval
        cdef unsigned char ucval

        if data == NULL or length == 0:
            return None

        # Boolean
        if dbtype == SQLBIT:
            return bool((<int *>data)[0])

        # Integer types
        if dbtype == SQLINT1:
            ucval = (<unsigned char *>data)[0]
            return int(ucval)
        if dbtype == SQLINT2:
            sval = (<short *>data)[0]
            return int(sval)
        if dbtype == SQLINT4:
            ival = (<int *>data)[0]
            return int(ival)
        if dbtype == SQLINT8:
            llval = (<long long *>data)[0]
            return int(llval)

        # Float types
        if dbtype == SQLREAL:
            fval = (<float *>data)[0]
            return float(fval)
        if dbtype == SQLFLT8:
            dval = (<double *>data)[0]
            return float(dval)

        # Decimal/Numeric
        if dbtype == SQLDECIMAL or dbtype == SQLNUMERIC:
            converted_len = dbconvert(
                self.dbproc, dbtype, data, -1,
                SYBCHAR, <BYTE *>buf, NUMERIC_BUF_SIZE
            )
            if converted_len > 0:
                try:
                    with decimal.localcontext() as ctx:
                        ctx.prec = 28
                        return decimal.Decimal(buf[:converted_len].decode('utf-8'))
                except:
                    pass
            return None

        # Date/time types - convert to string first, then parse
        if dbtype == SQLDATE or dbtype == SQLTIME or dbtype == SQLDATETIME2 or dbtype == SQLDATETIME:
            converted_len = dbconvert(
                self.dbproc, dbtype, data, -1,
                SYBCHAR, <BYTE *>buf, NUMERIC_BUF_SIZE
            )
            if converted_len > 0:
                date_str = buf[:converted_len].decode('utf-8').strip()
                try:
                    # Try various date formats
                    # Format from FreeTDS: "Jan 15 2024 12:00:00:AM" or "YYYY-MM-DD HH:MM:SS"
                    import datetime as dt_module

                    if dbtype == SQLDATE:
                        # Try YYYY-MM-DD format first
                        if len(date_str) >= 10 and date_str[4] == '-':
                            return dt_module.datetime.strptime(date_str[:10], "%Y-%m-%d").date()
                        # Try "Mon DD YYYY" format (FreeTDS default)
                        # e.g., "Jan 15 2024 12:00:00:AM"
                        parts = date_str.split()
                        if len(parts) >= 3:
                            month_str = parts[0]
                            day_str = parts[1].rstrip(',')
                            year_str = parts[2]
                            return dt_module.datetime.strptime(
                                f"{month_str} {day_str} {year_str}", "%b %d %Y"
                            ).date()
                    elif dbtype == SQLTIME:
                        # Parse time
                        return dt_module.datetime.strptime(date_str.split(".")[0], "%H:%M:%S").time()
                    else:
                        # Parse datetime
                        parts = date_str.split()
                        if len(parts) >= 4:
                            # Format: "Jan 15 2024 12:00:00:AM"
                            month_str = parts[0]
                            day_str = parts[1].rstrip(',')
                            year_str = parts[2]
                            time_str = parts[3]
                            ampm = parts[4] if len(parts) > 4 else ""

                            # Parse date
                            d = dt_module.datetime.strptime(f"{month_str} {day_str} {year_str}", "%b %d %Y")

                            # Parse time
                            time_parts = time_str.split(":")
                            hour = int(time_parts[0]) if len(time_parts) > 0 else 0
                            minute = int(time_parts[1]) if len(time_parts) > 1 else 0
                            second = int(time_parts[2].rstrip("APM")) if len(time_parts) > 2 else 0

                            # Handle AM/PM
                            if ampm == "PM" and hour < 12:
                                hour += 12
                            elif ampm == "AM" and hour == 12:
                                hour = 0

                            return d.replace(hour=hour, minute=minute, second=second)

                        # Try standard format
                        if "." in date_str:
                            date_str = date_str.split(".")[0]
                        return dt_module.datetime.strptime(date_str, "%Y-%m-%d %H:%M:%S")
                except ValueError:
                    # If parsing fails, return as string
                    return date_str
            return None

        # Character types
        if dbtype == SQLCHAR or dbtype == SQLVARCHAR or dbtype == SQLTEXT:
            try:
                return (<char *>data)[:length].decode('utf-8', errors='replace')
            except:
                pass
            return (<char *>data)[:length]

        # Binary types
        if dbtype == SQLBINARY or dbtype == SQLVARBINARY or dbtype == SQLIMAGE:
            return bytes((<char *>data)[:length])

        # UUID
        if dbtype == 36:  # SQLUNIQUEIDENTIFIER
            try:
                return uuid.UUID(bytes_le=bytes((<char *>data)[:length]))
            except:
                pass

        # Default: return as bytes
        return bytes((<char *>data)[:length])

    def fetch_row(self, int row_format = ROW_FORMAT_TUPLE):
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

        if rtc == NO_MORE_ROWS or rtc == FAIL:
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
                col_name = self.get_column_name(col)
                if col_name:
                    row_dict[col_name] = self._convert_value(data, dbtype, length)
            return row_dict

    @property
    def rows_affected(self) -> int:
        """Number of rows affected by last query."""
        return dbcount(self.dbproc)

    def next_result(self) -> bool:
        """Move to next result set."""
        return dbresults(self.dbproc) == SUCCEED

    def get_column_descriptions(self) -> list:
        """Get column descriptions for DB-API cursor.description."""
        cdef int num_cols
        cdef int col
        cdef int dbtype
        cdef int max_len

        if not self.has_results():
            return []

        num_cols = dbnumcols(self.dbproc)
        descriptions = []

        for col in range(1, num_cols + 1):
            col_name = self.get_column_name(col)
            dbtype = dbcoltype(self.dbproc, col)
            max_len = dbcollen(self.dbproc, col)

            # Map SQL Server type to DB-API type code
            type_code = self._map_type_to_api(dbtype)

            descriptions.append((
                col_name,
                type_code,
                None,  # display_size
                max_len,
                None,  # precision
                None,  # scale
                None,  # null_ok
            ))

        return descriptions

    cdef int _map_type_to_api(self, int dbtype):
        """Map SQL Server type to DB-API type code."""
        if dbtype == SQLCHAR or dbtype == SQLVARCHAR or dbtype == SQLTEXT:
            return 1  # STRING
        if dbtype == SQLBINARY or dbtype == SQLVARBINARY or dbtype == SQLIMAGE:
            return 2  # BINARY
        if dbtype == SQLINT1 or dbtype == SQLINT2 or dbtype == SQLINT4 or dbtype == SQLINT8:
            return 3  # NUMBER
        if dbtype == SQLBIT or dbtype == SQLREAL or dbtype == SQLFLT8:
            return 3  # NUMBER
        if dbtype == SQLDATETIME or dbtype == SQLDATETIM4:
            return 4  # DATETIME
        if dbtype == SQLDECIMAL or dbtype == SQLNUMERIC:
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
