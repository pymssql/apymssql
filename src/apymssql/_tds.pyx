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
import threading
import uuid
from cpython.mem cimport PyMem_Malloc, PyMem_Free
from cpython.pythread cimport PyThread_tss_alloc, PyThread_tss_create, PyThread_tss_set
from libc.errno cimport EAGAIN, EINTR, errno
from libc.stdio cimport snprintf
from libc.string cimport strncpy

from apymssql._tds cimport (
    DBINT, DBPROCESS, LOGINREC, RETCODE, BYTE,
    SUCCEED, FAIL, NO_MORE_ROWS, NO_MORE_RESULTS,
    INT_CANCEL, DBNOERR,
    SYBCHAR, SYBVARCHAR, SYBINT1, SYBINT2, SYBINT4, SYBINT8,
    SYBFLT8, SYBREAL, SYBBIT, SYBDATETIME, SYBDATETIME4, SYBMONEY, SYBMONEY4,
    SYBDECIMAL, SYBNUMERIC, SYBTEXT, SYBIMAGE, SYBBINARY, SYBVARBINARY,
    SYBMSDATETIMEOFFSET, SYBESMSG, DBDATEREC2,
    dbinit, dbexit, dblogin, dbloginfree, dbopen, dbclose, dbcancel, dbdead,
    dbversion, dbrpcinit, dbrpcsend,
    dbcmd, dbsqlexec, dbsqlsend, dbsqlok, dbiordesc,
    dbresults, dbnextrow, dbnumcols, dbcolname, dbcoltype, dbcollen,
    dbdatlen, dbdata, dbcount, dbconvert, dbanydatecrack,
    dbsetuserdata, dbgetuserdata,
    dbsetlogintime, dbsetopt, dbclropt, DBSETTIME, dbtds,
    dberrhandle, dbmsghandle, EHANDLEFUNC, MHANDLEFUNC,
    DBSETLUSER, DBSETLPWD, DBSETLAPP, DBSETLCHARSET, DBSETLDBNAME,
    DBSETLENCRYPTION, DBSETLVERSION, DBSETLREADONLY,
    DBTDS_4_2, DBTDS_5_0, DBTDS_7_0, DBTDS_7_1, DBTDS_7_2, DBTDS_7_3, DBTDS_7_4,
    DBVERSION_42, DBVERSION_100, DBVERSION_70, DBVERSION_71, DBVERSION_72, DBVERSION_73,
    DBVERSION_74,
)

cdef extern from "pythread.h" nogil:
    # Does not need the GIL, but cpython.pythread declares it without nogil
    void *PyThread_tss_get(Py_tss_t *key)

cdef extern from "sys/socket.h" nogil:
    int MSG_PEEK
    int MSG_DONTWAIT
    ssize_t recv(int fd, void *buf, size_t size, int flags)

# Compile-time constants
DEF MAX_MSG_SIZE = 8192
DEF NUMERIC_BUF_SIZE = 45

# Module state
cdef bint _initialized = False
cdef int _open_connections = 0  # dbexit() would free them
cdef int _default_query_timeout = 0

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
cdef int SQLMONEY = SYBMONEY
cdef int SQLMONEY4 = SYBMONEY4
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
cdef int SQLDATETIMEOFFSET = SYBMSDATETIMEOFFSET

# Encryption levels
ENCRYPTION_DEFAULT = 0
ENCRYPTION_OFF = 1
ENCRYPTION_REQUEST = 2
ENCRYPTION_REQUIRE = 3

_ENCRYPTION_NAMES = {
    ENCRYPTION_OFF: b"off",
    ENCRYPTION_REQUEST: b"request",
    ENCRYPTION_REQUIRE: b"require",
}

# TDS versions
TDS_4_2 = DBTDS_4_2
TDS_5_0 = DBTDS_5_0
TDS_7_0 = DBTDS_7_0
TDS_7_1 = DBTDS_7_1
TDS_7_2 = DBTDS_7_2
TDS_7_3 = DBTDS_7_3
TDS_7_4 = DBTDS_7_4

# FreeTDS has other numbers for the version that a login asks for
_LOGIN_VERSIONS = {
    TDS_4_2: DBVERSION_42,
    TDS_5_0: DBVERSION_100,
    TDS_7_0: DBVERSION_70,
    TDS_7_1: DBVERSION_71,
    TDS_7_2: DBVERSION_72,
    TDS_7_3: DBVERSION_73,
    TDS_7_4: DBVERSION_74,
}

# db-lib leaves these options off and cuts long values to 4,096 bytes. These are the
# settings of pymssql, except CURSOR_CLOSE_ON_COMMIT, which ODBC drivers do not set.
_SESSION_SETTINGS = (
    b"SET ARITHABORT, CONCAT_NULL_YIELDS_NULL, ANSI_NULLS, ANSI_NULL_DFLT_ON, "
    b"ANSI_PADDING, ANSI_WARNINGS, QUOTED_IDENTIFIER ON; "
    b"SET TEXTSIZE 2147483647; "
)

# Row formats
ROW_FORMAT_TUPLE = 1
ROW_FORMAT_DICT = 2


# Error handling
#
# db-lib calls the handlers from the thread that made the db-lib call, and that
# thread does not hold the GIL. So the handlers must not use Python objects, and
# each connection has its own ErrorState, stored in the user data of its DBPROCESS.
cdef struct ErrorState:
    int number
    int severity
    int state
    int line
    char message[MAX_MSG_SIZE]
    char server[MAX_MSG_SIZE]
    char procedure[MAX_MSG_SIZE]

# ErrorState of the connection that the current thread is opening: until dbopen()
# returns, the DBPROCESS has no user data.
cdef Py_tss_t *_login_error = NULL

# The last error that was raised, of any connection, for get_last_error()
cdef tuple _last_error = (0, 0, 0, 0, "", "", "")


cdef ErrorState *_find_error_state(DBPROCESS *dbproc) noexcept nogil:
    """Find where to store an error of dbproc; NULL if no connection uses it."""
    cdef ErrorState *error = NULL
    if dbproc != NULL:
        error = <ErrorState *>dbgetuserdata(dbproc)
    if error == NULL:
        error = <ErrorState *>PyThread_tss_get(_login_error)
    return error


cdef int err_handler(DBPROCESS *dbproc, int severity, int dberr, int oserr,
                     char *dberrstr, char *oserrstr) noexcept nogil:
    """Error handler for db-lib."""
    cdef ErrorState *error = _find_error_state(dbproc)
    cdef char *err_str

    if error == NULL:
        return INT_CANCEL

    # An error of the server says more than the db-lib error that follows it. The
    # severities of db-lib are lower than those of the server, so do not compare them.
    if dberr == SYBESMSG or error.severity > 10:
        return INT_CANCEL

    # Use C-style conditional
    if dberrstr != NULL:
        err_str = dberrstr
    else:
        err_str = ""

    error.severity = severity
    error.number = dberr
    error.state = oserr

    if oserr != DBNOERR and oserr != 0:
        snprintf(error.message, MAX_MSG_SIZE,
                 "DB-Lib error %d, severity %d: %s (OS error: %d)",
                 dberr, severity, err_str, oserr)
    else:
        snprintf(error.message, MAX_MSG_SIZE,
                 "DB-Lib error %d, severity %d: %s",
                 dberr, severity, err_str)

    return INT_CANCEL


cdef int msg_handler(DBPROCESS *dbproc, DBINT msgno, int msgstate,
                     int severity, char *msgtext, char *srvname,
                     char *procname, int line) noexcept nogil:
    """Message handler for db-lib (SQL Server messages)."""
    cdef ErrorState *error

    # Only store messages with severity >= 6
    if severity < 6:
        return 0

    error = _find_error_state(dbproc)
    if error == NULL:
        return 0

    if severity > error.severity:
        error.severity = severity
        error.number = msgno
        error.state = msgstate
        error.line = line

        if msgtext != NULL:
            strncpy(error.message, msgtext, MAX_MSG_SIZE - 1)
            error.message[MAX_MSG_SIZE - 1] = 0
        if srvname != NULL:
            strncpy(error.server, srvname, MAX_MSG_SIZE - 1)
            error.server[MAX_MSG_SIZE - 1] = 0
        if procname != NULL:
            strncpy(error.procedure, procname, MAX_MSG_SIZE - 1)
            error.procedure[MAX_MSG_SIZE - 1] = 0

    return 0


cdef void clear_error(ErrorState *error):
    """Clear stored error information."""
    error.number = 0
    error.severity = 0
    error.state = 0
    error.line = 0
    error.message[0] = 0
    error.server[0] = 0
    error.procedure[0] = 0


cdef tuple take_error(ErrorState *error):
    """Return the stored error in the format of get_last_error() and clear it."""
    global _last_error

    _last_error = (
        error.number,
        error.severity,
        error.state,
        error.line,
        error.message.decode('utf-8', errors='replace'),
        error.server.decode('utf-8', errors='replace'),
        error.procedure.decode('utf-8', errors='replace'),
    )
    clear_error(error)
    return _last_error


def get_last_error():
    """Get the last error as a tuple (number, severity, state, line, message, server, procedure)."""
    return _last_error


def initialize() -> None:
    """Initialize db-lib. Must be called before any other operations."""
    global _initialized, _login_error

    if _initialized:
        return

    if _login_error == NULL:
        _login_error = PyThread_tss_alloc()
        if _login_error == NULL or PyThread_tss_create(_login_error) != 0:
            raise MemoryError("Failed to allocate thread-specific storage")

    if dbinit() == FAIL:
        raise RuntimeError("Failed to initialize db-lib")

    # Set up error and message handlers; dbinit() resets the error handler
    dberrhandle(<EHANDLEFUNC>err_handler)
    dbmsghandle(<MHANDLEFUNC>msg_handler)

    _initialized = True


def shutdown() -> None:
    """
    Shutdown db-lib. Call when done with all connections.

    Raises RuntimeError if connections are still open, because db-lib would free them.
    """
    global _initialized

    if _open_connections:
        raise RuntimeError(f"{_open_connections} connection(s) are still open")
    if _initialized:
        dbexit()
        _initialized = False


cdef class TDSConnection:
    """
    Low-level connection to SQL Server via FreeTDS.

    The GIL is released during db-lib calls that can wait for the server. A DBPROCESS
    must not be used by two threads at the same time, so every method holds the lock
    of the connection. Hold the lock to keep several calls together.
    """

    cdef DBPROCESS *dbproc
    cdef ErrorState *_error
    cdef readonly object lock
    cdef readonly int request  # Number of the last statement
    cdef bint _pending  # The last statement may have unread results
    cdef int _tds_version
    cdef object _charset

    def __cinit__(self):
        self.dbproc = NULL
        self._charset = b'UTF-8'
        self._tds_version = 0
        self.request = 0
        self._pending = False
        self.lock = threading.RLock()
        self._error = <ErrorState *>PyMem_Malloc(sizeof(ErrorState))
        if self._error == NULL:
            raise MemoryError("Failed to allocate error state")
        clear_error(self._error)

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
        global _open_connections
        cdef LOGINREC *login
        cdef RETCODE rtc
        cdef bytes server_bytes
        cdef bytes user_bytes = b""
        cdef bytes password_bytes = b""
        cdef bytes appname_bytes
        cdef bytes dbname_bytes = b""
        cdef bytes charset_bytes
        cdef bytes encryption_bytes
        cdef const char *server_cstr

        initialize()
        clear_error(self._error)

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
                if tds_version not in _LOGIN_VERSIONS:
                    raise ValueError(f"Unknown TDS version: {tds_version}")
                if DBSETLVERSION(login, _LOGIN_VERSIONS[tds_version]) != SUCCEED:
                    raise RuntimeError("FreeTDS does not support this TDS version")

            # Set encryption
            if encryption is not None and encryption != ENCRYPTION_DEFAULT:
                if encryption not in _ENCRYPTION_NAMES:
                    raise ValueError(f"Unknown encryption level: {encryption}")
                encryption_bytes = _ENCRYPTION_NAMES[encryption]
                if DBSETLENCRYPTION(login, <const char *>encryption_bytes) != SUCCEED:
                    raise RuntimeError("FreeTDS does not support this encryption level")

            # Set read-only intent
            if read_only:
                DBSETLREADONLY(login, 1)

            # Set login timeout. FreeTDS has only one for the whole process, so a
            # connection opened at the same time can change it.
            dbsetlogintime(login_timeout)

            # Build server string
            server_str = f"{server}:{port}"
            server_bytes = server_str.encode('utf-8')
            server_cstr = server_bytes

            # Connect
            PyThread_tss_set(_login_error, self._error)
            _open_connections += 1
            with nogil:
                self.dbproc = dbopen(login, server_cstr)
            PyThread_tss_set(_login_error, NULL)

            if self.dbproc == NULL:
                _open_connections -= 1
                err_no, err_sev, err_state, err_line, err_msg, err_srv, err_proc = take_error(self._error)
                raise ConnectionError(
                    f"Failed to connect to {server}:{port}: {err_msg}"
                )

            dbsetuserdata(self.dbproc, <BYTE *>self._error)
            self._tds_version = dbtds(self.dbproc)

        finally:
            dbloginfree(login)

        if _default_query_timeout > 0:
            self.set_query_timeout(_default_query_timeout)
        self.execute_sql(_SESSION_SETTINGS)

    def __dealloc__(self):
        # No other thread can use the connection here, so the lock is not needed
        self._close()
        PyMem_Free(self._error)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    @property
    def connected(self) -> bool:
        """Check if connection is open, as far as FreeTDS knows without asking the server."""
        return self.dbproc != NULL and not dbdead(self.dbproc)

    def is_alive(self) -> bool:
        """
        Check if the server has closed the idle connection, without waiting for it.

        Call it only when no other thread uses the connection.
        """
        cdef char byte
        cdef int fd
        cdef ssize_t received

        with self.lock:
            if not self.connected:
                return False
            fd = dbiordesc(self.dbproc)
            received = recv(fd, &byte, 1, MSG_PEEK | MSG_DONTWAIT)
            if received < 0:
                return errno in (EAGAIN, EINTR)  # Nothing to read: normal
            return received > 0  # 0 is the end of the stream

    @property
    def tds_version(self) -> tuple | None:
        """Get TDS protocol version as tuple."""
        version_map = {
            TDS_7_4: (7, 4),
            TDS_7_3: (7, 3),
            TDS_7_2: (7, 2),
            TDS_7_1: (7, 1),
            TDS_7_0: (7, 0),
            TDS_5_0: (5, 0),
            TDS_4_2: (4, 2),
        }
        return version_map.get(self._tds_version)

    def close(self) -> None:
        """Close the connection."""
        with self.lock:
            self._close()

    cdef void _close(self):
        """Close the connection; the caller holds the lock."""
        global _open_connections
        cdef DBPROCESS *dbproc = self.dbproc

        self.dbproc = NULL
        self._tds_version = 0
        self._pending = False
        if dbproc != NULL:
            with nogil:
                dbclose(dbproc)
            _open_connections -= 1

    def cancel(self) -> None:
        """Cancel the current query."""
        with self.lock:
            if self.dbproc != NULL:
                self._drop_results()

    cdef int _check_error(self, int rtc) except -1:
        """Raise an error if db-lib or the server reported one."""
        # SQL Server sends messages that are not errors with severity <= 10. An error
        # in a later row ends the rows normally, so FAIL is not the only sign.
        if rtc != FAIL and self._error.severity <= 10:
            return 0
        if self.dbproc == NULL:
            raise RuntimeError("Connection is closed")

        err_no, err_sev, err_state, err_line, err_msg, err_srv, err_proc = take_error(self._error)
        # Drop the rest of the results, so that the connection can be used again
        self._drop_results()
        clear_error(self._error)
        raise RuntimeError(err_msg or "Unknown error")

    cdef void _drop_results(self):
        """Drop unread results of the last statement; the caller holds the lock."""
        if self._pending:
            self._pending = False
            with nogil:
                dbcancel(self.dbproc)

    cdef int _start_request(self) except -1:
        """Prepare the connection for a new statement; the caller holds the lock."""
        if self.dbproc == NULL:
            raise RuntimeError("Connection is closed")
        self._drop_results()
        self.request += 1
        clear_error(self._error)
        return 0

    cdef int _check_request(self, request) except -1:
        """Check that the results of request can still be read; the caller holds the lock."""
        if self.dbproc == NULL:
            raise RuntimeError("Connection is closed")
        if request is not None and request != self.request:
            raise RuntimeError("A newer statement on this connection dropped the results")
        return 0

    cdef int _find_result(self) except -1:
        """
        Move to the next result set with columns; return 0 if there is none.

        Results without columns, such as the row count of an INSERT, are skipped. The
        caller holds the lock.
        """
        cdef RETCODE rtc

        self._check_error(SUCCEED)  # An error that came before the results
        while True:
            with nogil:
                rtc = dbresults(self.dbproc)
            self._check_error(rtc)
            if rtc == NO_MORE_RESULTS:
                self._pending = False
                return 0
            if dbnumcols(self.dbproc) > 0:
                return 1

    def set_query_timeout(self, timeout: int) -> None:
        """Set query timeout of this connection in seconds (0 = no timeout)."""
        cdef bytes seconds = str(timeout).encode('ascii')
        cdef RETCODE rtc

        if timeout < 0:
            raise ValueError("Timeout must be >= 0")
        with self.lock:
            if self.dbproc == NULL:
                raise RuntimeError("Connection is closed")
            # Not dbsettime(): it changes all connections of the process
            if timeout > 0:
                rtc = dbsetopt(self.dbproc, DBSETTIME, <const char *>seconds, 0)
            else:
                rtc = dbclropt(self.dbproc, DBSETTIME, NULL)
            if rtc != SUCCEED:
                raise RuntimeError("Failed to set the query timeout")

    def execute_sql(self, sql: bytes) -> int:
        """
        Execute SQL and move to the first result set with columns.

        This drops unread results of the previous statement. Returns the number of the
        request. Pass it when reading the results, to notice that they were dropped.
        """
        cdef RETCODE rtc

        if b"\0" in sql:
            raise ValueError("SQL must not contain zero characters")

        with self.lock:
            self._start_request()

            rtc = dbcmd(self.dbproc, <const char *>sql)
            if rtc != SUCCEED:
                raise RuntimeError("Failed to set SQL command")

            self._pending = True
            with nogil:
                rtc = dbsqlexec(self.dbproc)
            self._check_error(rtc)
            self._find_result()
            return self.request

    def reset(self, sql: bytes = b"") -> None:
        """
        Give the session the state of a new one, then execute sql.

        This drops unread results, rolls back the transaction, and removes temporary
        tables, settings and locks.
        """
        cdef RETCODE rtc

        with self.lock:
            self._start_request()
            self._pending = True
            with nogil:
                rtc = dbrpcinit(self.dbproc, "sp_reset_connection", 0)
                if rtc == SUCCEED:
                    rtc = dbrpcsend(self.dbproc)
                if rtc == SUCCEED:
                    rtc = dbsqlok(self.dbproc)
            self._check_error(rtc)
            self._find_result()
            self.execute_sql(_SESSION_SETTINGS + sql)

    def num_columns(self) -> int:
        """Get number of columns in result set."""
        with self.lock:
            return dbnumcols(self.dbproc)

    def get_column_name(self, int col) -> str:
        """Get column name."""
        cdef char *name

        with self.lock:
            name = dbcolname(self.dbproc, col)
            if name != NULL and name[0] != 0:
                return name.decode('utf-8')
            return ""

    def get_column_type(self, int col) -> int:
        """Get column type."""
        with self.lock:
            return dbcoltype(self.dbproc, col)

    def get_column_len(self, int col) -> int:
        """Get column max length."""
        with self.lock:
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
        cdef DBDATEREC2 di

        # Only NULL has no data; an empty value has length 0
        if data == NULL:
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

        # Money: an integer of 1/10000, for MONEY with the high half first
        if dbtype == SQLMONEY:
            llval = ((<long long>(<int *>data)[0]) << 32) | (<unsigned int *>data)[1]
            return decimal.Decimal(f"{llval}E-4")
        if dbtype == SQLMONEY4:
            return decimal.Decimal(f"{(<int *>data)[0]}E-4")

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

        # Date/time types
        if (dbtype == SQLDATE or dbtype == SQLTIME or dbtype == SQLDATETIME2
                or dbtype == SQLDATETIME or dbtype == SQLDATETIM4
                or dbtype == SQLDATETIMEOFFSET):
            if dbanydatecrack(self.dbproc, &di, dbtype, data) != SUCCEED:
                raise RuntimeError(f"Failed to convert date/time value of type {dbtype}")
            if dbtype == SQLDATE:
                return datetime.date(di.year, di.month, di.day)
            # Python has microseconds, SQL Server up to 100 ns: drop the last digit
            if dbtype == SQLTIME:
                return datetime.time(di.hour, di.minute, di.second, di.nanosecond // 1000)
            tz = None
            if dbtype == SQLDATETIMEOFFSET:
                tz = datetime.timezone(datetime.timedelta(minutes=di.tzone))
            return datetime.datetime(di.year, di.month, di.day, di.hour, di.minute,
                                     di.second, di.nanosecond // 1000, tz)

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

    def fetch_row(self, int row_format = ROW_FORMAT_TUPLE, request = None):
        """Fetch next row from result set; request is the result of execute_sql()."""
        with self.lock:
            self._check_request(request)
            return self._fetch_row(row_format)

    def fetch_rows(self, int row_format = ROW_FORMAT_TUPLE, size = None,
                   request = None, list rows = None) -> list:
        """
        Fetch up to size rows from result set, or all remaining rows.

        They are added to rows, if given. After an error it has the rows before the error.
        """
        if rows is None:
            rows = []
        if size is not None:
            size += len(rows)

        with self.lock:
            self._check_request(request)
            while size is None or len(rows) < size:
                row = self._fetch_row(row_format)
                if row is None:
                    break
                rows.append(row)
        return rows

    cdef object _fetch_row(self, int row_format):
        """Fetch next row from result set; the caller holds the lock."""
        cdef int rtc
        cdef int num_cols
        cdef int col
        cdef BYTE *data
        cdef int length
        cdef int dbtype
        cdef list row_list
        cdef dict row_dict
        cdef str col_name

        if not self._pending:
            return None

        with nogil:
            rtc = dbnextrow(self.dbproc)

        if rtc == NO_MORE_ROWS or rtc == FAIL:
            self._check_error(rtc)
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
        with self.lock:
            return dbcount(self.dbproc)

    def next_result(self, request = None) -> bool:
        """Drop the unread rows and move to the next result set with columns."""
        cdef int rtc

        with self.lock:
            self._check_request(request)
            if not self._pending:
                return False
            with nogil:
                while True:
                    rtc = dbnextrow(self.dbproc)
                    if rtc == NO_MORE_ROWS or rtc == FAIL:
                        break
            self._check_error(rtc)
            return self._find_result() == 1

    def get_column_descriptions(self) -> list:
        """Get column descriptions of the current result set, for cursor.description."""
        cdef int num_cols
        cdef int col
        cdef int dbtype
        cdef int max_len

        with self.lock:
            if not self._pending:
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
        if (dbtype == SQLDATETIME or dbtype == SQLDATETIM4 or dbtype == SQLDATE
                or dbtype == SQLTIME or dbtype == SQLDATETIME2
                or dbtype == SQLDATETIMEOFFSET):
            return 4  # DATETIME
        if (dbtype == SQLDECIMAL or dbtype == SQLNUMERIC or dbtype == SQLMONEY
                or dbtype == SQLMONEY4):
            return 5  # DECIMAL
        return 1  # Default to STRING


# Module-level functions for DB-API compatibility
def get_dbversion() -> str:
    """Get the version of FreeTDS."""
    return dbversion().decode('utf-8', errors='replace')


def set_login_timeout(timeout: int) -> None:
    """Set default login timeout in seconds."""
    dbsetlogintime(timeout)


def set_query_timeout(timeout: int) -> None:
    """Set default query timeout of new connections in seconds."""
    global _default_query_timeout

    if timeout < 0:
        raise ValueError("Timeout must be >= 0")
    _default_query_timeout = timeout
