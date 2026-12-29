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
from cpython.datetime cimport date_new, datetime_new, import_datetime, time_new
from cpython.mem cimport PyMem_Malloc, PyMem_Free
from cpython.pythread cimport PyThread_tss_alloc, PyThread_tss_create, PyThread_tss_set
from cpython.ref cimport Py_INCREF
from cpython.tuple cimport PyTuple_New, PyTuple_SET_ITEM
from cpython.unicode cimport PyUnicode_DecodeASCII, PyUnicode_DecodeUTF8
from libc.errno cimport EAGAIN, EINTR, errno
from libc.stdio cimport snprintf
from libc.stdlib cimport free, realloc
from libc.string cimport memcpy, memset, strncpy
from posix.time cimport clock_gettime, clockid_t, timespec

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
    dbcmd, dbsqlexec, dbsqlsend, dbsqlok, dbmorecmds, dbiordesc, DBNUMERIC,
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

cdef extern from "Python.h":
    void PyObject_GC_UnTrack(object)
    Py_ssize_t PY_SSIZE_T_MAX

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
# A block of rows ends at one of these limits. Converting it keeps the GIL, so larger
# blocks would stop other threads, such as that of the event loop, for longer.
DEF MAX_BLOCK_VALUES = 4096
DEF MAX_BLOCK_BYTES = 262144
# If the server sends rows slowly, a sync fetch can still be interrupted between blocks
DEF MAX_BLOCK_MILLISECONDS = 50

import_datetime()
cdef object _Decimal = decimal.Decimal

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


# Rows
#
# Handing over the GIL for every row is slow when other threads want it too. So rows are
# copied in blocks without the GIL, and then converted to Python objects.

cdef struct Value:
    size_t offset  # In the data of the block
    int length  # -1 for NULL


cdef struct Block:
    char *data
    size_t data_size  # Allocated
    Value *values
    size_t values_size  # Allocated
    int columns
    int rows
    int next  # The first row that was not converted yet
    bint ended  # No more rows; rtc is the last result of dbnextrow()
    int rtc


cdef void *_grow(void *memory, size_t *size, size_t needed) noexcept nogil:
    """Return memory for needed bytes, or NULL; then the old memory is still valid."""
    cdef size_t new_size = size[0] * 2

    if new_size < needed:
        new_size = needed
    memory = realloc(memory, new_size)
    if memory != NULL:
        size[0] = new_size
    return memory


cdef extern from *:
    """
    /* Cheap enough to call it for every row; only Linux has it */
    #ifndef CLOCK_MONOTONIC_COARSE
    #define CLOCK_MONOTONIC_COARSE CLOCK_MONOTONIC
    #endif
    """
    clockid_t CLOCK_MONOTONIC_COARSE


cdef long long _milliseconds() noexcept nogil:
    cdef timespec now

    clock_gettime(CLOCK_MONOTONIC_COARSE, &now)
    return <long long>now.tv_sec * 1000 + now.tv_nsec // 1000000


cdef int _read_block(DBPROCESS *dbproc, Block *block, int max_rows) noexcept nogil:
    """Read up to max_rows rows, but at least one if there is one. Return -1 without memory."""
    cdef size_t used = 0
    cdef size_t length
    cdef size_t needed
    cdef Value *value
    cdef void *memory
    cdef BYTE *data
    cdef int col
    cdef long long end = _milliseconds() + MAX_BLOCK_MILLISECONDS

    block.rows = 0
    block.next = 0
    while block.rows < max_rows:
        if block.rows > 0 and (
                used >= MAX_BLOCK_BYTES
                or (block.rows + 1) * block.columns > MAX_BLOCK_VALUES
                or _milliseconds() >= end):
            break

        block.rtc = dbnextrow(dbproc)
        if block.rtc == NO_MORE_ROWS or block.rtc == FAIL:
            block.ended = True
            break

        needed = <size_t>(block.rows + 1) * block.columns * sizeof(Value)
        if needed > block.values_size:
            memory = _grow(block.values, &block.values_size, needed)
            if memory == NULL:
                return -1
            block.values = <Value *>memory
        value = block.values + <size_t>block.rows * block.columns

        for col in range(block.columns):
            data = dbdata(dbproc, col + 1)
            value.offset = used
            if data == NULL:  # Only NULL has no data; an empty value has length 0
                value.length = -1
            else:
                value.length = dbdatlen(dbproc, col + 1)
                length = <size_t>value.length
                needed = used + ((length + 7) & ~<size_t>7)  # Aligned for any type
                if needed > block.data_size or block.data == NULL:
                    memory = _grow(block.data, &block.data_size, needed + 8)
                    if memory == NULL:
                        return -1
                    block.data = <char *>memory
                memcpy(block.data + used, data, length)
                used = needed
            value += 1
        block.rows += 1
    return 0


# The bytes of the value of a DBNUMERIC for each precision; the sign comes before them.
cdef int *_NUMERIC_BYTES = [0, 1, 1, 2, 2, 3, 3, 3, 4, 4, 5, 5, 5, 6, 6, 7, 7, 8, 8]


cdef int _numeric_text(DBNUMERIC *number, char *buf) noexcept nogil:
    """
    Write a number with at most 18 digits as text to the end of a buffer of
    NUMERIC_BUF_SIZE bytes, as dbconvert() does. Return the length of the text.
    """
    cdef unsigned long long value = 0
    cdef int i
    cdef int digits = 0
    cdef int pos = NUMERIC_BUF_SIZE

    for i in range(1, _NUMERIC_BYTES[number.precision] + 1):
        value = (value << 8) | number.array[i]
    while value != 0 or digits <= number.scale:
        if digits == number.scale and digits > 0:
            pos -= 1
            buf[pos] = c'.'
        pos -= 1
        buf[pos] = <char>(c'0' + value % 10)
        value //= 10
        digits += 1
    if number.array[0] == 1:
        pos -= 1
        buf[pos] = c'-'
    return NUMERIC_BUF_SIZE - pos


cdef enum:
    MAX_DIRECT_SQL = 4000  # Always fits into the empty send buffer of the socket
    MAX_PEEK_BYTES = 32768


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
    cdef Block _block  # Rows that were read, but not converted yet
    cdef list _names  # Column names of the current result set, once a row was read
    cdef int *_types  # And the column types
    cdef bint _rows_ended  # The last row of the current result set was read
    cdef bint _has_timeout  # A query timeout, which only waiting in FreeTDS applies
    cdef bint _encrypted  # As far as response_complete() has noticed
    cdef bint _converting  # _take_row() uses the memory of _block and _types
    cdef bint _detached  # That memory is no longer in use here; _take_row() frees it
    cdef int _tds_version
    cdef object _charset

    def __cinit__(self):
        self.dbproc = NULL
        self._charset = b'UTF-8'
        self._tds_version = 0
        self.request = 0
        self._pending = False
        self._rows_ended = False
        self._has_timeout = False
        self._encrypted = False
        memset(&self._block, 0, sizeof(Block))
        self._names = None
        self._types = NULL
        self._converting = False
        self._detached = False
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
                  read_only: bool = False,
                  first_sql: bytes = b""):
        """
        Create a new connection to SQL Server.

        first_sql is sent together with the session settings, to save a round trip.
        """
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
        self.execute_sql(_SESSION_SETTINGS + first_sql)

    def __dealloc__(self):
        # No other thread can use the connection here, so the lock is not needed
        self._close()
        free(self._types)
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
        self._drop_rows()
        self._free_block()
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

    cdef void _free_block(self):
        """Free the memory of the rows, or leave that to _take_row() if it uses it."""
        if self._converting and not self._detached:
            self._detached = True
            self._types = NULL
        else:
            free(self._block.data)
            free(self._block.values)
        memset(&self._block, 0, sizeof(Block))

    cdef void _trim_block(self):
        """Don't keep the memory of a very large value."""
        if self._block.data_size > 4 * MAX_BLOCK_BYTES:
            self._free_block()

    cdef void _drop_rows(self):
        """Forget the current result set in memory; the caller holds the lock."""
        self._names = None
        self._rows_ended = False
        if self._converting and not self._detached:
            self._free_block()
        self._block.rows = 0
        self._block.next = 0
        self._block.ended = False
        self._trim_block()

    cdef void _drop_results(self):
        """Drop unread results of the last statement; the caller holds the lock."""
        self._drop_rows()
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

        self._drop_rows()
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
            self._has_timeout = timeout > 0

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

    # Statements without a thread: send_sql(), wait until fileno() is readable, and if
    # response_complete() then finish_sql(). None of them waits for the server then.

    def fileno(self) -> int:
        """Return the socket, to wait for the answer."""
        return dbiordesc(self.dbproc)

    def send_sql(self, sql: bytes) -> bool:
        """
        Send a short statement and keep the lock; return False if this is not possible.

        It returns False if it would have to wait, or if response_complete() could not
        work. After True, the same thread must release the lock.
        """
        cdef RETCODE rtc

        if self._has_timeout or self._encrypted or len(sql) > MAX_DIRECT_SQL or b"\0" in sql:
            return False
        # The lock is reentrant, but a statement must not start inside another one
        if self.lock._is_owned() or not self.lock.acquire(blocking=False):
            return False
        try:
            if self.connected:
                if self._pending and self._rows_ended and dbmorecmds(self.dbproc) == FAIL:
                    self._pending = False  # The whole answer was read: nothing to cancel
                if not self._pending:
                    self._start_request()
                    if dbcmd(self.dbproc, <const char *>sql) != SUCCEED:
                        raise RuntimeError("Failed to set SQL command")
                    self._pending = True
                    rtc = dbsqlsend(self.dbproc)
                    self._check_error(rtc)
                    return True
        except BaseException:
            self.lock.release()
            raise
        self.lock.release()
        return False

    def response_complete(self) -> bool | None:
        """
        Return True if the whole answer has arrived, so that reading it cannot wait.

        None means that a thread should read it: it is long or encrypted, or the
        connection is lost.
        """
        cdef unsigned char buf[MAX_PEEK_BYTES]
        cdef ssize_t received = recv(
            dbiordesc(self.dbproc), buf, MAX_PEEK_BYTES, MSG_PEEK | MSG_DONTWAIT)
        cdef ssize_t pos = 0
        cdef int size

        if received <= 0:
            return None
        if buf[0] == 0x17:  # TLS data
            self._encrypted = True
            return None
        while pos + 8 <= received:
            size = (buf[pos + 2] << 8) | buf[pos + 3]
            if buf[pos] != 4 or size < 8:  # Not a packet with an answer
                return None
            if buf[pos + 1] & 1:  # The last packet
                return pos + size <= received
            pos += size
        return None if received == MAX_PEEK_BYTES else False

    def finish_sql(self, request) -> int:
        """Do the rest of execute_sql() after send_sql(), and wait if necessary."""
        cdef RETCODE rtc

        with self.lock:
            self._check_request(request)
            with nogil:
                rtc = dbsqlok(self.dbproc)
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

    cdef object _convert_value(self, char *data, int dbtype, int length):
        """Convert database value to Python object."""
        cdef char buf[NUMERIC_BUF_SIZE]
        cdef int converted_len
        cdef long long llval
        cdef DBDATEREC2 di

        # Character types
        if dbtype == SQLCHAR or dbtype == SQLVARCHAR or dbtype == SQLTEXT:
            return PyUnicode_DecodeUTF8(data, length, "replace")

        # Boolean
        if dbtype == SQLBIT:
            return (<unsigned char *>data)[0] != 0

        # Integer types
        if dbtype == SQLINT1:
            return (<unsigned char *>data)[0]
        if dbtype == SQLINT2:
            return (<short *>data)[0]
        if dbtype == SQLINT4:
            return (<int *>data)[0]
        if dbtype == SQLINT8:
            return (<long long *>data)[0]

        # Float types
        if dbtype == SQLREAL:
            return <double>(<float *>data)[0]
        if dbtype == SQLFLT8:
            return (<double *>data)[0]

        # Money: an integer of 1/10000, for MONEY with the high half first
        if dbtype == SQLMONEY:
            llval = ((<long long>(<int *>data)[0]) << 32) | (<unsigned int *>data)[1]
            return _Decimal(f"{llval}E-4")
        if dbtype == SQLMONEY4:
            return _Decimal(f"{(<int *>data)[0]}E-4")

        # Decimal/Numeric
        if dbtype == SQLDECIMAL or dbtype == SQLNUMERIC:
            if (1 <= (<DBNUMERIC *>data).precision <= 18
                    and (<DBNUMERIC *>data).scale <= (<DBNUMERIC *>data).precision):
                converted_len = _numeric_text(<DBNUMERIC *>data, buf)
                return _Decimal(PyUnicode_DecodeASCII(
                    buf + NUMERIC_BUF_SIZE - converted_len, converted_len, NULL))
            converted_len = dbconvert(
                self.dbproc, dbtype, <BYTE *>data, -1,
                SYBCHAR, <BYTE *>buf, NUMERIC_BUF_SIZE
            )
            if converted_len > 0:  # Decimal() is exact, whatever the context says
                return _Decimal(PyUnicode_DecodeASCII(buf, converted_len, NULL))
            return None

        # Date/time types
        if (dbtype == SQLDATE or dbtype == SQLTIME or dbtype == SQLDATETIME2
                or dbtype == SQLDATETIME or dbtype == SQLDATETIM4
                or dbtype == SQLDATETIMEOFFSET):
            if dbanydatecrack(self.dbproc, &di, dbtype, <BYTE *>data) != SUCCEED:
                raise RuntimeError(f"Failed to convert date/time value of type {dbtype}")
            if dbtype == SQLDATE:
                return date_new(di.year, di.month, di.day)
            # Python has microseconds, SQL Server up to 100 ns: drop the last digit
            if dbtype == SQLTIME:
                return time_new(
                    di.hour, di.minute, di.second, di.nanosecond // 1000, None)
            tz = None
            if dbtype == SQLDATETIMEOFFSET:
                tz = datetime.timezone(datetime.timedelta(minutes=di.tzone))
            return datetime_new(di.year, di.month, di.day, di.hour, di.minute,
                                di.second, di.nanosecond // 1000, tz)

        # Binary types
        if dbtype == SQLBINARY or dbtype == SQLVARBINARY or dbtype == SQLIMAGE:
            return data[:length]

        # UUID
        if dbtype == 36:  # SQLUNIQUEIDENTIFIER, always 16 bytes
            return uuid.UUID(bytes_le=data[:length])

        # Default: return as bytes
        return data[:length]

    def fetch_row(self, int row_format = ROW_FORMAT_TUPLE, request = None):
        """Fetch next row from result set; request is the result of execute_sql()."""
        with self.lock:
            self._check_request(request)
            return self._take_row(row_format) if self._has_row(1) else None

    def fetch_block(self, int row_format, size, request, list rows) -> bool:
        """
        Add some of the next rows to rows, at most size; return False after the last row.

        Unlike fetch_rows(), this returns soon if there are many rows, so that the caller
        can be interrupted, and other threads can use the connection.
        """
        cdef Py_ssize_t missing = (
            PY_SSIZE_T_MAX if size is None else min(size, PY_SSIZE_T_MAX))

        with self.lock:
            self._check_request(request)
            if not self._has_row(missing):
                return False
            while missing > 0 and self._block.next < self._block.rows:
                rows.append(self._take_row(row_format))
                missing -= 1
        return True

    def fetch_rows(self, int row_format = ROW_FORMAT_TUPLE, size = None,
                   request = None, list rows = None) -> list:
        """
        Fetch up to size rows from result set, or all remaining rows.

        They are added to rows, if given. After an error it has the rows before the error.
        """
        if rows is None:
            rows = []
        cdef Py_ssize_t missing = (
            PY_SSIZE_T_MAX if size is None else min(size, PY_SSIZE_T_MAX))

        with self.lock:
            self._check_request(request)
            while missing > 0 and self._has_row(missing):
                rows.append(self._take_row(row_format))
                missing -= 1
        return rows

    cdef int _read_columns(self) except -1:
        """Remember the columns of the current result set; the caller holds the lock."""
        cdef int col
        cdef int columns = dbnumcols(self.dbproc)
        cdef int *types = <int *>realloc(self._types, (columns + 1) * sizeof(int))

        if types == NULL:
            raise MemoryError()
        self._types = types
        for col in range(columns):
            types[col] = dbcoltype(self.dbproc, col + 1)
        self._block.columns = columns
        self._names = [self.get_column_name(col + 1) for col in range(columns)]
        return 0

    cdef int _has_row(self, Py_ssize_t max_rows) except -1:
        """
        Return 1 if _take_row() can be called, and 0 after the last row.

        If necessary, this reads a block of up to max_rows rows. The caller holds the lock.
        """
        cdef Block *block = &self._block
        cdef int count = <int>min(max_rows, MAX_BLOCK_VALUES)
        cdef int result
        cdef int rtc

        if self._converting and not self._detached:  # In a signal handler or __del__()
            raise RuntimeError("The connection is already fetching a row")
        if block.next < block.rows:
            return 1
        if not self._pending:
            return 0
        if not block.ended:
            if self._names is None:
                self._read_columns()
            with nogil:
                result = _read_block(self.dbproc, block, count)
            if result != 0:
                self._drop_results()
                raise MemoryError("Not enough memory for the rows")
            if block.rows > 0:
                return 1
        rtc = block.rtc
        block.ended = False
        self._trim_block()
        self._check_error(rtc)
        self._rows_ended = rtc == NO_MORE_ROWS
        return 0

    cdef object _take_row(self, int row_format):
        """Convert the next row of the block; the caller holds the lock."""
        # Creating objects can run other Python code in this thread, such as a signal
        # handler. If that closes the connection or starts a statement, the memory in
        # use here is detached from the connection instead of freed.
        cdef char *data = self._block.data
        cdef Value *values = self._block.values
        cdef int *types = self._types
        cdef Value *value = values + <size_t>self._block.next * self._block.columns
        cdef int columns = self._block.columns
        cdef list names = self._names
        cdef bint outer_converting = self._converting
        cdef bint outer_detached = self._detached
        cdef bint detached
        cdef object row

        self._block.next += 1
        self._converting = True
        self._detached = False
        try:
            row = self._convert_row(row_format, data, value, types, columns, names)
        finally:
            detached = self._detached
            self._converting = outer_converting
            self._detached = outer_detached
            if detached:
                free(data)
                free(values)
                free(types)
        if detached:
            raise RuntimeError("The connection was closed or used while fetching a row")
        return row

    cdef object _convert_row(self, int row_format, char *data, Value *value, int *types,
                             int columns, list names):
        cdef int col
        cdef object item
        cdef tuple row
        cdef dict row_dict
        cdef bint simple = True  # No value is an object of a Python class

        if row_format == ROW_FORMAT_TUPLE:
            row = PyTuple_New(columns)
            for col in range(columns):
                item = None if value[col].length < 0 else self._convert_value(
                    data + value[col].offset, types[col], value[col].length)
                Py_INCREF(item)  # PyTuple_SET_ITEM takes over a reference
                PyTuple_SET_ITEM(row, col, item)
                if types[col] == 36:  # SQLUNIQUEIDENTIFIER
                    simple = False
            if simple:
                # The values refer to no other objects. The garbage collector would do the
                # same when it sees the row for the first time.
                PyObject_GC_UnTrack(row)
            return row

        row_dict = {}
        for col in range(columns):
            name = names[col]
            if name:
                row_dict[name] = None if value[col].length < 0 else self._convert_value(
                    data + value[col].offset, types[col], value[col].length)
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
            rtc = self._block.rtc
            if not self._block.ended:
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
