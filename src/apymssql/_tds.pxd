# cython: language_level=3
"""
Cython declarations for FreeTDS/db-lib API.
This file defines the C structures and functions we use from FreeTDS.
"""

cdef extern from "sybfront.h" nogil:
    # Basic types
    ctypedef unsigned char BYTE
    ctypedef int RETCODE
    ctypedef int DBINT
    ctypedef short DBSMALLINT
    ctypedef unsigned char DBTINYINT
    ctypedef double DBFLT8
    ctypedef float DBREAL
    ctypedef long long DBBIGINT
    
    # Return codes
    int SUCCEED
    int FAIL
    int NO_MORE_ROWS
    int NO_MORE_RESULTS
    int REG_ROW
    int BUF_SIZE
    
    # Error handling
    int INT_CANCEL
    int INT_CONTINUE
    int INT_TIMEOUT
    
    # Severity levels
    int EXRESOURCE
    int EXUSER
    int EXINFO
    int EXCOMM
    
    # db-lib functions
    RETCODE dbinit()
    void dbexit()
    int dbgetmaxprocs()
    void dbsetmaxprocs(int maxprocs)
    const char *dbversion()
    
    # Login record
    ctypedef struct LOGINREC:
        pass
    
    LOGINREC *dblogin()
    void dbloginfree(LOGINREC *login)
    
    RETCODE DBSETLUSER(LOGINREC *login, const char *user)
    RETCODE DBSETLPWD(LOGINREC *login, const char *password)
    RETCODE DBSETLAPP(LOGINREC *login, const char *appname)
    RETCODE DBSETLCHARSET(LOGINREC *login, const char *charset)
    RETCODE DBSETLDBNAME(LOGINREC *login, const char *dbname)
    RETCODE DBSETLENCRYPTION(LOGINREC *login, const char *encryption)
    RETCODE DBSETLVERSION(LOGINREC *login, int version)
    RETCODE DBSETLREADONLY(LOGINREC *login, int readonly)
    
    # DBPROCESS
    ctypedef struct DBPROCESS:
        pass
    
    DBPROCESS *dbopen(LOGINREC *login, const char *server)
    RETCODE dbclose(DBPROCESS *dbproc)
    RETCODE dbcancel(DBPROCESS *dbproc)
    void dbsetuserdata(DBPROCESS *dbproc, BYTE *ptr)
    BYTE *dbgetuserdata(DBPROCESS *dbproc)
    BYTE dbdead(DBPROCESS *dbproc)
    
    # Query execution
    RETCODE dbcmd(DBPROCESS *dbproc, const char *cmd)
    RETCODE dbsqlexec(DBPROCESS *dbproc)
    RETCODE dbsqlsend(DBPROCESS *dbproc)
    RETCODE dbsqlok(DBPROCESS *dbproc)
    RETCODE dbmorecmds(DBPROCESS *dbproc)
    int dbiordesc(DBPROCESS *dbproc)
    
    # Results
    RETCODE dbresults(DBPROCESS *dbproc)
    int dbnextrow(DBPROCESS *dbproc)
    int dbnumcols(DBPROCESS *dbproc)
    char *dbcolname(DBPROCESS *dbproc, int column)
    int dbcoltype(DBPROCESS *dbproc, int column)
    DBINT dbcollen(DBPROCESS *dbproc, int column)
    DBINT dbdatlen(DBPROCESS *dbproc, int column)
    BYTE *dbdata(DBPROCESS *dbproc, int column)
    int dbconvert(DBPROCESS *dbproc, int srctype, BYTE *src, DBINT srclen,
                  int desttype, BYTE *dest, DBINT destlen)
    
    # Rows affected
    DBINT dbcount(DBPROCESS *dbproc)
    
    # Bind columns
    RETCODE dbbind(DBPROCESS *dbproc, int column, int vartype, 
                   DBINT varlen, BYTE *varaddr)
    
    # RPC / Stored procedures
    RETCODE dbrpcinit(DBPROCESS *dbproc, const char *rpcname, DBSMALLINT options)
    RETCODE dbrpcparam(DBPROCESS *dbproc, const char *paramname,
                       int status, int type, DBINT maxlen,
                       DBINT datalen, BYTE *value)
    RETCODE dbrpcsend(DBPROCESS *dbproc)
    
    # Timeout
    RETCODE dbsetlogintime(int seconds)
    RETCODE dbsettime(int seconds)
    int DBSETTIME
    RETCODE dbsetopt(DBPROCESS *dbproc, int option, const char *char_param, int int_param)
    RETCODE dbclropt(DBPROCESS *dbproc, int option, const char *param)
    
    # TDS version
    int dbtds(DBPROCESS *dbproc)
    
    # Error and message handlers
    ctypedef int (*EHANDLEFUNC)(DBPROCESS *dbproc, int severity, int dberr,
                                 int oserr, char *dberrstr, char *oserrstr)
    ctypedef int (*MHANDLEFUNC)(DBPROCESS *dbproc, DBINT msgno, int msgstate,
                                 int severity, char *msgtext, char *srvname,
                                 char *procname, int line)
    
    EHANDLEFUNC dberrhandle(EHANDLEFUNC handler)
    MHANDLEFUNC dbmsghandle(MHANDLEFUNC handler)
    
    ctypedef struct DBNUMERIC:
        BYTE precision
        BYTE scale
        BYTE array[33]

    # Date/time structures
    ctypedef struct DBDATEREC:
        int year
        int month
        int day
        int hour
        int minute
        int second
        int millisecond
    
    ctypedef struct DBDATEREC2:
        int year
        int month
        int day
        int hour
        int minute
        int second
        int nanosecond
        int tzone
    
    RETCODE dbdatecrack(DBPROCESS *dbproc, DBDATEREC *di, DBDATETIME *dt)
    RETCODE dbanydatecrack(DBPROCESS *dbproc, DBDATEREC2 *di, int dbtype, BYTE *data)
    
    ctypedef struct DBDATETIME:
        DBINT dtdays
        DBINT dttime
    
    # Bulk copy
    RETCODE bcp_init(DBPROCESS *dbproc, const char *tblname,
                     const char *hfile, const char *errfile, int direction)
    RETCODE bcp_bind(DBPROCESS *dbproc, BYTE *varaddr, int prefixlen,
                     DBINT varlen, BYTE *terminator, int termlen, int type, int table_column)
    RETCODE bcp_sendrow(DBPROCESS *dbproc)
    DBINT bcp_batch(DBPROCESS *dbproc)
    DBINT bcp_done(DBPROCESS *dbproc)
    RETCODE bcp_control(DBPROCESS *dbproc, int field, DBINT value)
    
    # BCP constants
    int DB_IN
    int DB_OUT
    int BCPMAXERRS
    int BCPFIRST
    int BCPLAST
    int BCPBATCH
    
    # Column metadata
    ctypedef struct DBCOL:
        int SizeOfStruct
        char Name[256]
        char ActualName[256]
        char TypeName[256]
        int Type
        int UserType
        int MaxLength
        int Precision
        int Scale
        int VarLength
        int Null
        int CaseSensitive
        int Updatable
        int Identity
    
    RETCODE dbcolinfo(DBPROCESS *dbproc, int type, DBINT column, DBINT computeid, DBCOL *pdbcol)
    
    # Null data indicator
    BYTE *DBNULL
    DBINT DBNOERR


# Encryption constants
cdef extern from "sybdb.h":
    int TDS_ENCRYPTION_DEFAULT
    int TDS_ENCRYPTION_OFF
    int TDS_ENCRYPTION_REQUEST
    int TDS_ENCRYPTION_REQUIRE
    
    # TDS version constants
    int DBTDS_4_2
    int DBTDS_5_0
    int DBTDS_7_0
    int DBTDS_7_1
    int DBTDS_7_2
    int DBTDS_7_3
    int DBTDS_7_4

    # Versions for DBSETLVERSION; not the same numbers as DBTDS_*
    int DBVERSION_42
    int DBVERSION_100
    int DBVERSION_70
    int DBVERSION_71
    int DBVERSION_72
    int DBVERSION_73
    int DBVERSION_74
    
    # Type constants
    int SYBCHAR
    int SYBVARCHAR
    int SYBINT1
    int SYBINT2
    int SYBINT4
    int SYBINT8
    int SYBFLT8
    int SYBREAL
    int SYBBIT
    int SYBDATETIME
    int SYBDATETIME4
    int SYBMONEY
    int SYBMONEY4
    int SYBTEXT
    int SYBIMAGE
    int SYBBINARY
    int SYBVARBINARY
    int SYBDECIMAL
    int SYBNUMERIC
    int SYBMSDATETIMEOFFSET

    # Error numbers
    int SYBERPND
    int SYBESMSG


# Select file descriptor for async
cdef extern from "sys/select.h":
    ctypedef struct fd_set:
        pass
    
    int select(int nfds, fd_set *readfds, fd_set *writefds,
               fd_set *exceptfds, void *timeout)
    void FD_ZERO(fd_set *set)
    void FD_SET(int fd, fd_set *set)
    int FD_ISSET(int fd, fd_set *set)
