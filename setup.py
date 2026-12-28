"""
Setup script for apymssql.
Compiles Cython extensions and links against FreeTDS.
"""

import os
import sys
from pathlib import Path

from setuptools import Extension, setup

# Try to import Cython, fall back to reading .c files if not available
try:
    from Cython.Build import cythonize
    USE_CYTHON = True
except ImportError:
    USE_CYTHON = False

# FreeTDS configuration - try common locations
FREETDS_PREFIX = os.environ.get("PYMSSQL_FREETDS", "/usr")
FREETDS_INCLUDE = os.path.join(FREETDS_PREFIX, "include")
FREETDS_LIB = os.path.join(FREETDS_PREFIX, "lib")

# Also check /usr/include directly
if not os.path.exists(os.path.join(FREETDS_INCLUDE, "sybdb.h")):
    if os.path.exists("/usr/include/sybdb.h"):
        FREETDS_INCLUDE = "/usr/include"

# Platform-specific settings
if sys.platform == "win32":
    LIBRARIES = ["ct", "sybdb"]
    EXTRA_LINK_ARGS = []
else:
    LIBRARIES = ["sybdb", "ct"]
    EXTRA_LINK_ARGS = []


def get_extensions():
    """Build list of Cython/C extensions."""
    ext_modules = []

    src_dir = Path("src/apymssql")
    pyx_file = src_dir / "_tds.pyx"

    if USE_CYTHON and pyx_file.exists():
        # Compile from .pyx
        ext_modules.append(
            Extension(
                "apymssql._tds",
                sources=[str(pyx_file)],
                include_dirs=[FREETDS_INCLUDE, str(src_dir)],
                library_dirs=[FREETDS_LIB],
                libraries=LIBRARIES,
                extra_link_args=EXTRA_LINK_ARGS,
                define_macros=[("CYTHON_LIMITED_API", "1"), ("MSDBLIB", "1")],
            )
        )
    else:
        # Look for pre-generated .c file
        c_file = src_dir / "_tds.c"
        if c_file.exists():
            ext_modules.append(
                Extension(
                    "apymssql._tds",
                    sources=[str(c_file)],
                    include_dirs=[FREETDS_INCLUDE, str(src_dir)],
                    library_dirs=[FREETDS_LIB],
                    libraries=LIBRARIES,
                    extra_link_args=EXTRA_LINK_ARGS,
                    define_macros=[("MSDBLIB", "1")],
                )
            )

    return ext_modules


def main():
    ext_modules = get_extensions()

    if USE_CYTHON and ext_modules:
        ext_modules = cythonize(
            ext_modules,
            compiler_directives={
                "language_level": "3",
                "embedsignature": True,
                "boundscheck": False,
                "wraparound": False,
                "cdivision": True,
            },
        )

    setup(
        ext_modules=ext_modules,
    )


if __name__ == "__main__":
    main()
