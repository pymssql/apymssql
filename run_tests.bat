@echo off
REM Run tests using virtual environment (Windows)

echo Activating virtual environment...
call .venv\Scripts\activate.bat

echo Running tests...
python -m pytest tests/ -v

echo.
echo Tests completed!
