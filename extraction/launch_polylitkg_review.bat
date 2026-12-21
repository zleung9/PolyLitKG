@echo off
cd /d "%~dp0"
if exist ".venv\Scripts\python.exe" (
  ".venv\Scripts\python.exe" "polylitkg_review.py"
) else (
  py -3 "polylitkg_review.py"
)
if errorlevel 1 pause
