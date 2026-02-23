@echo off
REM Test Databricks LLM API response format

set DATABRICKS_URL=https://dbc-3247cc85-ef1e.cloud.databricks.com/serving-endpoints/databricks-meta-llama-3-3-70b-instruct/invocations
REM Try plaintext token first, then fall back to encrypted
set DATABRICKS_TOKEN=%DATABRICKS_LLM_TOKEN%
if "%DATABRICKS_TOKEN%"=="" (
    echo Plaintext token not set, attempting to decrypt encrypted token...
    for /f "delims=" %%i in ('python -c "from backend.encryption import get_fernet_key; from cryptography.fernet import Fernet; import os; f=Fernet(get_fernet_key()); print(f.decrypt(os.environ['DATABRICKS_LLM_TOKEN_ENC'].encode()).decode())"') do set DATABRICKS_TOKEN=%%i
)

if "%DATABRICKS_TOKEN%"=="" (
    echo ERROR: DATABRICKS_LLM_TOKEN not set and decryption failed
    exit /b 1
)

echo Testing Databricks LLM API...
echo ===============================
echo.

curl -X POST "%DATABRICKS_URL%" ^
  -H "Authorization: Bearer %DATABRICKS_TOKEN%" ^
  -H "Content-Type: application/json" ^
  -d "{\"messages\": [{\"role\": \"system\", \"content\": \"Convert Oracle DDL to Databricks SQL.\"}, {\"role\": \"user\", \"content\": \"Convert this Oracle DDL to Databricks SQL: CREATE TABLE TEST (ID NUMBER(10));\"}], \"temperature\": 0.1, \"max_tokens\": 8192}" ^
  -v 2>&1

echo.
echo ===============================
echo Test complete.
pause
