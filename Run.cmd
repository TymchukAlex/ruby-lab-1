@echo off
setlocal
set "RESULT=1"
title Ruby Lab 2 - Variant 18
if /i "%~1"=="--logged" goto run
chcp 65001 >nul

set "LAB2_RUN=%~f0"
set "LAB2_OUTPUT=%~dp0output"
if not exist "%LAB2_OUTPUT%\." mkdir "%LAB2_OUTPUT%"
if not exist "%LAB2_OUTPUT%\." goto no_log
powershell.exe -NoProfile -Command "$ErrorActionPreference = 'Stop'; $folder = Get-Item -LiteralPath $env:LAB2_OUTPUT; if ($folder.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw 'The output folder points to another location.' }; Get-ChildItem -LiteralPath $folder.FullName -File | Where-Object { $_.Name -match '^(?:demo-\d+-\d{8}T\d{12}Z\.json|compose\.log|run\.log)$' } | ForEach-Object { Remove-Item -LiteralPath $_.FullName }"
if errorlevel 1 goto cleanup_failed
set "LAB2_LOG=%LAB2_OUTPUT%\run.log"
powershell.exe -NoProfile -Command "[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false); $log = [IO.StreamWriter]::new($env:LAB2_LOG, $false, [Text.UTF8Encoding]::new($true)); $log.AutoFlush = $true; try { & $env:LAB2_RUN --logged 2>&1 | ForEach-Object { $line = $_.ToString(); $log.WriteLine($line); [Console]::WriteLine($line) }; exit $LASTEXITCODE } finally { $log.Dispose() }"
set "RESULT=%ERRORLEVEL%"
if "%RESULT%"=="0" start "" "http://127.0.0.1:18082/"
if not "%RESULT%"=="0" echo Exit code %RESULT%. Log: "%LAB2_LOG%"
goto finish

:no_log
echo Could not create the output folder next to Run.cmd.
goto finish

:cleanup_failed
echo Could not clear the previous reports and logs.
goto finish

:run
pushd "%~dp0" || exit /b 1
if not exist "compose.yaml" goto incomplete
if not exist "demo.rb" goto incomplete

set "LOCAL_RUBY=%~dp0..\..\.runtime\rubyinstaller-3.4.13-1-x64\bin"
if exist "%LOCAL_RUBY%\ruby.exe" set "PATH=%LOCAL_RUBY%;%PATH%"
where.exe ruby >nul 2>&1
if errorlevel 1 goto no_ruby

where.exe docker >nul 2>&1
if not errorlevel 1 goto docker_ready
if exist "%LOCALAPPDATA%\Programs\DockerDesktop\resources\bin\docker.exe" goto docker_user
if not exist "%ProgramFiles%\Docker\Docker\resources\bin\docker.exe" goto no_docker
set "PATH=%ProgramFiles%\Docker\Docker\resources\bin;%PATH%"
goto docker_ready

:docker_user
set "PATH=%LOCALAPPDATA%\Programs\DockerDesktop\resources\bin;%PATH%"

:docker_ready
call docker compose version >nul 2>&1
if errorlevel 1 goto no_compose
call docker info --format "{{.OSType}}" >nul
if errorlevel 1 goto no_engine

echo Starting PostgreSQL, Kafka, MongoDB, and Ruby services with Swagger UI...
set "STAGE=building and starting containers"
call docker compose --ansi never --progress plain up --build -d >"output\compose.log" 2>&1
if errorlevel 1 goto failed
set "STAGE=checking the Kafka topic"
call docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic products-v18 >>"output\compose.log" 2>&1
if errorlevel 1 goto failed
set "STAGE=running the Ruby demo"
echo.
call ruby -E UTF-8 demo.rb
if errorlevel 1 goto failed
set "STAGE=checking the Swagger API"
call docker compose exec -T api ruby -rnet/http -ruri -e "['/openapi.json','/postgres/products','/kafka/messages?limit=1','/mongo/products'].each { |path| response = Net::HTTP.get_response(URI('http://127.0.0.1:8080' + path)); abort(path + ' returned HTTP ' + response.code) unless response.is_a?(Net::HTTPSuccess) }"
if errorlevel 1 goto failed
set "RESULT=0"
goto close

:failed
set "RESULT=%ERRORLEVEL%"
echo Demo failed while %STAGE% ^(exit code %RESULT%^).
if exist "output\compose.log" echo Build and startup log: "%~dp0output\compose.log"
call docker compose ps -a
echo Last service logs:
call docker compose logs --no-color --tail 15 postgres kafka mongo producer consumer api
goto close

:incomplete
echo The project files are missing. Open Run.cmd from the project folder.
goto close

:no_ruby
echo Ruby was not found.
goto close

:no_docker
echo Docker was not found. This demo needs Docker and Compose v2.
goto close

:no_compose
echo Docker Compose v2 was not found.
goto close

:no_engine
echo Docker Engine is unavailable. Start Docker Desktop.

:close
popd
exit /b %RESULT%

:finish
echo.
pause
exit /b %RESULT%
