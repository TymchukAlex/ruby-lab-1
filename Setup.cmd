@echo off
setlocal
set "RESULT=1"
title Ruby Lab 2 - Docker setup
if /i "%~1"=="--wsl-admin" goto run_wsl

wsl.exe --version >nul 2>&1
if errorlevel 1 goto install_wsl

set "DOCKER_DESKTOP=%LOCALAPPDATA%\Programs\DockerDesktop\Docker Desktop.exe"
if exist "%DOCKER_DESKTOP%" goto start_docker
set "DOCKER_DESKTOP=%ProgramFiles%\Docker\Docker\Docker Desktop.exe"
if exist "%DOCKER_DESKTOP%" goto start_docker

set "DOCKER_DESKTOP=%LOCALAPPDATA%\Programs\DockerDesktop\Docker Desktop.exe"
set "INSTALLER=%USERPROFILE%\Downloads\Docker Desktop Installer.exe"
if not exist "%INSTALLER%" goto no_installer

echo Installing Docker Desktop for the current user...
powershell.exe -NoProfile -Command "$sig = Get-AuthenticodeSignature -FilePath $env:INSTALLER; if ($sig.Status -ne 'Valid' -or $sig.SignerCertificate.Subject -notmatch '(?:^|,\s*)CN=Docker Inc(?:,|$)') { Write-Host 'Installer signature could not be verified.'; exit 1 }; $p = Start-Process -FilePath $env:INSTALLER -ArgumentList 'install','--user','--backend=wsl-2' -Wait -PassThru -ErrorAction Stop; exit $p.ExitCode"
if errorlevel 1 goto docker_failed
if not exist "%DOCKER_DESKTOP%" goto docker_failed

:start_docker
start "" "%DOCKER_DESKTOP%"
if errorlevel 1 goto docker_failed
echo Wait until Docker Desktop shows that the engine is running, then open Run.cmd.
set "RESULT=0"
goto finish

:install_wsl
echo Windows will ask for administrator approval to install WSL 2.
set "LAB2_SETUP_FILE=%~f0"
powershell.exe -NoProfile -Command "try { $quote = [char]34; $argsLine = '/d /c ' + $quote + $quote + $env:LAB2_SETUP_FILE + $quote + ' --wsl-admin' + $quote; $p = Start-Process -FilePath $env:ComSpec -ArgumentList $argsLine -Verb RunAs -Wait -PassThru -ErrorAction Stop; exit $p.ExitCode } catch { Write-Host $_.Exception.Message; exit 1 }"
set "RESULT=%ERRORLEVEL%"
if "%RESULT%"=="3010" set "RESULT=0"
if not "%RESULT%"=="0" goto wsl_failed
echo Restart Windows if requested, then open Setup.cmd again to install Docker.
goto finish

:run_wsl
echo Installing WSL 2 without a Linux distribution...
wsl.exe --install --no-distribution
set "RESULT=%ERRORLEVEL%"
echo.
echo WSL installer exit code: %RESULT%
goto finish

:wsl_failed
echo WSL setup did not finish. See the Windows message above.
goto finish

:docker_failed
echo Docker setup did not finish. See the installer message above.
goto finish

:no_installer
echo Save the official Docker Desktop Installer.exe in Downloads and open this script again.
echo https://docs.docker.com/desktop/setup/install/windows-install/

:finish
echo.
pause
exit /b %RESULT%
