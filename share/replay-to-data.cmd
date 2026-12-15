@echo off
setlocal EnableExtensions EnableDelayedExpansion
rem ------------------------------------------------------------------------------------------------------------------
rem  2D-POSTSTATS  replay -> data
rem  One Deadlock replay file in, thirteen parquet artifacts + demo.json out. No install, no network, no helper.
rem
rem  Three ways to use it:
rem    drag a .dem file onto this .cmd
rem    replay-to-data.cmd "C:\path\154432237.dem"
rem    replay-to-data.cmd "C:\path\154432237.dem" "D:\out"
rem
rem  Needs localdemo.exe in this same folder and nothing else: Windows 10/11 x64, no Python, no .NET, no Rust.
rem  Output goes to %LOCALAPPDATA%\2d-poststats\out\<matchid>\ unless you name a folder or set POSTSTATS_OUT.
rem  POSTSTATS_NO_PAUSE=1 keeps the window from waiting for a key (for scripts). POSTSTATS_NO_OPEN=1 stops Explorer.
rem
rem  No `!` in any echo text below: with delayed expansion on, a lone `!` is a delimiter and gets eaten.
rem ------------------------------------------------------------------------------------------------------------------

set "HERE=%~dp0"
set "EXE=%HERE%localdemo.exe"
set "DEMO=%~1"
set "OUT=%~2"
rem  The full dump is optional and off by default: `raw` writes every observation and event the parse sees,
rem  `all` adds every field of every entity of every class (65.7 million rows on a 33-minute match, ~290 MB,
rem  and a second pass over the file). Both are word arguments, not flags, because `%~3` is where a third
rem  positional argument lands on this wrapper.
set "DUMP=%~3"
set "RAWF="
if /i "%DUMP%"=="raw" set "RAWF=--raw"
if /i "%DUMP%"=="all" set "RAWF=--raw=all"
if defined DUMP if not defined RAWF (
  echo [x] "%DUMP%" is not a dump this tool has: it is `raw` or `all`, or leave it out.
  goto :fail
)
if not defined OUT if defined POSTSTATS_OUT set "OUT=%POSTSTATS_OUT%"
if not defined OUT set "OUT=%LOCALAPPDATA%\2d-poststats\out"
rem A path that ends in a backslash would eat the closing quote on its way into the program's argv: `D:\` -> `D:\.`
set "OUTARG=%OUT%"
if "%OUTARG:~-1%"=="\" set "OUTARG=%OUTARG%."

if not exist "%EXE%" (
  echo [x] localdemo.exe is not in this folder:
  echo     %HERE%
  echo     Put localdemo.exe beside replay-to-data.cmd and run again.
  goto :fail
)

if not defined DEMO call :find_demo
if not defined DEMO (
  echo  2D-POSTSTATS  replay -^> data
  echo.
  echo  Usage: replay-to-data.cmd "path\to\match.dem" ["path\to\output folder"] [raw^|all]
  echo         or drag a .dem file onto replay-to-data.cmd
  echo.
  echo  A replay from the game: Watch -^> the match -^> Download Replay. It lands in
  echo  ...\steamapps\common\Deadlock\game\citadel\addons\replays\^<matchid^>.dem
  goto :fail
)

if not exist "%DEMO%" (
  echo [x] no such file: "%DEMO%"
  goto :fail
)

rem The parser reads the uncompressed PBDEMS2 file the game writes. A copy out of Steam's download cache keeps the
rem bz2/zstd wrapper, and the parser refuses it with "magic bytes mismatch"; name that problem before the 6-second run.
set "EXT="
for %%F in ("%DEMO%") do set "EXT=%%~xF"
if /i "!EXT!"==".bz2" goto :wrapped
if /i "!EXT!"==".zst" goto :wrapped
if /i "!EXT!"==".zstd" goto :wrapped
goto :run

:wrapped
echo [x] "%DEMO%" is still compressed.
echo     This tool reads the plain PBDEMS2 file the game downloads (Watch -^> Download Replay), which lands in
echo     ...\Deadlock\game\citadel\addons\replays\^<matchid^>.dem. Unpack a .bz2/.zst copy before running it here.
goto :fail

:run
if not exist "%OUT%" mkdir "%OUT%" 2>nul
echo  2D-POSTSTATS  replay -^> data
echo    replay : "%DEMO%"
echo    output : "%OUT%"
if defined RAWF echo    dump   : %RAWF%
echo.
"%EXE%" "%DEMO%" "%OUTARG%" %RAWF%
if errorlevel 1 goto :runfail

rem The newest folder under the output root is this run's: the program names it after the match id in the file name.
set "LATEST="
for /f "delims=" %%D in ('dir /b /ad /o-d "%OUT%" 2^>nul') do if not defined LATEST set "LATEST=%%D"
echo.
if defined LATEST (
  echo Done: "%OUT%\%LATEST%"
  if not defined POSTSTATS_NO_OPEN start "" "%OUT%\%LATEST%"
) else (
  echo Done: "%OUT%"
  if not defined POSTSTATS_NO_OPEN start "" "%OUT%"
)
goto :end

:runfail
echo.
echo [x] localdemo.exe failed on this file. The message above is the reason; the two common ones are
echo     "magic bytes mismatch" (not a Deadlock replay, or still compressed) and a truncated download.
goto :fail

:fail
rem A window that closed before the message was read is the same as no message: wait for a key unless a script said no.
if not defined POSTSTATS_NO_PAUSE pause
endlocal & exit /b 2

:end
if not defined POSTSTATS_NO_PAUSE pause
endlocal & exit /b 0

rem ----------------------------------------------------------------------------------------------------------------
rem  No argument: accept the only .dem in the folder this was launched from, and refuse to guess between several.
rem  `dir /b` rather than a `for %%F in ("*.dem")` glob: the glob does not expand in every cmd interpreter.
rem ----------------------------------------------------------------------------------------------------------------
:find_demo
set "N=0"
for /f "delims=" %%F in ('dir /b /a-d "*.dem" 2^>nul') do (
  set /a N+=1
  set "ONLY=%%~fF"
)
if !N!==1 (
  set "DEMO=!ONLY!"
  exit /b 0
)
if !N! gtr 1 (
  echo [?] there is more than one .dem in "%CD%"; name the one you want:
  for /f "delims=" %%F in ('dir /b /a-d "*.dem" 2^>nul') do echo       replay-to-data.cmd "%%~fF"
)
exit /b 0
