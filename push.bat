@echo off
setlocal EnableDelayedExpansion
rem ============================================================
rem push.bat - stagea todo, commit con mensaje random y push a GitHub
rem ============================================================
cd /d "%~dp0"

rem Genera un mensaje random: "<tipo> <area> <num>" via PowerShell.
for /f "usebackq delims=" %%M in (`powershell -NoProfile -Command "$a='fix','feat','refactor','perf','chore','update','patch','tweak','improve'; $n='client','pool','session','retry','proxy','jar','latency','breaker','worker','geo','transport','debug','identity','metrics','throttle','lifecycle','builder','config','response'; '{0} {1} {2}' -f $a[(Get-Random $a.Count)], $n[(Get-Random $n.Count)], (Get-Random -Min 100 -Max 999)"`) do set "MSG=%%M"

echo [push.bat] Mensaje: %MSG%

rem Stage de todo el working tree (incluye archivos nuevos).
git add -A

rem Commit solo si hay cambios staged.
git diff --cached --quiet
if errorlevel 1 (
    git -c user.name="LeanCoder0718" -c user.email="LeanCoder0718@users.noreply.github.com" commit -m "%MSG%"
    if errorlevel 1 (
        echo [push.bat] ERROR: el commit fallo.
        exit /b 1
    )
) else (
    echo [push.bat] Sin cambios nuevos; solo se hace push.
)

git push origin main
if errorlevel 1 (
    echo [push.bat] ERROR: el push fallo.
    exit /b 1
)

echo [push.bat] OK - codigo subido a GitHub.
endlocal
