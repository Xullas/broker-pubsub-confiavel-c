@echo off
setlocal

:: -------------------------------------------------------------------------
:: PASSO 0: Localizar binarios (build\ ou cmake-build-debug\)
:: -------------------------------------------------------------------------
set "BIN_DIR="
if exist "build\broker.exe" if exist "build\producer.exe" if exist "build\consumer.exe" set "BIN_DIR=build"
if not defined BIN_DIR if exist "cmake-build-debug\broker.exe" if exist "cmake-build-debug\producer.exe" if exist "cmake-build-debug\consumer.exe" set "BIN_DIR=cmake-build-debug"

if not defined BIN_DIR (
    echo [ERRO] Binarios nao encontrados. Compile o projeto antes de rodar.
    exit /b 1
)

:: Limpa processos antigos na porta 8080
taskkill /F /IM broker.exe > nul 2>&1
taskkill /F /IM consumer.exe > nul 2>&1
taskkill /F /IM producer.exe > nul 2>&1

:: -------------------------------------------------------------------------
:: PASSO 1: Subir o Broker
:: -------------------------------------------------------------------------
echo 1. Abrindo BROKER...
start "1_BROKER" cmd /k "%BIN_DIR%\broker.exe"
timeout /t 2 /nobreak > nul

:: -------------------------------------------------------------------------
:: PASSO 2: Abrir CONSUMIDOR A (1a sessao -> queda -> pausa 6s -> 2a sessao)
:: - Primeiro timeout em 5s para liberar o aviso visual logo apos o taskkill
:: -------------------------------------------------------------------------
echo 2. Abrindo CONSUMIDOR A (caira e reconectara na mesma janela)...
start "2_CONS_A" cmd /k "(echo cons_A& echo esportes& echo 0& timeout /t 5 /nobreak > nul) | %BIN_DIR%\consumer.exe & echo. & echo === [SIMULACAO] cons_A CAIU! Aguardando 6s para reconectar... === & echo. & timeout /t 6 /nobreak > nul & (echo cons_A& echo esportes& echo 0& timeout /t 10 /nobreak > nul) | %BIN_DIR%\consumer.exe"
timeout /t 1 /nobreak > nul

:: Captura o PID do primeiro consumer.exe (cons_A) para derruba-lo no Passo 5
for /f "tokens=2 delims=," %%P in ('tasklist /FI "IMAGENAME eq consumer.exe" /FO CSV /NH') do set "PID_CONS_A=%%~P"

:: -------------------------------------------------------------------------
:: PASSO 3: Abrir CONSUMIDOR B (50% perda de ACK - instavel, mas converge rapido)
:: -------------------------------------------------------------------------
echo 3. Abrindo CONSUMIDOR B (50%% perda)...
start "3_CONS_B" cmd /k "(echo cons_B& echo esportes& echo 50& timeout /t 40 /nobreak > nul) | %BIN_DIR%\consumer.exe"
timeout /t 1 /nobreak > nul

:: -------------------------------------------------------------------------
:: PASSO 4: Abrir PRODUTOR UNICO (#1..#4 -> pausa 7s -> #5..#6)
:: -------------------------------------------------------------------------
echo 4. Abrindo PRODUTOR UNICO...
start "4_PRODUCER" cmd /k "(echo noticias Boletim economico& echo /burst esportes 3& timeout /t 7 /nobreak > nul& echo esportes Gol nos acrescimos& echo esportes Fim de partida& timeout /t 2 /nobreak > nul) | %BIN_DIR%\producer.exe"

:: Aguarda 3s para #1..#4 serem entregues
timeout /t 3 /nobreak > nul

:: -------------------------------------------------------------------------
:: PASSO 5: Derrubar APENAS o primeiro consumer.exe do cons_A
:: -------------------------------------------------------------------------
echo 5. Derrubando CONSUMIDOR A (PID %PID_CONS_A%)...
taskkill /F /PID %PID_CONS_A% > nul 2>&1

:: Aguarda 30s para o cons_A reconectar, receber #5..#6 e o cons_B finalizar
timeout /t 30 /nobreak > nul

:: -------------------------------------------------------------------------
:: PASSO 6: Encerrar executaveis (mantendo as 4 janelas visiveis)
:: -------------------------------------------------------------------------
echo 6. Encerrando processos (as 4 janelas permanecem abertas)...
taskkill /F /IM consumer.exe > nul 2>&1
taskkill /F /IM broker.exe > nul 2>&1
echo Concluido!