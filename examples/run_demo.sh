#!/usr/bin/env bash
set +m
# =========================================================================
# Script de Demonstracao Automatizada - Message Broker Pub/Sub (Linux)
# Equivalente ao examples/run_demo.bat
# =========================================================================

# Garante execucao a partir da raiz do repositorio
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$ROOT_DIR" || exit 1

# -------------------------------------------------------------------------
# PASSO 0: Localizar ou compilar binarios (build/ ou cmake-build-debug/)
# -------------------------------------------------------------------------
BIN_DIR=""
if [[ -x "build/broker" && -x "build/producer" && -x "build/consumer" ]]; then
    BIN_DIR="build"
elif [[ -x "cmake-build-debug/broker" && -x "cmake-build-debug/producer" && -x "cmake-build-debug/consumer" ]]; then
    BIN_DIR="cmake-build-debug"
else
    echo "[INFO] Binarios nao encontrados. Compilando projeto via CMake..."
    cmake -B build && cmake --build build
    if [[ -x "build/broker" && -x "build/producer" && -x "build/consumer" ]]; then
        BIN_DIR="build"
    else
        echo "[ERRO] Falha ao compilar os binarios."
        exit 1
    fi
fi

# Limpa processos antigos na porta 8080
pkill -9 -x broker   >/dev/null 2>&1 || true
pkill -9 -x consumer >/dev/null 2>&1 || true
pkill -9 -x producer >/dev/null 2>&1 || true

# Funcao auxiliar para abrir janela de terminal (se houver interface grafica)
open_terminal() {
    local title="$1"
    local cmd="$2"

    if [[ -n "$DISPLAY" || -n "$WAYLAND_DISPLAY" ]]; then
        if command -v gnome-terminal >/dev/null 2>&1; then
            gnome-terminal --title="$title" -- bash +m -c "{ $cmd; } 2>/dev/null; echo; read -p 'Pressione ENTER para fechar...'" &
            return 0
        elif command -v xfce4-terminal >/dev/null 2>&1; then
            xfce4-terminal --title="$title" --hold -e "bash +m -c \"{ $cmd; } 2>/dev/null\"" &
            return 0
        elif command -v konsole >/dev/null 2>&1; then
            konsole --noclose -p tabtitle="$title" -e bash +m -c "{ $cmd; } 2>/dev/null" &
            return 0
        elif command -v xterm >/dev/null 2>&1; then
            xterm -T "$title" -hold -e bash +m -c "{ $cmd; } 2>/dev/null" &
            return 0
        fi
    fi

    # Fallback para modo headless/SSH (exibe direto no terminal atual com prefixo)
    bash +m -c "$cmd" 2>/dev/null | sed -u "s/^/[$title] /" &
}

# -------------------------------------------------------------------------
# PASSO 1: Subir o Broker
# -------------------------------------------------------------------------
echo "1. Abrindo BROKER..."
open_terminal "1_BROKER" "./$BIN_DIR/broker"
sleep 2

# -------------------------------------------------------------------------
# PASSO 2: Abrir CONSUMIDOR A (1a sessao -> queda -> pausa 6s -> 2a sessao)
# -------------------------------------------------------------------------
echo "2. Abrindo CONSUMIDOR A (caira e reconectara na mesma janela)..."
CMD_CONS_A="(printf 'cons_A\nesportes\n0\n'; sleep 5) | ./$BIN_DIR/consumer; \
echo ''; \
echo '=== [SIMULACAO] cons_A CAIU! Aguardando 6s para reconectar... ==='; \
echo ''; \
sleep 6; \
(printf 'cons_A\nesportes\n0\n'; sleep 30) | ./$BIN_DIR/consumer"

open_terminal "2_CONS_A" "$CMD_CONS_A"
sleep 1

# Captura o PID do primeiro consumer (cons_A) para derruba-lo no Passo 5
PID_CONS_A=$(pgrep -n -x consumer)

# -------------------------------------------------------------------------
# PASSO 3: Abrir CONSUMIDOR B (50% perda de ACK - instavel, mas converge)
# -------------------------------------------------------------------------
echo "3. Abrindo CONSUMIDOR B (50% perda)..."
CMD_CONS_B="(printf 'cons_B\nesportes\n50\n'; sleep 50) | ./$BIN_DIR/consumer"
open_terminal "3_CONS_B" "$CMD_CONS_B"
sleep 1

# -------------------------------------------------------------------------
# PASSO 4: Abrir PRODUTOR UNICO (#1..#4 -> pausa 7s -> #5..#6)
# -------------------------------------------------------------------------
echo "4. Abrindo PRODUTOR UNICO..."
CMD_PRODUCER="(printf 'noticias Boletim economico\n/burst esportes 3\n'; sleep 7; printf 'esportes Gol nos acrescimos\nesportes Fim de partida\n'; sleep 2) | ./$BIN_DIR/producer"
open_terminal "4_PRODUCER" "$CMD_PRODUCER"

# Aguarda 3s para #1..#4 serem entregues
sleep 3

# -------------------------------------------------------------------------
# PASSO 5: Derrubar APENAS o primeiro consumer do cons_A
# -------------------------------------------------------------------------
echo "5. Derrubando CONSUMIDOR A (PID $PID_CONS_A)..."
if [[ -n "$PID_CONS_A" ]]; then
    kill -9 "$PID_CONS_A" >/dev/null 2>&1 || true
fi

# Aguarda 30s para o cons_A reconectar, receber #5..#6 e o cons_B finalizar
sleep 30

# -------------------------------------------------------------------------
# PASSO 6: Encerrar executaveis (mantendo as 4 janelas visiveis)
# -------------------------------------------------------------------------
echo "6. Encerrando processos (as 4 janelas permanecem abertas)..."
pkill -9 -x consumer >/dev/null 2>&1 || true
pkill -9 -x broker   >/dev/null 2>&1 || true
echo "Concluido!"