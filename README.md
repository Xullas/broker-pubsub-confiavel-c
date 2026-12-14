# 📨 Message Broker Distribuído (Publish/Subscribe) em C

Implementação de um serviço de mensageria assíncrono baseado no paradigma **Publish/Subscribe (Pub/Sub)** em linguagem C pura, desenvolvido como trabalho final da disciplina **FACOM32606 – Sistemas Distribuídos** (Universidade Federal de Uberlândia – UFU).

O sistema opera sobre **sockets TCP** com suporte multiplataforma (**Windows / Winsock2** e **Linux / POSIX**) e implementa garantias de entrega na camada de aplicação (**ACK**, **retransmissão temporizada**, **deduplicação/idempotência** e **retenção offline com recovery**).

---

## ✨ Principais Recursos

- **Desacoplamento por Tópicos:** Produtores publicam eventos em tópicos nomeados sem conhecer os consumidores inscritos.
- **Concorrência Multi-thread (`pthreads`):** O Broker utiliza uma *thread* dedicada para aceitar conexões (`accept`), uma *thread* por cliente conectado e uma *thread* supervisora para controle de *timeouts*, sincronizadas via `pthread_mutex_t`.
- **Entrega Confiável (*At-Least-Once*):** Cada mensagem enviada exige confirmação explícita (`ACK`) da aplicação consumidora. Em caso de perda, o Broker reenvia a mensagem automaticamente em até **5 tentativas**.
- **Idempotência no Consumidor:** O cliente mantém um histórico circular dos `msg_id` já processados, descartando retransmissões duplicadas (`[DUPLICADA]`) e reenviando o `ACK` ao servidor.
- **Tolerância a Falhas e *Recovery*:** Assinaturas são vinculadas ao `client_id` lógico (e não ao descritor de socket). Caso um consumidor caia, novas mensagens do tópico ficam retidas em fila (`[QUEUE]`) e são entregues em ordem na reconexão (`[RECOVERY]`).
- **Portabilidade Windows / Linux:** Abstração de rede em `protocol.h` e build automatizado via `CMake` com scripts de demonstração para ambos os sistemas operacionais.

---



## 🏗️ Arquitetura e Fluxo do Protocolo



### Visão Geral dos Componentes



```mermaid
flowchart LR
    P[Producer] -- "PUB msg_id topico payload" --> BrokerBox
    subgraph BrokerBox["Message Broker (Porta 8080)"]
        direction TB
        T1["Thread Accept\n(Novas Conexões)"]
        T2["Threads de Clientes\n(SUB / PUB / ACK)"]
        T3["Thread Supervisora\n(Timeout & Retransmissão)"]
        Q[("Filas por client_id\n(Protegidas por Mutex)")]
        T2 <--> Q
        T3 <--> Q
    end
    BrokerBox -- "MSG msg_id topico payload" --> CA["Consumer A\n(0% perda ACK)"]
    CA -- "ACK client_id msg_id" --> BrokerBox
    BrokerBox -- "MSG / RETRY" --> CB["Consumer B\n(50% perda ACK)"]
    CB -. "ACK perdido / reenviado" .-> BrokerBox
```

### Cenários de Falha e Recuperação (*Sequence Diagram*)

```mermaid
sequenceDiagram
    participant P as Producer
    participant B as Broker (8080)
    participant A as cons_A (Estável)
    participant B2 as cons_B (50% Perda ACK)

    A->>B: SUB cons_A esportes
    B2->>B: SUB cons_B esportes

    Note over P,B2: 1. Retransmissão e Deduplicação
    P->>B: PUB #3 esportes Mensagem_em_rajada_2
    B->>A: MSG esportes #3 Mensagem_em_rajada_2
    B->>B2: MSG esportes #3 Mensagem_em_rajada_2
    A->>B: ACK cons_A #3
    B2--xB: ACK cons_B #3 (Perdido)
    Note over B: Timeout expirado
    B->>B2: MSG esportes #3 [RETRY 1/5]
    Note over B2: ID #3 já processado -> [DUPLICADA]
    B2->>B: ACK cons_B #3

    Note over P,B2: 2. Queda Abrupta e Recovery Offline
    A--xB: Queda abrupta (PID encerrado)
    P->>B: PUB #5 esportes Gol nos acrescimos
    Note over B: cons_A offline -> Retida em [QUEUE]
    B->>B2: MSG esportes #5 Gol nos acrescimos
    B2->>B: ACK cons_B #5
    Note over A: cons_A reiniciado após 6s
    A->>B: SUB cons_A esportes
    B->>A: MSG esportes #5 [RECOVERY]
    A->>B: ACK cons_A #5
```

### 📡 Protocolo de Aplicação
A comunicação interna entre clientes e servidor utiliza mensagens textuais delimitadas por quebra de linha (`\n`) sobre TCP:

| Direção | Comando / Formato (Rede) | Descrição |
| :--- | :--- | :--- |
| `Client -> Broker` | `SUB <client_id> <topico>` | Registra ou reconecta um consumidor em um tópico e dispara o envio de mensagens pendentes. |
| `Client -> Broker` | `PUB <msg_id> <topico> <payload>` | Publica uma nova mensagem no tópico especificado *(o `<msg_id>` é gerado automaticamente pelo `producer` antes do envio)*. |
| `Broker -> Client` | `MSG <msg_id> <topico> <payload>` | Encaminha a mensagem publicada ao consumidor inscrito. |
| `Client -> Broker` | `ACK <client_id> <msg_id>` | Confirma o recebimento da mensagem para remoção da fila de retransmissão. |

> **Nota de uso no terminal (`producer`):** Ao executar o `producer` manualmente, o usuário informa apenas `<topico> <payload>` (ex.: `esportes Gol no final`) ou o comando auxiliar `/burst <topico> <quantidade>`. O cliente gera o `<msg_id>` sequencial automaticamente e monta o comando `PUB` completo antes de transmiti-lo ao `Broker`.

---

## 📁 Estrutura do Repositório

```text
broker-pubsub-confiavel-c/
├── examples/
│   ├── run_demo.bat    # Orquestração automatizada dos testes no Windows
│   └── run_demo.sh     # Orquestração automatizada dos testes no Linux
├── .gitignore          # Arquivos e pastas ignorados pelo Git (builds locais)
├── broker.c            # Servidor central multi-thread, roteamento, filas e retransmissão
├── CMakeLists.txt      # Configuração de build multiplataforma (linkagem estática no Windows)
├── consumer.c          # Cliente assinante com deduplicação e simulação de perda de ACK
├── Makefile            # Atalho de compilação via make no Linux/MinGW
├── producer.c          # Cliente emissor (envio unitário e comando /burst)
├── protocol.h          # Constantes do protocolo e camada de portabilidade Winsock2/POSIX
└── README.md           # Documentação do projeto
```

---

## 🚀 Guia Completo: Como Instalar, Compilar e Executar

Escolha abaixo o guia correspondente ao seu sistema operacional. Todas as etapas partem de um computador recém-ligado, incluindo a verificação e instalação das ferramentas necessárias.

---

### 🪟 Guia 1: Windows (10 / 11)

#### 1. Verificar e Instalar Dependências (Git, GCC/MinGW e CMake)
Abra o **PowerShell** ou o **Prompt de Comando (cmd)** e verifique se as ferramentas já estão instaladas:

```powershell
git --version
gcc --version
cmake --version
```

Caso algum comando não seja reconhecido, instale tudo rapidamente usando o gerenciador de pacotes nativo do Windows (**winget**):

```powershell
winget install --id Git.Git -e --source winget
winget install --id Kitware.CMake -e --source winget
winget install --id BrechtSanders.WinLibs.POSIX.UCRT -e --source winget
```

> **Importante:** Após a instalação, **feche e abra novamente** o terminal para que o Windows atualize as variáveis de ambiente (`PATH`).

#### 2. Clonar o Repositório

```powershell
git clone [https://github.com/Xullas/broker-pubsub-confiavel-c.git](https://github.com/Xullas/broker-pubsub-confiavel-c.git)
cd broker-pubsub-confiavel-c
```

#### 3. Compilar o Projeto
Gere os arquivos de build com o CMake (usando MinGW Makefiles) e compile os executáveis:

```powershell
cmake -B build -G "MinGW Makefiles"
cmake --build build
```

Os executáveis `broker.exe`, `producer.exe` e `consumer.exe` serão gerados na pasta `build\`.

#### 4. Executar a Demonstração Automatizada (Recomendado)
Na raiz do repositório, execute o script Batch:

```bat
examples\run_demo.bat
```

> **Aviso do Firewall do Windows:** Na primeira vez que o `broker.exe` iniciar, o Windows Defender Firewall exibirá um alerta solicitando permissão de rede porque o servidor abre a porta TCP `8080`. Clique em **Permitir acesso** para que os clientes possam se conectar.

O script abrirá **4 janelas do Prompt de Comando** (`1_BROKER`, `2_CONS_A`, `3_CONS_B` e `4_PRODUCER`) e executará automaticamente todo o roteiro de testes (entrega normal, rajada, queda abrupta de consumidor, retenção em fila, reconexão com *recovery* e retransmissão por perda de ACK).

---

### 🐧 Guia 2: Linux (Ubuntu / Debian / Mint)

#### 1. Verificar e Instalar Dependências (`git`, `build-essential` e `cmake`)
Abra o terminal (`Ctrl + Alt + T`) e verifique se o compilador C e o CMake estão disponíveis:

```bash
git --version
gcc --version
cmake --version
```

Se algum deles não estiver instalado, atualize os repositórios e instale os pacotes necessários via `apt`:

```bash
sudo apt update && sudo apt install -y git build-essential cmake
```

*(O pacote `build-essential` já inclui o compilador `gcc`, o `make` e os cabeçalhos padrão de threads POSIX `pthread`).*

#### 2. Clonar o Repositório

```bash
git clone [https://github.com/Xullas/broker-pubsub-confiavel-c.git](https://github.com/Xullas/broker-pubsub-confiavel-c.git)
cd broker-pubsub-confiavel-c
```

#### 3. Compilar o Projeto

```bash
cmake -B build
cmake --build build
```

Os binários `broker`, `producer` e `consumer` serão gerados dentro do diretório `build/`.

#### 4. Executar a Demonstração Automatizada (Recomendado)
Dê permissão de execução ao script Shell e inicie o teste orquestrado:

```bash
chmod +x examples/run_demo.sh
./examples/run_demo.sh
```

> **Nota:** Em ambientes gráficos (GNOME, XFCE, KDE), o script abre 4 janelas separadas (`1_BROKER`, `2_CONS_A`, `3_CONS_B` e `4_PRODUCER`). Em sessões SSH ou terminais sem interface gráfica (*headless*), os logs são exibidos unificados no terminal atual com prefixos por componente.

---

### 🖥️ Execução Manual (Opcional — Passo a Passo em Terminais Separados)

Caso prefira testar o comportamento interativo sem usar os scripts automatizados, abra **três terminais** na raiz do projeto (após compilar na pasta `build/`):

1. **Terminal 1 — Iniciar o Broker (Servidor):**
   ```bash
   ./build/broker        # Linux (no Windows: .\build\broker.exe)
   ```

2. **Terminal 2 — Iniciar um Consumidor:**
   ```bash
   ./build/consumer      # Linux (no Windows: .\build\consumer.exe)
   ```
   Em seguida, preencha os três parâmetros solicitados interativamente:
   ```text
   ID do cliente: cons_1
   Topico para assinar: esportes
   Taxa simulada de perda de ACK (%): 0
   ```
   *(Dica: para testar falhas de rede e retransmissão, abra um quarto terminal com outro consumidor, como `cons_2`, e informe `50` na taxa de perda de ACK).*

3. **Terminal 3 — Iniciar o Produtor e Publicar Mensagens:**
   ```bash
   ./build/producer      # Linux (no Windows: .\build\producer.exe)
   ```
   Com o produtor conectado, digite os comandos de publicação diretamente no console:
    * **Envio unitário (`<topico> <mensagem>`):**
      ```text
      esportes Gol nos acrescimos
      ```
    * **Envio em rajada (`/burst <topico> <quantidade>`):**
      ```text
      /burst esportes 5
      ```
      
---
## 🧪 Evidência de Execução (Logs Reais)

Saída capturada no terminal do **Broker** durante a execução da demonstração automatizada:

```text
=== BROKER INICIADO NA PORTA 8080 ===
[SUB] Cliente 'cons_A' inscrito no topico 'esportes'.
[SUB] Cliente 'cons_B' inscrito no topico 'esportes'.
[PUB] Msg #1 no topico 'noticias' ignorada (nenhum assinante registrado).
[PUB] Msg #2 enviada para 'cons_A' (topico 'esportes').
[PUB] Msg #2 enviada para 'cons_B' (topico 'esportes').
[ACK] Confirmacao recebida de 'cons_A' para msg #2. Removida da fila.
[PUB] Msg #3 enviada para 'cons_A' (topico 'esportes').
[PUB] Msg #3 enviada para 'cons_B' (topico 'esportes').
[ACK] Confirmacao recebida de 'cons_B' para msg #2. Removida da fila.
[ACK] Confirmacao recebida de 'cons_A' para msg #3. Removida da fila.
[PUB] Msg #4 enviada para 'cons_A' (topico 'esportes').
[PUB] Msg #4 enviada para 'cons_B' (topico 'esportes').
[ACK] Confirmacao recebida de 'cons_A' para msg #4. Removida da fila.
[ACK] Confirmacao recebida de 'cons_B' para msg #4. Removida da fila.
[RETRY 1/5] Timeout! Retransmitindo msg #3 para 'cons_B'...
[DESCONEXAO] Cliente 'cons_A' (topico 'esportes') ficou offline. Mensagens serao retidas.
[RETRY 2/5] Timeout! Retransmitindo msg #3 para 'cons_B'...
[QUEUE] Msg #5 retida para 'cons_A' (offline).
[PUB] Msg #5 enviada para 'cons_B' (topico 'esportes').
[QUEUE] Msg #6 retida para 'cons_A' (offline).
[PUB] Msg #6 enviada para 'cons_B' (topico 'esportes').
[ACK] Confirmacao recebida de 'cons_B' para msg #5. Removida da fila.
[SUB] Cliente 'cons_A' RECONECTADO no topico 'esportes'.
[RECOVERY] Reenviando msg #5 pendente para 'cons_A'...
[RECOVERY] Reenviando msg #6 pendente para 'cons_A'...
[ACK] Confirmacao recebida de 'cons_A' para msg #5. Removida da fila.
[ACK] Confirmacao recebida de 'cons_A' para msg #6. Removida da fila.
[RETRY 3/5] Timeout! Retransmitindo msg #3 para 'cons_B'...
[RETRY 1/5] Timeout! Retransmitindo msg #6 para 'cons_B'...
[RETRY 4/5] Timeout! Retransmitindo msg #3 para 'cons_B'...
[RETRY 2/5] Timeout! Retransmitindo msg #6 para 'cons_B'...
[ACK] Confirmacao recebida de 'cons_B' para msg #6. Removida da fila.
[RETRY 5/5] Timeout! Retransmitindo msg #3 para 'cons_B'...
[FALHA] Desistindo da msg #3 para 'cons_B' apos 5 tentativas.
```

---

## 👥 Autores

Projeto desenvolvido para a disciplina de **Sistemas Distribuídos (FACOM32606 – UFU – 2026/2)**:

- Alan Thúlio Dias Costa
- Catiuscia da Conceição Deodato
- Julio Gonçalves Palharini
- Leandro Prado Martins
- Maitê Finzi de Sousa Buiatti
- Vitor Hugo Rocha Curcino