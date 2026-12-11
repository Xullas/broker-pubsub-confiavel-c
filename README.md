# Broker de Mensagens Distribuído (Publish/Subscribe) em C



Implementação de um *Message Broker* baseado no paradigma **Publish/Subscribe** utilizando sockets TCP (`Winsock2`/`POSIX`) e programação concorrente com múltiplas *threads* (`pthreads`). O projeto foi desenvolvido como trabalho final da disciplina de **Sistemas Distribuídos**, com foco em entrega confiável, tolerância a falhas de rede e recuperação de estado (*recovery*).



---



## 📋 Visão Geral e Funcionalidades



O sistema desacopla produtores e consumidores por meio de um nó central (**Broker**) operando sobre TCP na porta `8080`. As principais garantias arquiteturais implementadas são:



* **Roteamento Seletivo por Tópicos:** Mensagens publicadas em tópicos sem assinantes ativos ou históricos são descartadas de forma controlada, evitando sobrecarga desnecessária.

* **Entrega Múltipla (*Fan-out*):** Uma mesma publicação é replicada simultaneamente para todos os consumidores inscritos no tópico correspondente.

* **Entrega Confiável via ACK e Timeout:** O Broker mantém um controle de estado por mensagem enviada e aguarda a confirmação (`ACK`) de cada destinatário. Caso o tempo limite expire, executa até **5 tentativas de retransmissão** (`[RETRY 1/5]` a `[RETRY 5/5]`).

* **Deduplicação no Consumidor:** Cada cliente rastreia os identificadores (`ID`) das mensagens já processadas, descartando duplicatas geradas por retransmissões tardias sem reprocessar o *payload*, mas reenviando o `ACK` para destravar a fila do Broker.

* **Persistência em Memória e *Recovery*:** Quando um assinante sofre desconexão abrupta, o Broker retém suas mensagens pendentes em uma fila dedicada (`[QUEUE]`) e realiza o reenvio automático (`[RECOVERY]`) assim que o cliente se reconecta utilizando o mesmo identificador (`client_id`).



---



## 📂 Estrutura do Repositório



```text
trabalhoFinalSD/

├── broker.c              # Servidor central: gerencia conexões, tópicos, ACKs e filas offline

├── producer.c            # Cliente publicador: envia mensagens avulsas ou em rajada (/burst)

├── consumer.c            # Cliente assinante: recebe mensagens, simula perda de ACK e deduplica

├── protocol.h            # Definições do protocolo de aplicação e abstração de rede (Win/POSIX)

├── CMakeLists.txt        # Configuração de build multiplataforma (com linkagem estática no Windows)

└── examples/

    └── run_demo.bat      # Script automatizado de validação (abre os 4 nós em sequência no Windows)
```



---



## 🛠️ Pré-requisitos e Instalação (Windows)



O Windows não possui compilador C ou gerenciador de build instalados nativamente. Para compilar e executar o projeto em uma máquina limpa, instale o **CMake** e o **MinGW-w64 (GCC)** via terminal (`PowerShell` ou `Prompt de Comando`) utilizando o gerenciador de pacotes oficial do Windows (`winget`):



```powershell
winget install -e --id Kitware.CMake

winget install -e --id BrechtSanders.WinLibs.POSIX.UCRT
```



> **Importante:** Após a conclusão das instalações, **feche e abra novamente o terminal** para que as variáveis de ambiente (`PATH`) sejam atualizadas com os caminhos do `cmake` e do `gcc`.



Para validar se as ferramentas estão prontas:



```powershell
cmake --version

gcc --version
```



---



## ⚙️ Como Compilar o Projeto



1. **Clone o repositório e acesse a pasta do projeto:**



   ```powershell
   git clone https://github.com/Xullas/broker-pubsub-confiavel-c.git

   cd broker-pubsub-confiavel-c
   ```



2. **Gere os arquivos de build com o CMake (forçando o gerador MinGW):**



   ```powershell
   cmake -B build -G "MinGW Makefiles"
   ```



*(Nota: Caso esteja utilizando o **CLion**, basta clicar em **Build > Build Project** no menu superior — ou usar o atalho `Ctrl + F9` — que a IDE gera automaticamente os executáveis na pasta `cmake-build-debug\`).*



3. **Compile os executáveis (`broker.exe`, `producer.exe` e `consumer.exe`):**



   ```powershell
   cmake --build build
   ```



Ao final do processo, os três executáveis estarão disponíveis dentro do diretório `build\`.



---



## 🚀 Executando a Demonstração Automatizada



Para validar todos os requisitos do sistema de forma determinística, execute o script `run_demo.bat` a partir da raiz do projeto:



```powershell
.\examples\run_demo.bat
```



### O que o script executa passo a passo:



1. **`1_BROKER`:** Inicia o servidor central na porta `8080`.

2. **`2_CONS_A` (Cliente Estável — 0% de perda):** Conecta-se ao tópico `esportes`, recebe as mensagens iniciais, sofre uma **queda abrupta simulada** (via encerramento do seu PID) e reconecta após 6 segundos na mesma janela para validar o *Recovery*.

3. **`3_CONS_B` (Cliente Instável — 50% de perda de ACK):** Conecta-se ao mesmo tópico `esportes` descartando aleatoriamente metade das confirmações, forçando o Broker a disparar timeouts e retransmissões.

4. **`4_PRODUCER` (Publicador Único):**

    * Envia a mensagem `#1` no tópico `noticias` (ignorada pelo Broker por falta de assinantes).

    * Dispara uma rajada (`/burst esportes 3`) gerando as mensagens `#2`, `#3` e `#4` (*fan-out* para `cons_A` e `cons_B`).

    * Aguarda a queda do `cons_A` e publica as mensagens `#5` e `#6` em `esportes`, que ficam retidas na fila offline do `cons_A` e são entregues automaticamente assim que ele reconecta.



Ao término da execução (~30 segundos), os processos são encerrados para liberar a porta `8080`, mas as **4 janelas permanecem abertas** na tela para inspeção detalhada dos logs.



---



## 💻 Execução Manual (Opcional)



Caso deseje testar cenários personalizados manualmente, abra terminais distintos na raiz do projeto e execute:



* **Terminal 1 — Broker:**

  ```powershell
  .\build\broker.exe
  ```



* **Terminal 2 — Consumidor:**

  ```powershell
  .\build\consumer.exe

  # Informe interativamente: ID do cliente, Tópico e Taxa de perda de ACK (0 a 100)
  ```



* **Terminal 3 — Produtor:**

  ```powershell
  .\build\producer.exe

  # Comandos disponíveis no prompt PUB>:

  #   <topico> <mensagem>          -> Publica uma mensagem avulsa

  #   /burst <topico> <quantidade> -> Envia N mensagens sequenciais

  #   /sair                        -> Encerra a conexão
  ```



---



## 📡 Especificação do Protocolo de Aplicação



A comunicação sobre TCP utiliza mensagens textuais delimitadas por quebra de linha (`\n`):



| Direção | Comando / Formato | Descrição |
| :--- | :--- | :--- |
| `Client -> Broker` | `SUB <client_id> <topico>` | Registra ou reconecta um consumidor em um tópico e dispara o envio de mensagens pendentes. |
| `Client -> Broker` | `PUB <msg_id> <topico> <payload>` | Publica uma nova mensagem no tópico especificado. |
| `Broker -> Client` | `MSG <msg_id> <topico> <payload>` | Encaminha a mensagem publicada ao consumidor inscrito. |
| `Client -> Broker` | `ACK <client_id> <msg_id>` | Confirma o recebimento da mensagem para remoção da fila de retransmissão. |