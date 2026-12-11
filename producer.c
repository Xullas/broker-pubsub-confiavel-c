#include "protocol.h"

int main(void) {
    // Faz o terminal exibir os textos na hora, sem esperar acumular na memória
    setvbuf(stdout, NULL, _IONBF, 0);

    // 1. Inicializa o sistema de rede (obrigatório no Windows)
    int net_status = init_network();
    if (net_status != 0) {
        printf("Erro ao inicializar rede.\n");
        return 1;
    }

    // 2. Cria o socket TCP (IPv4 + Fluxo contínuo)
    socket_t sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock == INVALID_SOCKET) {
        printf("Erro ao criar socket.\n");
        cleanup_network();
        return 1;
    }

    // 3. Preenche a ficha com o endereço IP e Porta do Broker
    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(SERVER_PORT);
    server_addr.sin_addr.s_addr = inet_addr(SERVER_IP);

    // 4. Tenta conectar ao Broker (separando a chamada da verificação)
    struct sockaddr *endereco_generico = (struct sockaddr *)&server_addr;
    int tamanho_endereco = sizeof(server_addr);
    int resultado_conexao = connect(sock, endereco_generico, tamanho_endereco);

    if (resultado_conexao == SOCKET_ERROR) {
        printf("Erro ao conectar no Broker (%s:%d). Ele ja esta rodando?\n", SERVER_IP, SERVER_PORT);
        CLOSE_SOCKET(sock);
        cleanup_network();
        return 1;
    }

    printf("=== PRODUTOR CONECTADO AO BROKER ===\n");
    printf("Comandos:\n");
    printf("  <topico> <mensagem>          -> Publica uma mensagem (ex: esportes Ola mundo)\n");
    printf("  /burst <topico> <quantidade> -> Dispara varias mensagens em sequencia\n");
    printf("  /sair                        -> Encerra o produtor\n\n");

    char input[BUFFER_SIZE];
    char out[BUFFER_SIZE];
    int next_msg_id = 1;

    // 5. Loop principal de leitura do teclado e envio
    while (1) {
        printf("PUB> ");

        // Lê uma linha digitada no teclado e guarda o resultado da leitura
        char *leitura_teclado = fgets(input, sizeof(input), stdin);
        if (leitura_teclado == NULL) {
            break; // Usuário encerrou a entrada (Ctrl+Z ou Ctrl+D)
        }

        // Remove o 'Enter' (\r ou \n) do final da string digitada
        size_t pos_enter = strcspn(input, "\r\n");
        input[pos_enter] = '\0';

        // Se o usuário só apertou Enter sem escrever nada, volta ao início do loop
        size_t tamanho_texto = strlen(input);
        if (tamanho_texto == 0) {
            continue;
        }

        // Verifica se o usuário pediu para sair
        int pediu_sair = (strcmp(input, "/sair") == 0);
        if (pediu_sair) {
            break;
        }

        // Verifica se o comando começa com "/burst " (7 caracteres)
        int eh_comando_burst = (strncmp(input, "/burst ", 7) == 0);
        if (eh_comando_burst) {
            char topic[MAX_TOPIC_LEN];
            int count = 0;

            // Pula os 7 primeiros caracteres ("/burst ") para ler o tópico e a quantidade
            char *argumentos_burst = input + 7;
            int itens_lidos = sscanf(argumentos_burst, "%63s %d", topic, &count);

            if (itens_lidos == 2 && count > 0) {
                for (int i = 1; i <= count; i++) {
                    // Monta a mensagem formatada no padrão: PUB <topico> <id> <texto>\n
                    snprintf(out, sizeof(out), "%s %s %d Mensagem_em_rajada_%d\n",
                             CMD_PUB, topic, next_msg_id, i);

                    int bytes_para_enviar = (int)strlen(out);
                    send(sock, out, bytes_para_enviar, 0);

                    printf("[ENVIADO] Topico='%s' | ID=#%d | Payload='Mensagem_em_rajada_%d'\n",
                           topic, next_msg_id, i);
                    next_msg_id++;
                }
            } else {
                printf("Uso correto: /burst <topico> <quantidade>\n");
            }
            continue;
        }

        // 6. Publicação normal: separa a 1ª palavra (tópico) do restante da frase (mensagem)
        char topic[MAX_TOPIC_LEN];
        char payload[MAX_PAYLOAD_LEN];
        int campos_extraidos = sscanf(input, "%63s %511[^\n]", topic, payload);

        if (campos_extraidos == 2) {
            // Monta o pacote completo com '\n' no final
            snprintf(out, sizeof(out), "%s %s %d %s\n", CMD_PUB, topic, next_msg_id, payload);

            int bytes_para_enviar = (int)strlen(out);
            int bytes_enviados = send(sock, out, bytes_para_enviar, 0);

            if (bytes_enviados <= 0) {
                printf("[ERRO] Conexao com o Broker perdida.\n");
                break;
            }

            printf("[ENVIADO] Topico='%s' | ID=#%d | Payload='%s'\n", topic, next_msg_id, payload);
            next_msg_id++;
        } else {
            printf("Formato invalido. Digite: <topico> <mensagem>\n");
        }
    }

    // 7. Encerra a conexão e limpa recursos
    CLOSE_SOCKET(sock);
    cleanup_network();
    return 0;
}