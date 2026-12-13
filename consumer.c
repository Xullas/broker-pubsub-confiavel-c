#include "protocol.h"

int main(void) {
    // Faz o terminal exibir os textos na hora, sem esperar acumular na memória
    setvbuf(stdout, NULL, _IONBF, 0);

    // 1. Inicializa a semente do gerador de números aleatórios usando o relógio atual
    time_t hora_atual = time(NULL);
    unsigned int semente = (unsigned int)hora_atual;
    srand(semente);

    // 2. Inicializa o sistema de rede (obrigatório no Windows)
    int net_status = init_network();
    if (net_status != 0) {
        printf("Erro ao inicializar rede.\n");
        return 1;
    }

    // 3. Lê as configurações deste consumidor pelo teclado
    char client_id[MAX_CLIENT_ID_LEN];
    char topic[MAX_TOPIC_LEN];
    int drop_rate = 0;

    printf("=== CONFIGURACAO DO CONSUMIDOR ===\n");
    printf("ID deste cliente (ex: cons_1): ");
    scanf("%63s", client_id);

    printf("Topico para assinar (ex: esportes): ");
    scanf("%63s", topic);

    printf("Probabilidade de perda de ACK em %% (0 = normal, 50 = instavel): ");
    scanf("%d", &drop_rate);

    // Garante que a taxa de falha fique entre 0% e 100%
    if (drop_rate < 0) {
        drop_rate = 0;
    }
    if (drop_rate > 100) {
        drop_rate = 100;
    }

    // 4. Cria o socket TCP (IPv4 + Fluxo contínuo)
    socket_t sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock == INVALID_SOCKET) {
        printf("Erro ao criar socket.\n");
        cleanup_network();
        return 1;
    }

    // 5. Preenche a ficha com o endereço IP e Porta do Broker
    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(SERVER_PORT);
    server_addr.sin_addr.s_addr = inet_addr(SERVER_IP);

    // 6. Tenta conectar ao Broker
    struct sockaddr *endereco_generico = (struct sockaddr *)&server_addr;
    int tamanho_endereco = sizeof(server_addr);
    int resultado_conexao = connect(sock, endereco_generico, tamanho_endereco);

    if (resultado_conexao == SOCKET_ERROR) {
        printf("Erro ao conectar no Broker (%s:%d).\n", SERVER_IP, SERVER_PORT);
        CLOSE_SOCKET(sock);
        cleanup_network();
        return 1;
    }

    // 7. Envia o comando de inscrição (SUB <client_id> <topico>\n) ao Broker
    char sub_cmd[BUFFER_SIZE];
    snprintf(sub_cmd, sizeof(sub_cmd), "%s %s %s\n", CMD_SUB, client_id, topic);

    int bytes_sub = (int)strlen(sub_cmd);
    send(sock, sub_cmd, bytes_sub, 0);

    printf("\n[CONECTADO] Cliente '%s' inscrito em '%s' (Perda simulada: %d%%).\n",
           client_id, topic, drop_rate);
    printf("Aguardando mensagens...\n\n");

    char buffer[BUFFER_SIZE];
    int processed_ids[MAX_PROCESSED_HISTORY];
    int processed_count = 0;
    int processed_next_idx = 0;

    // 8. Loop principal de escuta das mensagens enviadas pelo Broker
    while (1) {
        // Pausa aguardando uma linha completa terminada em '\n'
        int n = recv_line(sock, buffer, sizeof(buffer));
        if (n <= 0) {
            printf("\n[DESCONECTADO] Conexao com o Broker encerrada.\n");
            break;
        }

        // Verifica se a linha recebida começa com o comando "MSG "
        int eh_mensagem = (strncmp(buffer, "MSG ", 4) == 0);
        if (eh_mensagem) {
            char msg_topic[MAX_TOPIC_LEN];
            char payload[MAX_PAYLOAD_LEN];
            int msg_id = 0;

            // Pula o prefixo "MSG " (4 caracteres) e extrai tópico, ID e texto da mensagem
            char *dados_mensagem = buffer + 4;
            int campos_lidos = sscanf(dados_mensagem, "%63s %d %511[^\n]", msg_topic, &msg_id, payload);

            if (campos_lidos == 3) {
                // Verifica se já processamos essa mesma mensagem antes (retransmissão por perda de ACK)
                int ja_processada = 0;
                for (int i = 0; i < processed_count; i++) {
                    if (processed_ids[i] == msg_id) {
                        ja_processada = 1;
                        break;
                    }
                }

                if (ja_processada) {
                    printf("[DUPLICADA] Msg #%d recebida novamente (retransmissao do Broker).\n", msg_id);
                } else {
                    printf("[RECEBIDA] Topico='%s' | ID=#%d | Conteudo: %s\n",
                           msg_topic, msg_id, payload);

                    // Registra o ID como processado imediatamente para garantir idempotência
                    processed_ids[processed_next_idx] = msg_id;
                    // Garante um buffer circular com o operador de módulo
                    processed_next_idx = (processed_next_idx + 1) % MAX_PROCESSED_HISTORY;
                    if (processed_count < MAX_PROCESSED_HISTORY) {
                        processed_count++;
                    }
                }

                // Sorteia um número entre 0 e 99 para simular falha de rede no envio do ACK
                int numero_sorteado = rand();
                int roll = numero_sorteado % 100;

                if (roll < drop_rate) {
                    // Simula perda: não envia o ACK, forçando o Broker a retransmitir após o timeout
                    printf("   -> [FALHA SIMULADA] ACK da msg #%d perdido! Broker tera que retransmitir...\n", msg_id);
                } else {
                    // Envia a confirmação (ACK) ao Broker
                    char ack_cmd[BUFFER_SIZE];
                    snprintf(ack_cmd, sizeof(ack_cmd), "%s %s %d\n", CMD_ACK, client_id, msg_id);

                    int bytes_ack = (int)strlen(ack_cmd);
                    send(sock, ack_cmd, bytes_ack, 0);

                    printf("   -> [ACK ENVIADO] Confirmado msg #%d ao Broker.\n", msg_id);
                }
            }
        }
    }

    // 9. Encerra a conexão e limpa recursos
    CLOSE_SOCKET(sock);
    cleanup_network();
    return 0;
}