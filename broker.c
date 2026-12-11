#include "protocol.h"

// Estrutura que representa a ficha cadastral de um assinante no Broker
typedef struct {
    int active;                        // 1 = ficha ocupada; 0 = vaga livre no vetor
    char client_id[MAX_CLIENT_ID_LEN]; // Identificador único do consumidor (ex: "cons_1")
    char topic[MAX_TOPIC_LEN];         // Tópico assinado (ex: "esportes")
    socket_t sock;                     // Socket atual da conexão com este cliente
    int online;                        // 1 = conectado; 0 = desconectado aguardando retorno
} Subscriber;

// Estrutura que representa uma mensagem em trânsito aguardando confirmação (ACK)
typedef struct {
    int active;                        // 1 = aguardando ACK; 0 = confirmada ou vaga livre
    char client_id[MAX_CLIENT_ID_LEN]; // Destinatário específico desta cópia da mensagem
    char topic[MAX_TOPIC_LEN];         // Tópico da mensagem
    int msg_id;                        // Identificador numérico sequencial da mensagem
    char payload[MAX_PAYLOAD_LEN];     // Conteúdo textual da mensagem
    time_t last_sent;                  // Horário (em segundos) do último envio realizado
    int retries;                       // Contador de tentativas de retransmissão já feitas
} PendingMessage;

// Vetores globais compartilhados entre as threads (iniciados automaticamente com zeros)
Subscriber subscribers[MAX_SUBSCRIBERS];
PendingMessage pending_msgs[MAX_PENDING_MSGS];

// Cadeado (Mutex) que impede duas threads de alterarem os vetores acima ao mesmo tempo
pthread_mutex_t broker_mutex = PTHREAD_MUTEX_INITIALIZER;

// Formata e envia uma mensagem (MSG <topico> <id> <texto>\n) para um socket específico
void send_msg_to_socket(socket_t sock, const char *topic, int msg_id, const char *payload) {
    char out[BUFFER_SIZE];
    snprintf(out, sizeof(out), "%s %s %d %s\n", CMD_MSG, topic, msg_id, payload);

    int bytes_para_enviar = (int)strlen(out);
    send(sock, out, bytes_para_enviar, 0);
}

// Busca o socket ativo de um cliente online (deve ser chamada com o mutex já trancado)
socket_t get_online_subscriber_socket(const char *client_id, const char *topic) {
    for (int i = 0; i < MAX_SUBSCRIBERS; i++) {
        int esta_ativo = (subscribers[i].active == 1);
        int esta_online = (subscribers[i].online == 1);
        int mesmo_cliente = (strcmp(subscribers[i].client_id, client_id) == 0);
        int mesmo_topico = (strcmp(subscribers[i].topic, topic) == 0);

        if (esta_ativo && esta_online && mesmo_cliente && mesmo_topico) {
            return subscribers[i].sock;
        }
    }
    return INVALID_SOCKET;
}

// Registra um novo assinante ou reconecta um cliente antigo e reenvia mensagens retidas
void register_subscriber(const char *client_id, const char *topic, socket_t sock) {
    pthread_mutex_lock(&broker_mutex);

    int slot = -1;

    // 1. Procura se este cliente já tinha cadastro antigo ou encontra uma vaga livre
    for (int i = 0; i < MAX_SUBSCRIBERS; i++) {
        int esta_ativo = (subscribers[i].active == 1);
        int mesmo_cliente = (strcmp(subscribers[i].client_id, client_id) == 0);
        int mesmo_topico = (strcmp(subscribers[i].topic, topic) == 0);

        if (esta_ativo && mesmo_cliente && mesmo_topico) {
            slot = i; // Reaproveita o cadastro existente (reconexão)
            break;
        }

        if (!esta_ativo && slot == -1) {
            slot = i; // Guarda a primeira vaga livre encontrada
        }
    }

    // 2. Salva os dados da inscrição e verifica se havia mensagens acumuladas offline
    if (slot != -1) {
        int was_offline = (subscribers[slot].active == 1 && subscribers[slot].online == 0);

        subscribers[slot].active = 1;

        strncpy(subscribers[slot].client_id, client_id, MAX_CLIENT_ID_LEN - 1);
        subscribers[slot].client_id[MAX_CLIENT_ID_LEN - 1] = '\0';

        strncpy(subscribers[slot].topic, topic, MAX_TOPIC_LEN - 1);
        subscribers[slot].topic[MAX_TOPIC_LEN - 1] = '\0';

        subscribers[slot].sock = sock;
        subscribers[slot].online = 1;

        if (was_offline) {
            printf("[SUB] Cliente '%s' RECONECTADO no topico '%s'.\n", client_id, topic);
        } else {
            printf("[SUB] Cliente '%s' inscrito no topico '%s'.\n", client_id, topic);
        }

        // Varre a fila de pendentes e entrega tudo o que ficou retido enquanto estava offline
        for (int j = 0; j < MAX_PENDING_MSGS; j++) {
            int msg_ativa = (pending_msgs[j].active == 1);
            int para_este_cliente = (strcmp(pending_msgs[j].client_id, client_id) == 0);
            int deste_topico = (strcmp(pending_msgs[j].topic, topic) == 0);

            if (msg_ativa && para_este_cliente && deste_topico) {
                printf("[RECOVERY] Reenviando msg #%d pendente para '%s'...\n",
                       pending_msgs[j].msg_id, client_id);

                send_msg_to_socket(sock, topic, pending_msgs[j].msg_id, pending_msgs[j].payload);
                pending_msgs[j].last_sent = time(NULL);
            }
        }
    } else {
        printf("[ERRO] Limite de assinantes atingido.\n");
    }

    pthread_mutex_unlock(&broker_mutex);
}

// Marca o assinante como offline quando o socket cai, mantendo a ficha para reter mensagens
void mark_subscriber_offline(socket_t sock) {
    pthread_mutex_lock(&broker_mutex);

    for (int i = 0; i < MAX_SUBSCRIBERS; i++) {
        int esta_ativo = (subscribers[i].active == 1);
        int mesmo_socket = (subscribers[i].sock == sock);
        int estava_online = (subscribers[i].online == 1);

        if (esta_ativo && mesmo_socket && estava_online) {
            subscribers[i].online = 0;
            subscribers[i].sock = INVALID_SOCKET;

            printf("[DESCONEXAO] Cliente '%s' (topico '%s') ficou offline. Mensagens serao retidas.\n",
                   subscribers[i].client_id, subscribers[i].topic);
        }
    }

    pthread_mutex_unlock(&broker_mutex);
}

// Replica a mensagem publicada para todos os assinantes do tópico e enfileira para ACK
void publish_message(const char *topic, int msg_id, const char *payload) {
    pthread_mutex_lock(&broker_mutex);

    int matched = 0;

    for (int i = 0; i < MAX_SUBSCRIBERS; i++) {
        int esta_ativo = (subscribers[i].active == 1);
        int mesmo_topico = (strcmp(subscribers[i].topic, topic) == 0);

        if (esta_ativo && mesmo_topico) {
            matched++;

            // Procura a primeira posição livre na fila de mensagens pendentes
            int p_slot = -1;
            for (int j = 0; j < MAX_PENDING_MSGS; j++) {
                if (pending_msgs[j].active == 0) {
                    p_slot = j;
                    break;
                }
            }

            // Registra a mensagem como pendente de confirmação para este assinante
            if (p_slot != -1) {
                pending_msgs[p_slot].active = 1;

                strncpy(pending_msgs[p_slot].client_id, subscribers[i].client_id, MAX_CLIENT_ID_LEN - 1);
                pending_msgs[p_slot].client_id[MAX_CLIENT_ID_LEN - 1] = '\0';

                strncpy(pending_msgs[p_slot].topic, topic, MAX_TOPIC_LEN - 1);
                pending_msgs[p_slot].topic[MAX_TOPIC_LEN - 1] = '\0';

                pending_msgs[p_slot].msg_id = msg_id;

                strncpy(pending_msgs[p_slot].payload, payload, MAX_PAYLOAD_LEN - 1);
                pending_msgs[p_slot].payload[MAX_PAYLOAD_LEN - 1] = '\0';

                pending_msgs[p_slot].last_sent = time(NULL);
                pending_msgs[p_slot].retries = 0;

                // Envia imediatamente se estiver online, ou deixa retida na fila se estiver offline
                if (subscribers[i].online == 1) {
                    send_msg_to_socket(subscribers[i].sock, topic, msg_id, payload);
                    printf("[PUB] Msg #%d enviada para '%s' (topico '%s').\n",
                           msg_id, subscribers[i].client_id, topic);
                } else {
                    printf("[QUEUE] Msg #%d retida para '%s' (offline).\n",
                           msg_id, subscribers[i].client_id);
                }
            } else {
                printf("[ERRO] Fila de mensagens pendentes cheia! Msg #%d descartada para '%s'.\n",
                       msg_id, subscribers[i].client_id);
            }
        }
    }

    if (matched == 0) {
        printf("[PUB] Msg #%d no topico '%s' ignorada (nenhum assinante registrado).\n", msg_id, topic);
    }

    pthread_mutex_unlock(&broker_mutex);
}

// Remove a mensagem da fila de pendentes quando o consumidor envia o ACK correspondente
void process_ack(const char *client_id, int msg_id) {
    pthread_mutex_lock(&broker_mutex);

    for (int i = 0; i < MAX_PENDING_MSGS; i++) {
        int msg_ativa = (pending_msgs[i].active == 1);
        int mesmo_id = (pending_msgs[i].msg_id == msg_id);
        int mesmo_cliente = (strcmp(pending_msgs[i].client_id, client_id) == 0);

        if (msg_ativa && mesmo_id && mesmo_cliente) {
            pending_msgs[i].active = 0;
            printf("[ACK] Confirmacao recebida de '%s' para msg #%d. Removida da fila.\n",
                   client_id, msg_id);
            break;
        }
    }

    pthread_mutex_unlock(&broker_mutex);
}

// Thread monitora: verifica a cada 1 segundo se alguma mensagem estourou o tempo sem ACK
void *retransmission_monitor(void *arg) {
    (void)arg; // Evita aviso de parâmetro não utilizado

    while (1) {
        SLEEP_SEC(1);
        time_t now = time(NULL);

        pthread_mutex_lock(&broker_mutex);

        for (int i = 0; i < MAX_PENDING_MSGS; i++) {
            if (pending_msgs[i].active == 0) {
                continue;
            }

            // Calcula quantos segundos se passaram desde o último envio
            double segundos_passados = difftime(now, pending_msgs[i].last_sent);

            if (segundos_passados >= ACK_TIMEOUT_SEC) {
                socket_t sock = get_online_subscriber_socket(pending_msgs[i].client_id, pending_msgs[i].topic);

                // Só retransmite se o cliente estiver online; se estiver offline, aguarda reconexão
                if (sock != INVALID_SOCKET) {
                    if (pending_msgs[i].retries >= MAX_RETRIES) {
                        printf("[FALHA] Desistindo da msg #%d para '%s' apos %d tentativas.\n",
                               pending_msgs[i].msg_id, pending_msgs[i].client_id, MAX_RETRIES);
                        pending_msgs[i].active = 0;
                    } else {
                        pending_msgs[i].retries++;
                        pending_msgs[i].last_sent = now;

                        printf("[RETRY %d/%d] Timeout! Retransmitindo msg #%d para '%s'...\n",
                               pending_msgs[i].retries, MAX_RETRIES,
                               pending_msgs[i].msg_id, pending_msgs[i].client_id);

                        send_msg_to_socket(sock, pending_msgs[i].topic,
                                           pending_msgs[i].msg_id, pending_msgs[i].payload);
                    }
                }
            }
        }

        pthread_mutex_unlock(&broker_mutex);
    }

    return NULL;
}

// Thread dedicada a atender cada cliente conectado individualmente
void *client_handler(void *arg) {
    // Recupera o socket passado pelo main() e libera a memória alocada dinamicamente
    socket_t *ponteiro_socket = (socket_t *)arg;
    socket_t client_sock = *ponteiro_socket;
    free(arg);

    char buffer[BUFFER_SIZE];

    while (1) {
        // Aguarda uma linha completa terminada em '\n'
        int n = recv_line(client_sock, buffer, sizeof(buffer));
        if (n <= 0) {
            mark_subscriber_offline(client_sock);
            CLOSE_SOCKET(client_sock);
            break;
        }

        // Identifica qual comando do protocolo chegou
        int eh_sub = (strncmp(buffer, "SUB ", 4) == 0);
        int eh_pub = (strncmp(buffer, "PUB ", 4) == 0);
        int eh_ack = (strncmp(buffer, "ACK ", 4) == 0);

        if (eh_sub) {
            char client_id[MAX_CLIENT_ID_LEN];
            char topic[MAX_TOPIC_LEN];

            char *argumentos = buffer + 4;
            int campos_lidos = sscanf(argumentos, "%63s %63s", client_id, topic);

            if (campos_lidos == 2) {
                register_subscriber(client_id, topic, client_sock);
            }
        } else if (eh_pub) {
            char topic[MAX_TOPIC_LEN];
            char payload[MAX_PAYLOAD_LEN];
            int msg_id = 0;

            char *argumentos = buffer + 4;
            int campos_lidos = sscanf(argumentos, "%63s %d %511[^\n]", topic, &msg_id, payload);

            if (campos_lidos == 3) {
                publish_message(topic, msg_id, payload);
            }
        } else if (eh_ack) {
            char client_id[MAX_CLIENT_ID_LEN];
            int msg_id = 0;

            char *argumentos = buffer + 4;
            int campos_lidos = sscanf(argumentos, "%63s %d", client_id, &msg_id);

            if (campos_lidos == 2) {
                process_ack(client_id, msg_id);
            }
        }
    }

    return NULL;
}

int main(void) {
    // Faz o terminal exibir os textos na hora, sem esperar acumular na memória
    setvbuf(stdout, NULL, _IONBF, 0);

    // 1. Inicializa o sistema de rede (obrigatório no Windows)
    int net_status = init_network();
    if (net_status != 0) {
        printf("Erro ao inicializar rede.\n");
        return 1;
    }

    // 2. Cria o socket principal do servidor TCP
    socket_t server_sock = socket(AF_INET, SOCK_STREAM, 0);
    if (server_sock == INVALID_SOCKET) {
        printf("Erro ao criar socket servidor.\n");
        cleanup_network();
        return 1;
    }

    // Permite reutilizar a porta imediatamente caso o servidor seja reiniciado
    int opt = 1;
    const char *ponteiro_opcao = (const char *)&opt;
    int tamanho_opcao = sizeof(opt);
    setsockopt(server_sock, SOL_SOCKET, SO_REUSEADDR, ponteiro_opcao, tamanho_opcao);

    // 3. Configura o endereço IP e a Porta onde o Broker vai escutar
    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(SERVER_PORT);

    // 4. Reserva a porta no sistema operacional (bind)
    struct sockaddr *endereco_generico = (struct sockaddr *)&server_addr;
    int tamanho_endereco = sizeof(server_addr);
    int resultado_bind = bind(server_sock, endereco_generico, tamanho_endereco);

    if (resultado_bind == SOCKET_ERROR) {
        printf("Erro no bind da porta %d.\n", SERVER_PORT);
        CLOSE_SOCKET(server_sock);
        cleanup_network();
        return 1;
    }

    // 5. Coloca o socket em modo de escuta aguardando conexões (listen)
    int resultado_listen = listen(server_sock, 10);
    if (resultado_listen == SOCKET_ERROR) {
        printf("Erro no listen.\n");
        CLOSE_SOCKET(server_sock);
        cleanup_network();
        return 1;
    }

    printf("=== BROKER INICIADO NA PORTA %d ===\n", SERVER_PORT);

    // 6. Inicia a thread monitora de timeouts e retransmissões
    pthread_t monitor_tid;
    pthread_create(&monitor_tid, NULL, retransmission_monitor, NULL);
    pthread_detach(monitor_tid);

    // 7. Loop principal aceitando conexões simultâneas de produtores e consumidores
    while (1) {
        struct sockaddr_in client_addr;
        socklen_t addr_len = sizeof(client_addr);

        // Aloca espaço isolado na memória para passar o socket sem condição de corrida
        socket_t *client_sock = malloc(sizeof(socket_t));

        struct sockaddr *endereco_cliente = (struct sockaddr *)&client_addr;
        *client_sock = accept(server_sock, endereco_cliente, &addr_len);

        if (*client_sock == INVALID_SOCKET) {
            free(client_sock);
            continue;
        }

        // Cria uma thread exclusiva para conversar com o cliente recém-conectado
        pthread_t tid;
        pthread_create(&tid, NULL, client_handler, client_sock);
        pthread_detach(tid);
    }

    // 8. Encerra o servidor e limpa recursos
    CLOSE_SOCKET(server_sock);
    cleanup_network();
    return 0;
}