#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <pthread.h>

// Compatibilidade de Sockets: Windows vs Linux
#ifdef _WIN32
    #include <winsock2.h>
    #include <ws2tcpip.h>
    typedef SOCKET socket_t;
    #define CLOSE_SOCKET(s) closesocket(s)
    #define SLEEP_SEC(s) Sleep((s) * 1000)
#else
    #include <unistd.h>
    #include <arpa/inet.h>
    #include <sys/socket.h>
    #include <errno.h>
    typedef int socket_t;
    #define INVALID_SOCKET -1
    #define SOCKET_ERROR -1
    #define CLOSE_SOCKET(s) close(s)
    #define SLEEP_SEC(s) sleep(s)
#endif

// 1. Configurações de Rede e Confiabilidade
#define SERVER_IP "127.0.0.1"     // IP local (localhost) do Broker
#define SERVER_PORT 8080          // Porta TCP onde o Broker escuta conexões

#define BUFFER_SIZE 1024          // Tamanho máximo de uma linha do protocolo
#define MAX_TOPIC_LEN 64          // Tamanho máximo do nome do tópico
#define MAX_CLIENT_ID_LEN 64      // Tamanho máximo do ID do consumidor
#define MAX_PAYLOAD_LEN 512       // Tamanho máximo do texto da mensagem
#define MAX_PROCESSED_HISTORY 256 // Tamanho máximo do histórico circular de IDs já processados

#define ACK_TIMEOUT_SEC 3         // Tempo (em segundos) sem ACK antes de retransmitir
#define MAX_RETRIES 5             // Limite máximo de tentativas de reenvio
#define MAX_SUBSCRIBERS 50        // Máximo de inscrições simultâneas no Broker
#define MAX_PENDING_MSGS 200      // Máximo de mensagens aguardando ACK na fila

// 2. Comandos do Protocolo (Terminados em \n)
#define CMD_SUB "SUB"             // Consumidor -> Broker: inscrição em tópico
#define CMD_PUB "PUB"             // Produtor -> Broker: publicação de mensagem
#define CMD_MSG "MSG"             // Broker -> Consumidor: entrega de mensagem
#define CMD_ACK "ACK"             // Consumidor -> Broker: confirmação de recebimento

// 3. Inicialização e Limpeza de Rede

// Inicializa a API de rede no Windows (Winsock); no Linux apenas retorna 0
static inline int init_network(void) {
#ifdef _WIN32
    WSADATA wsa;
    return WSAStartup(MAKEWORD(2, 2), &wsa);
#else
    return 0;
#endif
}

// Libera os recursos de rede no Windows ao encerrar o programa
static inline void cleanup_network(void) {
#ifdef _WIN32
    WSACleanup();
#endif
}

// 4. Leitura Segura de Linha (TCP)

// Lê 1 byte por vez do socket até encontrar '\n', evitando mensagens coladas no fluxo TCP
static inline int recv_line(socket_t sock_fd, char *buffer, size_t max_len) {
    size_t total_read = 0;
    char ch;

    while (total_read < max_len - 1) {
        // Puxa 1 caractere da fila de entrada do socket
        int n = recv(sock_fd, &ch, 1, 0);
        if (n <= 0) {
            return n; // 0 = desconexão limpa, < 0 = erro de rede
        }

        // Fim da mensagem encontrado
        if (ch == '\n') {
            break;
        }

        // Ignora '\r' (padrão Windows) e guarda apenas caracteres úteis no buffer
        if (ch != '\r') {
            buffer[total_read] = ch;
            total_read++;
        }
    }

    // Finaliza a string em C com o marcador nulo
    buffer[total_read] = '\0';
    return (int)total_read;
}

#endif // PROTOCOL_H