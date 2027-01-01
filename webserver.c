#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

// other file includes
#include "data.h"
#include "http.h"
#include "util.h"

#define BACKLOG 10
#define MAX_RESOURCE_AMOUNT 100
#define SERVER_SOCKET_AMOUNT 3
#define REPLY_CAPACITY (HTTP_MAX_SIZE + 256) // Payload/URI + Header

// cmake --build build
// PRED_ID=49152 PRED_IP=127.0.0.1 PRED_PORT=2002 SUCC_ID=49152 SUCC_IP=127.0.0.1 SUCC_PORT=2002 ./build/webserver 127.0.0.1 2001 16384
// curl -i localhost:2001/hashhash

struct tuple resources[MAX_RESOURCE_AMOUNT] = {
    {"/static/foo", "Foo", sizeof "Foo" - 1},
    {"/static/bar", "Bar", sizeof "Bar" - 1},
    {"/static/baz", "Baz", sizeof "Baz" - 1}
};

// * DHT-Nachbarschaft ----------------------------------
struct dht_node {
    uint16_t self_id;
    bool has_neighbors; // false: Node laeuft allein
    uint16_t pred_id;
    uint16_t succ_id;
    const char *succ_ip;
    const char *succ_port;
};

static struct dht_node node = {0};

// Liegt key_id im zyklischen Intervall (pred_id, curr_id] ?
static bool is_responsible(uint16_t pred_id, uint16_t curr_id, uint16_t key_id) {
    if (pred_id == curr_id) {
        return true; // eine Node deckt den ganzen Ring ab
    }
    // Casts sind noetig: uint16_t wird beim Rechnen zu int befoerdert
    uint16_t dist_key = (uint16_t)(key_id - pred_id);
    uint16_t dist_curr = (uint16_t)(curr_id - pred_id);
    return dist_key > 0 && dist_key <= dist_curr;
}

void send_reply(int connection_file_descriptor, struct request *request) {

    // Create a buffer to hold the HTTP reply
    char buffer[REPLY_CAPACITY];
    char *reply = buffer;
    size_t offset = 0;

    fprintf(stderr, "Handling %s request for %s (%zu byte payload)\n",
            request->method, request->uri, (size_t)request->payload_length);

    // Hash bei jeder Anfrage berechnen
    uint16_t uri_hash = pseudo_hash(request->uri, strlen(request->uri));
    bool responsible = !node.has_neighbors ||
                       is_responsible(node.pred_id, node.self_id, uri_hash);

    if (!responsible) {
        // TODO (1.3): nur weiterleiten, wenn der Nachfolger zustaendig ist,
        // sonst Lookup senden und mit 503 antworten
        offset = snprintf(buffer, sizeof(buffer),
                          "HTTP/1.1 303 See Other\r\n"
                          "Location: http://%s:%s%s\r\n"
                          "Content-Length: 0\r\n\r\n",
                          node.succ_ip, node.succ_port, request->uri);
    } else if (strcmp(request->method, "GET") == 0) {
        // Find the resource with the given URI in the 'resources' array.
        size_t resource_length;
        const char *resource =
            get(request->uri, resources, MAX_RESOURCE_AMOUNT, &resource_length);

        if (resource) {
            size_t payload_offset =
                sprintf(reply, "HTTP/1.1 200 OK\r\nContent-Length: %zu\r\n\r\n",
                        resource_length);
            memcpy(reply + payload_offset, resource, resource_length);
            offset = payload_offset + resource_length;
        } else {
            reply = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
            offset = strlen(reply);
        }
    } else if (strcmp(request->method, "PUT") == 0) {
        // Try to set the requested resource with the given payload
        if (set(request->uri, request->payload, request->payload_length,
                resources, MAX_RESOURCE_AMOUNT)) {
            reply = "HTTP/1.1 204 No Content\r\n\r\n";
        } else {
            reply = "HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n";
        }
        offset = strlen(reply);
    } else if (strcmp(request->method, "DELETE") == 0) {
        // Try to delete the requested resource
        if (delete (request->uri, resources, MAX_RESOURCE_AMOUNT)) {
            reply = "HTTP/1.1 204 No Content\r\n\r\n";
        } else {
            reply = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
        }
        offset = strlen(reply);
    } else {
        reply = "HTTP/1.1 501 Method Not Supported\r\nContent-Length: 0\r\n\r\n";
        offset = strlen(reply);
    }

    // Send the reply back to the client
    if (send(connection_file_descriptor, reply, offset, 0) == -1) {
        perror("SENDCONNECTION"); // Schliessen uebernimmt spaeter recv()
    }
}

/**
 * Processes an incoming packet from the client.
 *
 * @return Number of bytes processed, 0 if the packet is incomplete, -1 if the
 * connection has to be closed (closing is done by the caller).
 */
ssize_t process_packet(int conn, char *buffer, size_t n) {
    struct request request = {
        .method = NULL, .uri = NULL, .payload = NULL, .payload_length = -1};
    ssize_t bytes_processed = parse_request(buffer, n, &request);

    if (bytes_processed > 0) {
        send_reply(conn, &request);

        // "Connection: close" -> Verbindung beenden
        const string connection_header = get_header(&request, "Connection");
        if (connection_header && strcmp(connection_header, "close") == 0) {
            return -1;
        }
    } else if (bytes_processed == -1) {
        const string bad_request =
            "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n";
        send(conn, bad_request, strlen(bad_request), 0);
        printf("Received malformed request, terminating connection.\n");
        return -1;
    }

    return bytes_processed;
}

static void connection_setup(struct connection_state *state, int sock) {
    state->sock = sock;
    state->end = state->buffer;
    memset(state->buffer, 0, HTTP_MAX_SIZE);
}

char *buffer_discard(char *buffer, size_t discard, size_t keep) {
    memmove(buffer, buffer + discard, keep);
    memset(buffer + keep, 0, discard); // invalidate buffer
    return buffer + keep;
}

// Rueckgabe: 1 = Verbindung bleibt offen, 0 = Verbindung wurde geschlossen
int handle_connection(struct connection_state *state) {
    const char *buffer_end = state->buffer + HTTP_MAX_SIZE;

    ssize_t bytes_read =
        recv(state->sock, state->end, buffer_end - state->end, 0);
    if (bytes_read <= 0) {
        if (bytes_read == -1) {
            perror("recv"); // nur die Verbindung beenden, nicht den Server
        }
        close(state->sock);
        return 0;
    }

    char *window_start = state->buffer;
    char *window_end = state->end + bytes_read;

    ssize_t bytes_processed = 0;
    while ((bytes_processed = process_packet(state->sock, window_start,
                                             window_end - window_start)) > 0) {
        window_start += bytes_processed;
    }
    if (bytes_processed == -1) {
        close(state->sock);
        return 0;
    }

    state->end = buffer_discard(state->buffer, window_start - state->buffer,
                                window_end - window_start);
    return 1;
}

// 1.1: Datagramm abholen. Verarbeitet wird es erst ab Aufgabe 1.3/1.4.
static void handle_udp_connection(int udp_socket) {
    uint8_t buffer[HTTP_MAX_SIZE];

    ssize_t received = recvfrom(udp_socket, buffer, sizeof(buffer), 0, NULL, NULL);
    if (received == -1) {
        perror("UDPRECEIVE");
        return;
    }
    fprintf(stderr, "UDP: received %zd bytes\n", received);
}

static uint16_t parse_id(const char *text) {
    return (uint16_t)safe_strtoul(text, NULL, 10, "Invalid node ID");
}

// Liest ID und Nachbarn. Ohne Umgebungsvariablen laeuft die Node allein.
static void dht_setup(int argc, char *argv[]) {
    node.self_id = (argc == 4) ? parse_id(argv[3]) : 0;

    const char *pred_id = getenv("PRED_ID");
    const char *succ_id = getenv("SUCC_ID");
    node.succ_ip = getenv("SUCC_IP");
    node.succ_port = getenv("SUCC_PORT");

    node.has_neighbors = pred_id && succ_id && node.succ_ip && node.succ_port;
    if (node.has_neighbors) {
        node.pred_id = parse_id(pred_id);
        node.succ_id = parse_id(succ_id);
    }
    // PRED_IP und PRED_PORT werden fuer 1.1/1.2 nicht gebraucht
}

int main(int argc, char *argv[]) {

    if (argc != 3 && argc != 4) {
        fprintf(stderr, "Usage: %s <IP> <Port> [ID]\n", argv[0]);
        return EXIT_FAILURE;
    }
    dht_setup(argc, argv);

    struct addrinfo *address_info;
    struct addrinfo hints;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;

    if (getaddrinfo(argv[1], argv[2], &hints, &address_info) != 0) { perror("GETADDRINFO"); exit(1); }

    // * TCP server listening socket --------------------
    int server_tcp_socket_file_descriptor = socket(address_info->ai_family, address_info->ai_socktype, address_info->ai_protocol);
    if (server_tcp_socket_file_descriptor == -1) { perror("SOCKET"); exit(1); }

    int yes = 1;
    if (setsockopt(server_tcp_socket_file_descriptor, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) == -1) { perror("SETSOCKOPT"); exit(1); }
    if (bind(server_tcp_socket_file_descriptor, address_info->ai_addr, address_info->ai_addrlen) == -1) { perror("BIND"); exit(1); }
    if (listen(server_tcp_socket_file_descriptor, BACKLOG) == -1) { perror("LISTEN"); exit(1); }

    // * UDP socket (gleiche Adresse, gleicher Port) ----
    int server_udp_socket_file_descriptor = socket(AF_INET, SOCK_DGRAM, 0);
    if (server_udp_socket_file_descriptor == -1) { perror("SOCKET"); exit(1); }

    if (setsockopt(server_udp_socket_file_descriptor, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) == -1) { perror("SETSOCKOPT"); exit(1); }
    if (bind(server_udp_socket_file_descriptor, address_info->ai_addr, address_info->ai_addrlen) == -1) { perror("BIND"); exit(1); }

    freeaddrinfo(address_info);

    struct pollfd sockets[SERVER_SOCKET_AMOUNT] = {
        {.fd = server_tcp_socket_file_descriptor, .events = POLLIN}, // TCP-listen
        {.fd = -1, .events = 0},                                     // TCP-active
        {.fd = server_udp_socket_file_descriptor, .events = POLLIN}  // UDP
    };

    struct connection_state tcp_connection_state = {0};

    while (1) {

        if (poll(sockets, SERVER_SOCKET_AMOUNT, -1) == -1) { perror("POLL"); exit(1); }

        for (int i = 0; i < SERVER_SOCKET_AMOUNT; i++) {

            // Bit-Test, da z.B. POLLIN | POLLHUP gleichzeitig gesetzt sein kann
            if (!(sockets[i].revents & (POLLIN | POLLHUP | POLLERR))) { continue; }

            int fd = sockets[i].fd;

            if (fd == server_tcp_socket_file_descriptor) {

                int conversation_socket = accept(server_tcp_socket_file_descriptor, NULL, NULL);
                if (conversation_socket == -1) {
                    close(server_tcp_socket_file_descriptor);
                    perror("ACCEPT");
                    exit(1);
                }

                connection_setup(&tcp_connection_state, conversation_socket);

                sockets[0].events = 0;
                sockets[1].fd = conversation_socket;
                sockets[1].events = POLLIN;

            } else if (fd == server_udp_socket_file_descriptor) {

                handle_udp_connection(server_udp_socket_file_descriptor);

            } else {

                if (handle_connection(&tcp_connection_state) == 0) {
                    sockets[0].events = POLLIN;
                    sockets[1].fd = -1;
                    sockets[1].events = 0;
                }
            }
        }
    }
}
