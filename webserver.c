#include <stdio.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netdb.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>
#include <ctype.h>
#include <signal.h>
#include <arpa/inet.h>
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>


#include <stdlib.h>

// other file includes
#include "http.h"
#include "util.h"
#include "data.h"

#define BACKLOG 10
#define BUFFER_CAPACITY 8192*2
#define PATH_MAX_LENGTH 256
#define RESOUCE_MAX_LENGTH 8192
#define MAX_RESOURCE_AMOUNT 100

#define SERVER_SOCKET_AMOUNT 3

// https://en.wikipedia.org/wiki/C_data_types

// Cmake --build build && ./build/webserver 
// ./test/check_submission.sh praxis1

//printf 'GET /index.html HTTP/1.1\r\nHost: localhost:1234\r\nConnection: close\r\n\r\n GET /index.html HTTP/1.1\r\nHost: localhost:1234\r\nConnection: close\r\n\r\n' | nc 127.0.0.1 1234

// * Resource data structure -------------------------
struct Resource {
    int in_use;
    char path[PATH_MAX_LENGTH];
    char body[RESOUCE_MAX_LENGTH];
    int body_length;
} typedef Resource;

// static Resource resources[MAX_RESOURCE_AMOUNT]; 

// TODO ---- copied from reference -------------------
struct tuple resources[MAX_RESOURCE_AMOUNT] = {
    {"/static/foo", "Foo", sizeof "Foo" - 1},
    {"/static/bar", "Bar", sizeof "Bar" - 1},
    {"/static/baz", "Baz", sizeof "Baz" - 1}
};

// * -------------------------------------------------



// TODO ---- copied from reference -------------------
void send_reply(int connection_file_descriptor, struct request *request, int connectionless, struct sockaddr_storage *peer_address, int peer_adress_length) {

    // Create a buffer to hold the HTTP reply
    char buffer[HTTP_MAX_SIZE];
    char *reply = buffer;
    size_t offset = 0;

    fprintf(stderr, "Handling %s request for %s (%lu byte payload)\n",
            request->method, request->uri, request->payload_length);

    if (strcmp(request->method, "GET") == 0) {
        // Find the resource with the given URI in the 'resources' array.
        size_t resource_length;
        const char *resource =
            get(request->uri, resources, MAX_RESOURCE_AMOUNT, &resource_length);

        if (resource) {
            size_t payload_offset =
                sprintf(reply, "HTTP/1.1 200 OK\r\nContent-Length: %lu\r\n\r\n",
                        resource_length);
            memcpy(reply + payload_offset, resource, resource_length);
            offset = payload_offset + resource_length;
        } else {
            reply = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
            offset = strlen(reply);
        }
    } else if (strcmp(request->method, "PUT") == 0) {
        // Try to set the requested resource with the given payload in the
        // 'resources' array.
        if (set(request->uri, request->payload, request->payload_length,
                resources, MAX_RESOURCE_AMOUNT)) {
            reply = "HTTP/1.1 204 No Content\r\n\r\n";
        } else {
            reply = "HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n";
        }
        offset = strlen(reply);
    } else if (strcmp(request->method, "DELETE") == 0) {
        // Try to delete the requested resource from the 'resources' array
        if (delete (request->uri, resources, MAX_RESOURCE_AMOUNT)) {
            reply = "HTTP/1.1 204 No Content\r\n\r\n";
        } else {
            reply = "HTTP/1.1 404 Not Found\r\n\r\n";
        }
        offset = strlen(reply);
    } else {
        reply = "HTTP/1.1 501 Method Not Supported\r\n\r\n";
        offset = strlen(reply);
    }

    // Send the reply back to the client
    if(connectionless != 1) {
        if (send(connection_file_descriptor, reply, offset, 0) == -1) {
            perror("SENDCONNECTION");
            close(connection_file_descriptor);
        }
    } else {
        if(sendto(connection_file_descriptor, reply, strlen(reply), 0, (struct sockaddr *)peer_address, peer_adress_length) == -1) {
            perror("SENDCONNECTIONLESS");
        } 
    }
    
}

/**
 * Processes an incoming packet from the client.
 *
 * @param conn The socket descriptor representing the connection to the client.
 * @param buffer A pointer to the incoming packet's buffer.
 * @param n The size of the incoming packet.
 *
 * @return Returns the number of bytes processed from the packet.
 *         If the packet is successfully processed and a reply is sent, the
 * return value indicates the number of bytes processed. If the packet is
 * malformed or an error occurs during processing, the return value is -1.
 *
 */
ssize_t process_packet(int conn, char *buffer, size_t n) {
    struct request request = {
        .method = NULL, .uri = NULL, .payload = NULL, .payload_length = -1};
    ssize_t bytes_processed = parse_request(buffer, n, &request); // * returns bytes_processed = 0, if no complete packet, so process_packet returns 0

    if (bytes_processed > 0) {
        send_reply(conn, &request, 0, NULL, 0);

        // Check the "Connection" header in the request to determine if the
        // connection should be kept alive or closed.
        const string connection_header = get_header(&request, "Connection");
        if (connection_header && strcmp(connection_header, "close")) {
            return -1;
        }
    } else if (bytes_processed == -1) {
        // If the request is malformed or an error occurs during processing,
        // send a 400 Bad Request response to the client.
        const string bad_request = "HTTP/1.1 400 Bad Request\r\n\r\n";
        send(conn, bad_request, strlen(bad_request), 0);
        printf("Received malformed request, terminating connection.\n");
        close(conn);
        return -1;
    }

    return bytes_processed;
}

/**
 * Sets up the connection state for a new socket connection.
 *
 * @param state A pointer to the connection_state structure to be initialized.
 * @param sock The socket descriptor representing the new connection.
 *
 */
static void connection_setup(struct connection_state *state, int sock) {
    // Set the socket descriptor for the new connection in the connection_state
    // structure.
    state->sock = sock;

    // Set the 'end' pointer of the state to the beginning of the buffer.
    state->end = state->buffer;

    // Clear the buffer by filling it with zeros to avoid any stale data.
    memset(state->buffer, 0, HTTP_MAX_SIZE);
}

/**
 * Discards the front of a buffer
 *
 * @param buffer A pointer to the buffer to be modified.
 * @param discard The number of bytes to drop from the front of the buffer.
 * @param keep The number of bytes that should be kept after the discarded
 * bytes.
 *
 * @return Returns a pointer to the first unused byte in the buffer after the
 * discard.
 * @example buffer_discard(ABCDEF0000, 4, 2):
 *          ABCDEF0000 ->  EFCDEF0000 -> EF00000000, returns pointer to first 0.
 */
char *buffer_discard(char *buffer, size_t discard, size_t keep) {
    memmove(buffer, buffer + discard, keep);
    memset(buffer + keep, 0, discard); // invalidate buffer
    return buffer + keep;
}

/**
 * Handles incoming connections and processes data received over the socket.
 *
 * @param state A pointer to the connection_state structure containing the
 * connection state.
 * @return Returns true if the connection and data processing were successful,
 * false otherwise. If an error occurs while receiving data from the socket, the
 * function exits the program.
 */
int handle_connection(struct connection_state *state) {
    // Calculate the pointer to the end of the buffer to avoid buffer overflow
    const char *buffer_end = state->buffer + HTTP_MAX_SIZE;

    // Check if an error occurred while receiving data from the socket
    ssize_t bytes_read =
        recv(state->sock, state->end, buffer_end - state->end, 0);
    if (bytes_read == -1) {
        perror("recv");
        close(state->sock);
        exit(EXIT_FAILURE);
    } else if (bytes_read == 0) {
        close(state->sock); // ! this was added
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
        return 0;
    }

    state->end = buffer_discard(state->buffer, window_start - state->buffer,
                                window_end - window_start);
    return 1;
}
// TODO ------------------------------------------

// @brief returns value of environent variable based on name of variable, checks for error / non-existance 
// @param name 
// @return value of environment variable 
char *get_environment_variable(char * name) {
    char * variable = getenv(name);
    if(variable == NULL) {
        perror("GETENVIRONEMNTVARIABLE");
        exit(1);
    }
    return variable;
}

// @brief checks argument_in[] for defined id, checks for invalid input arguments
// @param argument_in_count 
// @param arguments_in 
// @return self_id of server (set to 0, if no id defined)
int get_self_id(int argument_in_count, char* arguments_in[]) {
    if(argument_in_count != 3 && argument_in_count != 4) {perror("WRONG_ARGUMENT_AMOUN"); exit(1);} // fail if wrong input argument count
    int self_id;
    if(argument_in_count == 4) {
        self_id = safe_strtoul(arguments_in[3], NULL, 0, "");
    } else {
        self_id = 0;
    }
    printf("self_id: %i\n",self_id);
    return self_id;
}

// Prueft, ob key_id im zyklischen Intervall (pred_id, curr_id] liegt.
// Ringgroesse ist 2^32 (0 .. UINT32_MAX).
bool is_responsible(uint32_t pred_id, uint32_t curr_id, uint32_t key_id) {
    // Sonderfall: pred und curr sind identisch -> eine Node deckt den ganzen Ring ab
    if (pred_id == curr_id) {
        return true;
    }

    uint32_t dist_key  = key_id  - pred_id; // Abstand von pred_id zu key_id (im Uhrzeigersinn)
    uint32_t dist_curr = curr_id - pred_id; // Abstand von pred_id zu curr_id (im Uhrzeigersinn)

    // dist_key == 0 waere pred_id selbst (nicht enthalten).
    // dist_key <= dist_curr bedeutet: key_id liegt vor oder auf curr_id.
    return (dist_key > 0U) && (dist_key <= dist_curr);
}

//printf "GET /aa HTTP/1.1\r\nHost: 127.0.0.1:2001\r\nConnection: close\r\n\r\n" | nc -u -w1 127.0.0.1 2001


int handle_udp_connection(int server_udp_socket_file_descriptor, int self_node_Id, int previous_node_id, char* previous_node_ip, char* previous_node_port) {

    char buffer_udp[BUFFER_CAPACITY];
    struct sockaddr_storage peer_address;
    int peer_adress_length = sizeof(peer_address);

    int received_udp_packet_size = recvfrom(server_udp_socket_file_descriptor, buffer_udp, sizeof(buffer_udp) - 1, 0, (struct sockaddr *)&peer_address, &peer_adress_length); // TODO : what does this casting do?
    if(received_udp_packet_size < 0) {
        perror("UDPRECEIVE");
        exit(1);
    } else {
        // handle contents of packets

        struct request request = {
        .method = NULL, .uri = NULL, .payload = NULL, .payload_length = -1};
        ssize_t bytes_processed = parse_request(buffer_udp, sizeof(buffer_udp) - 1, &request); // * returns bytes_processed = 0, if no complete packet, so process_packet returns 0

        // hash the uri -> (should always have uri for now)
        uint16_t uri_hash = pseudo_hash(request.uri, strlen(request.uri));
        printf("%i\n", uri_hash);

        //check if belongs to curent node

        bool curent_node_responsible = is_responsible(previous_node_id, self_node_Id, uri_hash);


        if(curent_node_responsible) {
            send_reply(server_udp_socket_file_descriptor, &request, 1, &peer_address, peer_adress_length); // if data is on current node
        } else {

            char reply[BUFFER_CAPACITY];
            int resource_length = 0;
            snprintf(reply, sizeof(reply), "HTTP/1.1 303 See Other\r\nLocation: http://%s:%s\r\nContent-Length: %i\r\n\r\n", previous_node_ip, previous_node_port, resource_length);

            if(sendto(server_udp_socket_file_descriptor, reply, strlen(reply), 0, (struct sockaddr *)&peer_address, peer_adress_length) == -1) {
                perror("SENDCONNECTIONLESS");
            }
        }
    }
}


// Cmake --build build       
// PRED_ID=49152 PRED_IP=127.0.0.1 PRED_PORT=2002 SUCC_ID=49152 SUCC_IP=127.0.0.1 SUCC_PORT=2002 ./build/webserver 127.0.0.1 2001 16384

int main(int argument_in_count, char* arguments_in[]) { // port_in[0] -> program name, port_in[1] -> IP, port[2] -> port // ! MAIN ------------------------------------------------------------------------------------------


    // basic TCP flow: getaddrinf() -> socket() -> set_socket_options -> bind() -> listen() -> poll()-Schleife für: accept() -> recv()/send() -> close()


    // * get environment variable values + self id -------------
    char *previous_node_id = get_environment_variable("PRED_ID");
    char *previous_node_port = get_environment_variable("PRED_PORT");
    char *previous_node_ip =  get_environment_variable("PRED_IP");

    char *successor_node_id = get_environment_variable("SUCC_ID");
    char *successor_node_port = get_environment_variable("SUCC_PORT");
    char *successor_node_ip =  get_environment_variable("SUCC_IP");

    int previous_node_id_int = safe_strtoul(previous_node_id, NULL, 0, "");
    printf("previous node id :%s\n", previous_node_id);

    int self_node_Id = get_self_id(argument_in_count, arguments_in);
    // * -------------------------------------------------------

    struct addrinfo *address_info;

    // * set up hints for getaddrinfo() ------------
    struct addrinfo hints; 

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET; // IP_4 vs UP_6
    hints.ai_socktype = SOCK_STREAM; // connection orientated or free
    hints.ai_flags = AI_PASSIVE; 
    // * -------------------------------------------

    if(getaddrinfo(arguments_in[1],arguments_in[2], &hints, &address_info) != 0) { perror("GETADDRINFO"); exit(1);} // set adress_info
    

    // * set up TCP server listening socket ------------
    int server_tcp_socket_file_descriptor = -1;
    if((server_tcp_socket_file_descriptor = socket(address_info->ai_family,address_info->ai_socktype,address_info->ai_protocol)) == -1) {perror("SOCKET"); exit(1);} // create socket and return file descriptor

    int yes = 1;
    if((setsockopt(server_tcp_socket_file_descriptor, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes))) == -1) {perror("SETSOCKOPT"); exit(1);} // set settings of socket (so local adresses can be reused)

    if((bind(server_tcp_socket_file_descriptor, address_info->ai_addr, address_info->ai_addrlen)) == -1) {perror("BIND"); exit(1);} // bind socket to specific ip + port

    if((listen(server_tcp_socket_file_descriptor, BACKLOG)) == -1) {perror("LISTEN"); exit(1);} // make socket passive listener, which gets connection-requests -> then waits for accept()
    // * ----------------------------------------------

    //  * set up UDP server listening socket ----------

    int server_udp_socket_file_descriptor = -1;

    if((server_udp_socket_file_descriptor = socket(AF_INET,SOCK_DGRAM,0)) == -1) {perror("SOCKET"); exit(1);} // create socket and return file descriptor

    if((setsockopt(server_udp_socket_file_descriptor, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes))) == -1) {perror("SETSOCKOPT"); exit(1);} // set settings of socket (so local adresses can be reused)

    if((bind(server_udp_socket_file_descriptor, address_info->ai_addr, address_info->ai_addrlen)) == -1) {perror("BIND"); exit(1);} // bind socket to specific ip + port


    // * ----------------------------------------------
    freeaddrinfo(address_info); // no longer needed as socket is set up


    struct pollfd sockets[SERVER_SOCKET_AMOUNT] = { // array of pollfd structs : (int fd, short events, short revents) revents = what happend
        {.fd = server_tcp_socket_file_descriptor, .events = POLLIN},    // TCP-listen
        {.fd = -1, .events = 0},                                        // TCP-active
        {.fd = server_udp_socket_file_descriptor, .events = POLLIN}     // UDP
    };

    struct connection_state tcp_connection_state = {0};

    while(1) {

        int sockets_ready = poll(sockets,SERVER_SOCKET_AMOUNT, -1); // returns how many sockets have revents != 0 (something happend) -> so wait until something happens
        if(sockets_ready == -1) {perror("POLL"); exit(1);}

        for(int curent_socket_id = 0; curent_socket_id < SERVER_SOCKET_AMOUNT; curent_socket_id++) { // go through all server sockets

            if(sockets[curent_socket_id].revents != POLLIN) { continue; } // go to next socket if nothing changed at curent socket

            int curent_socket_file_descriptor = sockets[curent_socket_id].fd;

            if (curent_socket_file_descriptor == server_tcp_socket_file_descriptor) {           // * if curent socket tcp is server socket (which takes new requests)

                int conversation_socket_file_descriptor = accept(server_tcp_socket_file_descriptor, NULL, NULL);
                if(conversation_socket_file_descriptor == -1) {
                    close(server_tcp_socket_file_descriptor);
                    perror("ACCEPT");
                    exit(1);
                }
                
                // set up the connection -> change values in sockets[]
                connection_setup(&tcp_connection_state, conversation_socket_file_descriptor);

                sockets[0].events = 0;
                sockets[1].fd = conversation_socket_file_descriptor;
                sockets[1].events = POLLIN; // am Anfang war bei 0, also nimmt nichts an, jetzt schon


            } else if (curent_socket_file_descriptor == server_udp_socket_file_descriptor) {    // * if curent socket is udp server socket (no connection)

                    // we are here, if something arrived at udp-port
                    // udp arrives as one packet, so no need fo continous / buffer ?

                    //convert previous_node_id to int


                    handle_udp_connection(server_udp_socket_file_descriptor, self_node_Id, previous_node_id_int, previous_node_ip, previous_node_port);

            } else {                                                                            // * if other socket (so conversation socket)
                
                // handle the curent request
                // look if conversaion has ended -> if so unblock the socket[0] and reset socket [1]

                //state.sock == curent_socket_file_descritor should be true, as one currently ongoing conversation

                int connection_terminated = handle_connection(&tcp_connection_state);

                if(connection_terminated == 0) {
                    sockets[0].events = POLLIN;
                    sockets[1].fd = -1;
                    sockets[1].events = 0;
                }
            }
        }
    }
}
