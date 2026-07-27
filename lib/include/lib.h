
#pragma once

#include <cstdint>
#include "utils.h"
#include <arpa/inet.h>
#include <vector>
#include <pthread.h>
#include <cstring>

using namespace std;

/* Maximum segment size, change as you see fit */
#define MAX_DATA_SIZE 512
#define MAX_SEGMENT_SIZE (MAX_DATA_SIZE + sizeof(poli_tcp_data_hdr))

#define MAX_CONNECTIONS 32

#define TYPE_DATA 0x01
#define TYPE_ACK 0x02
#define TYPE_SYN 0x03
#define TYPE_SYNACK 0x04
#define TYPE_ACK3 0x05

/* Protocol control block. Used track different parameters about a connection. 
 * Will need to be extenden to solve the homework with other parameters such as
 * last_ack or status depending on how you implement your protocol. */
struct connection {
    /* common window for both the sender and receiver. */
    /* list window: A window representation */
    int sockfd; /* socket used for this connection */
    int conn_id; /* connection identifier */
    struct sockaddr_in servaddr; /* used to identify the destination */
    pthread_mutex_t con_lock; /* Used for syncronization with the handler thread and read/send calls.*/

    /* TODO. Parameters used only by the sender */
    int max_window_seq; /* Used to store the max number of packets that can be inflight, since we can
                           have many more packets in our window */
    uint16_t send_base;
    uint16_t next_seq;
    uint16_t window_size;
    uint16_t max_in_flight;
    uint16_t window_cap;
    vector<vector<char>> send_data;
    vector<uint16_t> send_len;
    vector<bool> send_acked;
    vector<bool> send_in_flight;
    vector<char> buffer_aplicatie;

    void init_send(size_t cap) {
        send_data.assign(cap, vector<char>(MAX_DATA_SIZE, 0));
        send_len.assign(cap, 0);
        send_acked.assign(cap, false);
        send_in_flight.assign(cap, false);
        buffer_aplicatie.clear();
    }

    /* TODO. Parameters used only by the client */
    uint16_t recv_base;
    uint16_t max_recv_win;
    uint16_t window_max_size;
    vector<vector<char>> recv_data;
    vector<uint16_t> recv_len;
    vector<bool> recv_received;
    vector<char> deliver;
    pthread_cond_t data_ready;

    void init_recv(size_t cap) {
        recv_data.assign(cap, vector<char>(MAX_DATA_SIZE, 0));
        recv_len.assign(cap, 0);
        recv_received.assign(cap, false);
        deliver.clear();
    }
};

/* ########## API that we expose to the application ########### */

/* Equivalent of listen. Ran by the server to waits for a connection from a
 * client. Returns a connection id. Blocking untill it receives a connection
 * request */
int wait4connect(uint32_t ip, uint16_t port);
/* Equivalent of connect. Used by the client to connect to a server. */
int setup_connection(uint32_t ip, uint16_t port);
/* Equivalent to recv. Blocking if there is no data to be written in buffer */
int recv_data(int connectionid, char *buffer, int len);
/* Equivalent to send. Used by the client to send a stream of bytes as segments */
int send_data(int conn_id, char *buffer, int len);
/* Used to initialize your protocol on the receiver side. */
void init_receiver(int recv_buffer_bytes);
/* Used to initialize your protocol on the sender side */
void init_sender(int speed, int delay);

/* ######### Internal API used by sender and receiver ########### */
int recv_message_or_timeout(char *buff, size_t len, int *conn_id);
