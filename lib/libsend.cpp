#include <pthread.h>
#include <cstdlib>
#include <map>
#include <cstdint>
#include "lib.h"
#include "utils.h"
#include "protocol.h"
#include <cassert>
#include <poll.h>
#include <sys/timerfd.h>
#include <vector>
#include <cstring>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <errno.h>
#include <cstdio>

using namespace std;

std::map<int, struct connection *> cons;

struct pollfd data_fds[MAX_CONNECTIONS];
/* Used for timers per connection */
struct pollfd timer_fds[MAX_CONNECTIONS];
int fdmax = 0;

int speed_global;
int delay_global;

int send_data(int conn_id, char *buffer, int len)
{
    int size = 0;

    pthread_mutex_lock(&cons[conn_id]->con_lock);

    /* We will write code here as to not have sync problems with sender_handler */

    size_t max_buf = (size_t)(cons[conn_id]->max_in_flight * MAX_DATA_SIZE);
    if (cons[conn_id]->buffer_aplicatie.size() >= max_buf) {
        pthread_mutex_unlock(&cons[conn_id]->con_lock);
        return -1;
    }

    cons[conn_id]->buffer_aplicatie.insert(cons[conn_id]->buffer_aplicatie.end(), buffer, buffer + len);

    while (!cons[conn_id]->buffer_aplicatie.empty()) {
        uint16_t in_flight = (uint16_t)(cons[conn_id]->next_seq - cons[conn_id]->send_base);
        uint16_t received_window;
        if (cons[conn_id]->window_size > 0)
            received_window = cons[conn_id]->window_size;
        else 
            received_window = 1;

        uint16_t send_limit;
        if(received_window < cons[conn_id]->max_in_flight)
            send_limit = received_window;
        else
            send_limit = cons[conn_id]->max_in_flight;

        if (in_flight >= send_limit) // prea multe segmente in flight
            break;

        size_t lungime_fragment;
        if(cons[conn_id]->buffer_aplicatie.size() < MAX_DATA_SIZE)
            lungime_fragment = cons[conn_id]->buffer_aplicatie.size();
        else
            lungime_fragment = MAX_DATA_SIZE;

        int index_fereastra = cons[conn_id]->next_seq % cons[conn_id]->window_cap;
        memcpy(cons[conn_id]->send_data[index_fereastra].data(), cons[conn_id]->buffer_aplicatie.data(), lungime_fragment);
        cons[conn_id]->send_len[index_fereastra] = (uint16_t)lungime_fragment;
        cons[conn_id]->send_acked[index_fereastra] = false;
        cons[conn_id]->send_in_flight[index_fereastra] = true;
        cons[conn_id]->buffer_aplicatie.erase(cons[conn_id]->buffer_aplicatie.begin(), cons[conn_id]->buffer_aplicatie.begin() + lungime_fragment);

        char pachet[MAX_SEGMENT_SIZE];
        poli_tcp_data_hdr header;
        header.protocol_id = POLI_PROTOCOL_ID;
        header.conn_id = (uint8_t)conn_id;
        header.type = TYPE_DATA;
        header.seq_num = htons(cons[conn_id]->next_seq);
        header.len = htons(cons[conn_id]->send_len[index_fereastra]); 
        memcpy(pachet, &header, sizeof(header));
        memcpy(pachet + sizeof(header), cons[conn_id]->send_data[index_fereastra].data(), cons[conn_id]->send_len[index_fereastra]);
        
        sendto(cons[conn_id]->sockfd, pachet, sizeof(header) + cons[conn_id]->send_len[index_fereastra], 0, (struct sockaddr *)&cons[conn_id]->servaddr, sizeof(cons[conn_id]->servaddr));

        cons[conn_id]->next_seq++;
    }

    if (cons[conn_id]->send_base != cons[conn_id]->next_seq) { // segmente in flight
        for (int i = 0; i < fdmax; i++) { // resetez timerul
            if (data_fds[i].fd == cons[conn_id]->sockfd) {
                struct itimerspec spec;
                memset(&spec, 0, sizeof(spec));
                spec.it_value.tv_sec = 0;
                spec.it_value.tv_nsec = 100000; // 100ms timeout
                spec.it_interval.tv_sec = 0;
                spec.it_interval.tv_nsec = 0;
                timerfd_settime(timer_fds[i].fd, 0, &spec, NULL);
                break;
            }
        }
    }

    pthread_mutex_unlock(&cons[conn_id]->con_lock);

    size = len;
    return size;
}

void *sender_handler(void *arg)
{
    int res = 0;
    char buf[MAX_SEGMENT_SIZE];

    while (1) {

        if (cons.size() == 0) {
            continue;
        }
        int conn_id = -1;
        do {
            res = recv_message_or_timeout(buf, MAX_SEGMENT_SIZE, &conn_id);
        } while(res == -14);

        pthread_mutex_lock(&cons[conn_id]->con_lock);

        /* Handle segment received from the receiver. We use this between locks
        as to not have synchronization issues with the send_data calls which are
        on the main thread */

        if (res == -1) { // timer expirat
            uint16_t in_flight_curent = cons[conn_id]->send_base;
            while (in_flight_curent != cons[conn_id]->next_seq) {
                int index_fereastra = in_flight_curent % cons[conn_id]->window_cap; 
                if (cons[conn_id]->send_acked[index_fereastra] == false && cons[conn_id]->send_in_flight[index_fereastra] == true) {
                    char pachet[MAX_SEGMENT_SIZE];
                    poli_tcp_data_hdr header;
                    header.protocol_id = POLI_PROTOCOL_ID;
                    header.conn_id = (uint8_t)conn_id;
                    header.type = TYPE_DATA;
                    header.seq_num = htons(in_flight_curent);
                    header.len = htons(cons[conn_id]->send_len[index_fereastra]);
                    memcpy(pachet, &header, sizeof(header));
                    memcpy(pachet + sizeof(header), cons[conn_id]->send_data[index_fereastra].data(), cons[conn_id]->send_len[index_fereastra]);
                    
                    sendto(cons[conn_id]->sockfd, pachet, sizeof(header) + cons[conn_id]->send_len[index_fereastra], 0, (struct sockaddr *)&cons[conn_id]->servaddr, sizeof(cons[conn_id]->servaddr));
                }
                in_flight_curent++;
            }

            for (int i = 0; i < fdmax; i++) { // resetez timerul
                if (data_fds[i].fd == cons[conn_id]->sockfd) {
                    struct itimerspec spec;
                    memset(&spec, 0, sizeof(spec));
                    spec.it_value.tv_sec = 0;
                    spec.it_value.tv_nsec = 100000; 
                    spec.it_interval.tv_sec = 0;
                    spec.it_interval.tv_nsec = 0;
                    timerfd_settime(timer_fds[i].fd, 0, &spec, NULL);
                    break;
                }
            }

        } else if (res > 0) { // mesaj primit
            if (res >= (int)sizeof(poli_tcp_ctrl_hdr)) {
                const poli_tcp_ctrl_hdr *header = (const poli_tcp_ctrl_hdr *)buf;

                if (header->protocol_id == POLI_PROTOCOL_ID && (header->type == TYPE_ACK || header->type == TYPE_ACK3)) { // ACK primit
                    uint16_t ack_num  = ntohs(header->ack_num);
                    uint16_t received_window = ntohs(header->recv_window);
                    cons[conn_id]->window_size = received_window;

                    uint16_t pachete_confirmate = ack_num - cons[conn_id]->send_base;
                    if (pachete_confirmate > 0 && pachete_confirmate < cons[conn_id]->window_cap) {
                        while (cons[conn_id]->send_base != ack_num) {
                            int index_fereastra = cons[conn_id]->send_base % cons[conn_id]->window_cap;
                            cons[conn_id]->send_acked[index_fereastra] = true;
                            cons[conn_id]->send_in_flight[index_fereastra] = false;
                            cons[conn_id]->send_base++;
                        }
                    }

                    for (int i = 0; i < fdmax; i++) { // resetez timerul
                        if (data_fds[i].fd == cons[conn_id]->sockfd) {
                            struct itimerspec spec;
                            memset(&spec, 0, sizeof(spec));
                            if (cons[conn_id]->send_base != cons[conn_id]->next_seq) {
                                spec.it_value.tv_sec = 0;
                                spec.it_value.tv_nsec = 100000; 
                                spec.it_interval.tv_sec = 0;
                                spec.it_interval.tv_nsec = 0;
                            }
                            timerfd_settime(timer_fds[i].fd, 0, &spec, NULL);
                            break;
                        }
                    }
                }
            }

            while (!cons[conn_id]->buffer_aplicatie.empty()) {
                uint16_t in_flight = (uint16_t)(cons[conn_id]->next_seq - cons[conn_id]->send_base);
                uint16_t received_window;
                if(cons[conn_id]->window_size > 0)
                    received_window = cons[conn_id]->window_size;
                else
                    received_window = 1;

                uint16_t send_limit;
                if(received_window < cons[conn_id]->max_in_flight)
                    send_limit = received_window;
                else
                    send_limit = cons[conn_id]->max_in_flight;

                if (in_flight >= send_limit)
                    break;

                size_t lungime_fragment;
                if(cons[conn_id]->buffer_aplicatie.size() < MAX_DATA_SIZE)
                    lungime_fragment = cons[conn_id]->buffer_aplicatie.size();
                else
                    lungime_fragment = MAX_DATA_SIZE;
                
                int index_fereastra = cons[conn_id]->next_seq % cons[conn_id]->window_cap;
                memcpy(cons[conn_id]->send_data[index_fereastra].data(), cons[conn_id]->buffer_aplicatie.data(), lungime_fragment);
                cons[conn_id]->send_len[index_fereastra] = (uint16_t)lungime_fragment;
                cons[conn_id]->send_acked[index_fereastra] = false;
                cons[conn_id]->send_in_flight[index_fereastra] = true;
                cons[conn_id]->buffer_aplicatie.erase(cons[conn_id]->buffer_aplicatie.begin(), cons[conn_id]->buffer_aplicatie.begin() + lungime_fragment);

                char pachet[MAX_SEGMENT_SIZE];
                poli_tcp_data_hdr header;
                header.protocol_id = POLI_PROTOCOL_ID;
                header.conn_id = (uint8_t)conn_id;
                header.type = TYPE_DATA;
                header.seq_num = htons(cons[conn_id]->next_seq);
                header.len = htons(cons[conn_id]->send_len[index_fereastra]);
                memcpy(pachet, &header, sizeof(header));
                memcpy(pachet + sizeof(header), cons[conn_id]->send_data[index_fereastra].data(), cons[conn_id]->send_len[index_fereastra]);
                
                sendto(cons[conn_id]->sockfd, pachet, sizeof(header) + cons[conn_id]->send_len[index_fereastra], 0, (struct sockaddr *)&cons[conn_id]->servaddr, sizeof(cons[conn_id]->servaddr));

                cons[conn_id]->next_seq++;
            }

            if (cons[conn_id]->send_base != cons[conn_id]->next_seq) { // segmente in flight
                for (int i = 0; i < fdmax; i++) { // resetez timerul
                    if (data_fds[i].fd == cons[conn_id]->sockfd) {
                        struct itimerspec spec;
                        memset(&spec, 0, sizeof(spec));
                        spec.it_value.tv_sec = 0;
                        spec.it_value.tv_nsec = 100000; 
                        spec.it_interval.tv_sec = 0;
                        spec.it_interval.tv_nsec = 0;
                        timerfd_settime(timer_fds[i].fd, 0, &spec, NULL);
                        break;
                    }
                }
            }
        }

        pthread_mutex_unlock(&cons[conn_id]->con_lock);
    }
}

int setup_connection(uint32_t ip, uint16_t port)
{
    /* Implement the sender part of the Three Way Handshake. Blocks
    until the connection is established */

    struct connection *con = (struct connection *)malloc(sizeof(struct connection));
    int conn_id = cons.size();
    con->sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    assert(con->sockfd >= 0);
    con->conn_id = conn_id;

    struct sockaddr_in syn_addr;
    memset(&syn_addr, 0, sizeof(syn_addr));
    syn_addr.sin_family = AF_INET;
    syn_addr.sin_addr.s_addr = ip;
    syn_addr.sin_port = port;

    pthread_mutex_init(&con->con_lock, NULL);

    poli_tcp_ctrl_hdr syn;
    memset(&syn, 0, sizeof(syn));
    syn.protocol_id = POLI_PROTOCOL_ID;
    syn.conn_id = (uint8_t)conn_id;
    syn.type = TYPE_SYN;

    /* // This can be used to set a timer on a socket*/
    struct timeval tv;
    tv.tv_sec = 2;
    tv.tv_usec = 100000;
    if (setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO,&tv,sizeof(tv)) < 0) {
        perror("Error");
    }

    /* We will send the SYN on 8031. Then we will receive a SYN-ACK with the connection
     * port. We can use con->sockfd for both cases, but we will need to update server_addr
     * with the port received via SYN-ACK */

    char raspuns[512];
    struct sockaddr_in from_addr;
    socklen_t from_len = sizeof(from_addr);
    int rc = -1;

    while (rc <= 0) { 
        sendto(con->sockfd, &syn, sizeof(syn), 0, (struct sockaddr *)&syn_addr, sizeof(syn_addr));
        rc = recvfrom(con->sockfd, raspuns, sizeof(raspuns), 0, (struct sockaddr *)&from_addr, &from_len);
        if (rc > 0) {
            poli_tcp_ctrl_hdr *header = (poli_tcp_ctrl_hdr *)raspuns;
            if (header->protocol_id != POLI_PROTOCOL_ID || header->type != TYPE_SYNACK) 
                rc = -1;
        }
    }

    poli_tcp_ctrl_hdr *synack = (poli_tcp_ctrl_hdr *)raspuns;
    uint16_t fereastra_initiala = ntohs(synack->recv_window);

    uint16_t data_port_net;
    memcpy(&data_port_net, raspuns + sizeof(poli_tcp_ctrl_hdr), sizeof(uint16_t));
    uint16_t data_port = ntohs(data_port_net); 

    con->servaddr = from_addr;
    con->servaddr.sin_port = htons(data_port);

    tv.tv_sec = 0;
    tv.tv_usec = 0;
    setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    poli_tcp_ctrl_hdr ack3;
    memset(&ack3, 0, sizeof(ack3));
    ack3.protocol_id = POLI_PROTOCOL_ID;
    ack3.conn_id = (uint8_t)conn_id;
    ack3.type = TYPE_ACK3;
    ack3.ack_num = htons(1);
    sendto(con->sockfd, &ack3, sizeof(ack3), 0, (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));

    assert(fdmax < MAX_CONNECTIONS);

    /* Since we can have multiple connection, we want to know if data is available
       on the socket used by a given connection. We use POLL for this */
    data_fds[fdmax].fd = con->sockfd;    
    data_fds[fdmax].events = POLLIN;    
    
    /* This creates a timer and sets it to trigger every 1 sec. We use this
       to know if a timeout has happend on our connection */
    timer_fds[fdmax].fd = timerfd_create(CLOCK_REALTIME,  0);    
    timer_fds[fdmax].events = POLLIN;    
    struct itimerspec spec;     
    spec.it_value.tv_sec = 1;    
    spec.it_value.tv_nsec = 0;    
    spec.it_interval.tv_sec = 1;    
    spec.it_interval.tv_nsec = 0;    
    timerfd_settime(timer_fds[fdmax].fd, 0, &spec, NULL);    
    fdmax++;

    double bandwidth = (speed_global * 1e6) / 8.0; 
    double rtt = (2.0 * delay_global) / 1000.0;
    double bdp = bandwidth * rtt;
    int window_size = (int)(bdp / MAX_DATA_SIZE);
    if(window_size < 1)
        window_size = 1;
        
    uint16_t max_in_flight = (uint16_t)window_size;

    con->send_base = 0;
    con->next_seq = 0;
    con->max_in_flight = max_in_flight;

    if(fereastra_initiala > 0 && fereastra_initiala < max_in_flight)
        con->window_size = fereastra_initiala;
    else if(fereastra_initiala >= max_in_flight)
        con->window_size = max_in_flight;
    else
        con->window_size = max_in_flight;
        
    int cap = 1;
    while(cap <= max_in_flight * 2)
        cap = cap << 1; // multiplu de 2
    con->window_cap = cap;

    con->init_send(con->window_cap); // aloc memorie pt send
    con->init_recv(con->window_max_size); // aloc memorie pt recv

    con->max_window_seq = max_in_flight;

    pthread_mutex_init(&con->con_lock, NULL);
    cons.insert({conn_id, con});

    // DEBUG_PRINT("Connection established!");

    return conn_id;
}

void init_sender(int speed, int delay)
{
    speed_global = speed;
    delay_global = delay;

    pthread_t thread1;
    int ret;

    /* Create a thread that will*/
    ret = pthread_create( &thread1, NULL, sender_handler, NULL);
    assert(ret == 0);
}
