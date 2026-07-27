#include <pthread.h>
#include <cstdlib>
#include <map>
#include <cstdint>
#include "lib.h"
#include "utils.h"
#include "protocol.h"
#include <poll.h>
#include <cassert>
#include <sys/timerfd.h>
#include <vector>
#include <cstring>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <errno.h>
#include <cstdio>
#include <sys/poll.h>

using namespace std;

std::map<int, struct connection *> cons;

struct pollfd data_fds[MAX_CONNECTIONS];
/* Used for timers per connection */
struct pollfd timer_fds[MAX_CONNECTIONS];
int fdmax = 0;

int listen_sock;
int recv_buffer_bytes_global;

static void send_ack(int conn_id)
{
    int bytes_folositi = (int)cons[conn_id]->deliver.size(); // bytes in bufferul de livrare
    int total_bytes = (int)(cons[conn_id]->max_recv_win * MAX_DATA_SIZE);
    int bytes_liberi = total_bytes - bytes_folositi;
    if (bytes_liberi < 0)
        bytes_liberi = 0;

    int segment_liber = bytes_liberi / MAX_DATA_SIZE;
    if (segment_liber < 1)
        segment_liber = 1;

    poli_tcp_ctrl_hdr ack;
    ack.protocol_id = POLI_PROTOCOL_ID;
    ack.conn_id = (uint8_t)conn_id;
    ack.type = TYPE_ACK;
    ack.ack_num = htons(cons[conn_id]->recv_base); // ACK pentru ultimul segment primit in ordine
    ack.recv_window = htons((uint16_t)segment_liber);

    sendto(cons[conn_id]->sockfd, &ack, sizeof(ack), 0, (struct sockaddr *)&cons[conn_id]->servaddr, sizeof(cons[conn_id]->servaddr));
}

int recv_data(int conn_id, char *buffer, int len)
{
    int size = 0;

    pthread_mutex_lock(&cons[conn_id]->con_lock);
    
    /* We will write code here as to not have sync problems with recv_handler */

    while (cons[conn_id]->deliver.empty())
        pthread_cond_wait(&cons[conn_id]->data_ready, &cons[conn_id]->con_lock);

    size = (int)cons[conn_id]->deliver.size();
    if (size > len)
        size = len;

    memcpy(buffer, cons[conn_id]->deliver.data(), size);
    cons[conn_id]->deliver.erase(cons[conn_id]->deliver.begin(), cons[conn_id]->deliver.begin() + size);

    pthread_mutex_unlock(&cons[conn_id]->con_lock);

    return size;
}

void *receiver_handler(void *arg)
{

    char segment[MAX_SEGMENT_SIZE];
    int res;
    // DEBUG_PRINT("Starting recviver handler\n");

    while (1) {

        int conn_id = -1;
        do {
            res = recv_message_or_timeout(segment, MAX_SEGMENT_SIZE, &conn_id);
        } while(res == -14);

        pthread_mutex_lock(&cons[conn_id]->con_lock);

        /* Handle segment received from the sender. We use this between locks
        as to not have synchronization issues with the recv_data calls which are
        on the main thread */

        if (res == 0 || res == -14) { // nimic, timeout sau eroare
            usleep(1000);
            pthread_mutex_unlock(&cons[conn_id]->con_lock);
            continue;
        }

        if (res > 0) {
            if (res >= (int)sizeof(poli_tcp_data_hdr)) {
                const poli_tcp_data_hdr *header = (const poli_tcp_data_hdr *)segment;

                if (header->protocol_id == POLI_PROTOCOL_ID) {
                    if (header->type != TYPE_DATA) { // segment de tip neasteptat
                        send_ack(conn_id);
                    } else {
                        uint16_t seq = ntohs(header->seq_num);
                        uint16_t len = ntohs(header->len);

                        if (len == 0 || len > MAX_DATA_SIZE) { // segment cu len invalid
                            send_ack(conn_id);
                        } else {
                            uint16_t seq_offset = (uint16_t)(seq - cons[conn_id]->recv_base);

                            if (seq_offset >= cons[conn_id]->max_recv_win) { // segment mai mare decat window
                                send_ack(conn_id);
                            } else {
                                int index_pachet = seq % cons[conn_id]->window_max_size;
                                if (!cons[conn_id]->recv_received[index_pachet]) {
                                    cons[conn_id]->recv_received[index_pachet] = true;
                                    cons[conn_id]->recv_len[index_pachet] = len;
                                    memcpy(cons[conn_id]->recv_data[index_pachet].data(), segment + sizeof(poli_tcp_data_hdr), len);
                                }

                                bool fereastra_glisata = false;
                                while (1) {
                                    int index_segment = cons[conn_id]->recv_base % cons[conn_id]->window_max_size;
                                    if (cons[conn_id]->recv_received[index_segment] == false)
                                        break;
                                    cons[conn_id]->deliver.insert(cons[conn_id]->deliver.end(), cons[conn_id]->recv_data[index_segment].data(), cons[conn_id]->recv_data[index_segment].data() + cons[conn_id]->recv_len[index_segment]);
                                    cons[conn_id]->recv_received[index_segment] = false;
                                    cons[conn_id]->recv_base++;
                                    fereastra_glisata = true;
                                }

                                if (fereastra_glisata == true) {
                                    pthread_cond_signal(&cons[conn_id]->data_ready);
                                }

                                send_ack(conn_id);
                            }
                        }
                    }
                }
            }
        } else if (res == -1) { // timer expirat
            send_ack(conn_id);
        }

        pthread_mutex_unlock(&cons[conn_id]->con_lock);
    }

    
}

int wait4connect(uint32_t ip, uint16_t port)
{
    /* TODO: Implement the Three Way Handshake on the receiver part. This blocks
     * until a connection is established. */
    char pachet[512];
    struct sockaddr_in client_addr;
    socklen_t client_len = sizeof(client_addr);

    while (1) {
        int rc = recvfrom(listen_sock, pachet, sizeof(pachet), 0, (struct sockaddr *)&client_addr, &client_len);
        if (rc < (int)sizeof(poli_tcp_ctrl_hdr))
            continue;

        poli_tcp_ctrl_hdr *header = (poli_tcp_ctrl_hdr *)pachet;
        if (header->protocol_id == POLI_PROTOCOL_ID && header->type == TYPE_SYN) // pachet SYN
            break;
    }

    poli_tcp_ctrl_hdr *pachet_syn = (poli_tcp_ctrl_hdr *)pachet;
    uint8_t client_conn_id = pachet_syn->conn_id;

    struct connection *con = (struct connection *)malloc(sizeof(struct connection));
    con->sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    assert(con->sockfd >= 0);

    int optiune = 1;
    setsockopt(con->sockfd, SOL_SOCKET, SO_REUSEADDR, &optiune, sizeof(optiune));

    struct sockaddr_in bind_addr;
    memset(&bind_addr, 0, sizeof(bind_addr));
    bind_addr.sin_family = AF_INET;
    bind_addr.sin_addr.s_addr = INADDR_ANY;
    bind_addr.sin_port = 0;
    assert(bind(con->sockfd, (struct sockaddr *)&bind_addr, sizeof(bind_addr)) == 0); // bind pe un port aleatoriu

    socklen_t bound_len = sizeof(bind_addr);
    getsockname(con->sockfd, (struct sockaddr *)&bind_addr, &bound_len); // portul pe care s a facut bind
    uint16_t port_date = ntohs(bind_addr.sin_port);

    con->servaddr = client_addr;
    int conn_id = (int)cons.size();
    con->conn_id = conn_id;
    pthread_mutex_init(&con->con_lock, NULL);

    con->recv_base = 0;
    con->max_recv_win = recv_buffer_bytes_global / MAX_DATA_SIZE;
    if (con->max_recv_win == 0)
        con->max_recv_win = 1;
    
    int cap = 1;
    while(cap <= con->max_recv_win * 2)
        cap = cap << 1; // multiplu de 2
    con->window_max_size = cap;

    con->init_send(con->window_cap); // aloc memorie pt vectorii send
    con->init_recv(con->window_max_size); // aloc memorie pt vectorii recv

    pthread_cond_init(&con->data_ready, NULL);

    char syn_ack_buf[sizeof(poli_tcp_ctrl_hdr) + sizeof(uint16_t)];
    poli_tcp_ctrl_hdr *header_syn_ack = (poli_tcp_ctrl_hdr *)syn_ack_buf;
    header_syn_ack->protocol_id = POLI_PROTOCOL_ID;
    header_syn_ack->conn_id = client_conn_id;
    header_syn_ack->type = TYPE_SYNACK;
    header_syn_ack->ack_num = htons(1); // 1 pentru a diferentia de ACK urm
    header_syn_ack->recv_window = htons((uint16_t)con->max_recv_win);
    uint16_t port_date_retea = htons(port_date);
    memcpy(syn_ack_buf + sizeof(poli_tcp_ctrl_hdr), &port_date_retea, sizeof(uint16_t));

    /* This can be used to set a timer on a socket, useful once we received a
     * SYN. You may want to disable by setting the time to 0 (tv_sec = 0,
     * tv_usec = 0)*/
    struct timeval tv;
    tv.tv_sec = 2;
    tv.tv_usec = 100000;
    if (setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO,&tv,sizeof(tv)) < 0) {
        perror("Error");
    }

    /* Receive SYN on the connection socket. Create a new socket and bind it to
     * the chosen port. Send the data port number via SYN-ACK to the client */

    int ok = 0;
    while (ok == 0) {
        sendto(listen_sock, syn_ack_buf, sizeof(syn_ack_buf), 0, (struct sockaddr *)&client_addr, client_len);

        char ack_buf[512];
        client_len = sizeof(client_addr);
        int m = recvfrom(con->sockfd, ack_buf, sizeof(ack_buf), 0, (struct sockaddr *)&client_addr, &client_len);
        if (m <= 0)
            continue;
        if (m < (int)sizeof(poli_tcp_ctrl_hdr))
            continue;

        poli_tcp_ctrl_hdr *header_ack = (poli_tcp_ctrl_hdr *)ack_buf;
        if (header_ack->protocol_id == POLI_PROTOCOL_ID) {
            if (header_ack->type == TYPE_ACK3 || header_ack->type == TYPE_ACK || header_ack->type == TYPE_DATA) {
                ok = 1;
            }
        }
    }

    tv.tv_sec = tv.tv_usec = 0;
    setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    assert(fdmax < MAX_CONNECTIONS);

    /* Since we can have multiple connection, we want to know if data is available
       on the socket used by a given connection. We use POLL for this */
    data_fds[fdmax].fd = con->sockfd;    
    data_fds[fdmax].events = POLLIN;    
    
    /* This creates a timer and sets it to trigger every 1 sec. We use this
       to know if a timeout has happend on a connection */
    timer_fds[fdmax].fd = timerfd_create(CLOCK_REALTIME,  0);    
    timer_fds[fdmax].events = POLLIN;    
    struct itimerspec spec;     
    memset(&spec, 0, sizeof(spec));
    spec.it_value.tv_sec = 1;    
    spec.it_value.tv_nsec = 0;    
    spec.it_interval.tv_sec = 1;    
    spec.it_interval.tv_nsec = 0;    
    timerfd_settime(timer_fds[fdmax].fd, 0, &spec, NULL);    
    fdmax++;    

    pthread_mutex_init(&con->con_lock, NULL);
    cons.insert({conn_id, con});

    //DEBUG_PRINT("Connection established!");

    return conn_id;
}

void init_receiver(int recv_buffer_bytes)
{
    pthread_t thread1;
    int ret;

    /* TODO: Create the connection socket and bind it to 8031 */
    recv_buffer_bytes_global = recv_buffer_bytes;

    listen_sock = socket(AF_INET, SOCK_DGRAM, 0);
    assert(listen_sock >= 0);

    int option = 1;
    setsockopt(listen_sock, SOL_SOCKET, SO_REUSEADDR, &option, sizeof(option));

    struct sockaddr_in adresa;
    memset(&adresa, 0, sizeof(adresa));
    adresa.sin_family = AF_INET;
    adresa.sin_addr.s_addr = INADDR_ANY;
    adresa.sin_port = htons(8032);
    ret = bind(listen_sock, (struct sockaddr *)&adresa, sizeof(adresa));
    assert(ret == 0);

    ret = pthread_create( &thread1, NULL, receiver_handler, NULL);
    assert(ret == 0);
}
