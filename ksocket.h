
/*
=====================================
Assignment 4 Submission
Name: UTSAVI GOHIL
Roll number: 22CS30058
=====================================
*/
#ifndef KSOCKET_H
#define KSOCKET_H

#include <sys/time.h>
#include <errno.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/types.h>
#include <signal.h>
#include <sys/ipc.h>
#include <sys/sem.h>
#include <sys/shm.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <stdint.h> 
#include <stdio.h>
#include <string.h>

// Custom socket type for KTP
#define SOCK_KTP 3

// Defining T, p and N for the sliding window protocol
#define T 5
#define p 0.05
#define N 25

// Custom error codes
#define ENOSPACE ENOBUFS   // No space available in buffer
#define ENOTBOUND ENOTCONN // Socket not properly bound
#define ENOMESSAGE ENOMSG  // No message available

// Message size as specified in the assignment
#define MESSAGE_SIZE 512

// Window size and buffer configurations
#define RECV_BUFFER_SIZE 10 // Receiver can store 10 messages
#define SEND_BUFFER_SIZE 10 // Initial send window size
                   
#define P(s) semop(s, &pop, 1)  /* pop is the structure we pass for doing
                                   the P(s) operation */
#define V(s) semop(s, &vop, 1)  /* vop is the structure we pass for doing
                                   the V(s) operation */

// Sequence numbers are 8-bit as specified in assignment
struct window {
    int wndw[256];  // Using 256 to accommodate 8-bit sequence numbers (0-255)
    /*
    SEND WINDOW - 
        -1: NotSent, Sent-Acknowledged
        i: Sent-NotAcknowledged, ith message in send buffer for send window.
    RECEIVE WINDOW -
        -1: Not Expected
        i: Expected, ith message in receive buffer for receive window.
    */
    int size;       // Window size in terms of number of messages
    int start_seq;  // Start sequence number of the window
};

// SM structure
struct SM_entry {
    int is_free;                              // (i) whether the KTP socket with ID i is free or allotted
    pid_t process_id;                         // (ii) process ID for the process that created the KTP socket
    int udp_socket_id;                        // (iii) mapping from the KTP socket i to the corresponding UDP socket ID
    char ip_address[16];                      // (iv) IP address of the other end of the KTP socket (assuming IPv4)
    uint16_t port;                            // (iv) Port number of the other end of the KTP socket
    char send_buffer[SEND_BUFFER_SIZE][MESSAGE_SIZE];    // (v) send buffer
    int send_buffer_sz;                       // Available space in the send buffer
    int lengthOfMessageSendBuffer[SEND_BUFFER_SIZE];
    char recv_buffer[RECV_BUFFER_SIZE][MESSAGE_SIZE];    // (vi) receive buffer
    int recv_buffer_pointer;                  // Pointer to the next location in recv_buffer for application to read from
    int recv_buffer_valid[RECV_BUFFER_SIZE];  // If the message at index i in recv_buffer is valid or not
    int lengthOfMessageReceiveBuffer[RECV_BUFFER_SIZE];
    struct window swnd;                       // (vii) send window
    struct window rwnd;                       // (viii) receive window
    int nospace;                              // Whether receive buffer has space or not
    time_t lastSendTime[256];                 // Last message send time for each sequence number
};

typedef struct SOCK_INFO {
    int sock_id;
    char ip_address[16];
    uint16_t port;
    int err_no;
} SOCK_INFO;

// Global variables
extern struct SM_entry* SM;
extern SOCK_INFO* sock_info;
extern int sem1, sem2;
extern int sem_sock_info, sem_SM;
extern int shmid_sock_info, shmid_SM;
extern struct sembuf pop, vop;

// Function prototypes
int k_socket(int domain, int type, int protocol);
int k_bind(char src_ip[], uint16_t src_port, char dest_ip[], uint16_t dest_port);
ssize_t k_sendto(int sockfd, const void *buf, size_t len, int flags,
                 const struct sockaddr *dest_addr, socklen_t addrlen);
ssize_t k_recvfrom(int sockfd, void *buf, size_t len, int flags,
                   struct sockaddr *src_addr, socklen_t *addrlen);
int k_close(int sockfd);
int dropMessage();

#endif  // KSOCKET_H