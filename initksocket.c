
/*
=====================================
Assignment 4 Submission
Name: UTSAVI GOHIL
Roll number: 22CS30058
=====================================
*/

#include "ksocket.h"
#include <stdio.h>
#include <pthread.h>
#include <string.h>
#include <sys/select.h>
#include <signal.h>
#include <assert.h>
#include <time.h>


// Track number of transmissions for analysis
int transmissionCount = 0;
int messageCount = 0;

/*
    Message format:
    - DATA message: 
      1 bit for type (1 for DATA), 8 bits for sequence number, 
      followed by 11 bits for length and actual message data
    - ACK message: 
      1 bit for type (0 for ACK), 8 bits for sequence number, 
      and 8 bits for rwnd size
*/

// Signal handler to clean up resources
void sigHandler(int sig) {
    // Release all resources
    shmdt(sock_info);
    shmdt(SM);
    shmctl(shmid_sock_info, IPC_RMID, NULL);
    shmctl(shmid_SM, IPC_RMID, NULL);
    semctl(sem1, 0, IPC_RMID);
    semctl(sem2, 0, IPC_RMID);
    semctl(sem_SM, 0, IPC_RMID);
    semctl(sem_sock_info, 0, IPC_RMID);
    printf("Average transmissions per message: %f\n", 
           messageCount > 0 ? (float)transmissionCount / messageCount : 0);
    exit(0);
}

// // Function to simulate message dropping with probability p
// int dropMessage(float p) {
//     float r = (float)rand() / RAND_MAX;
//     return (r < p);
// }

// Thread R - handles incoming messages
void* R() {
    fd_set readfds;
    FD_ZERO(&readfds);
    int nfds = 0;
    
    while (1) {
        fd_set readyfds = readfds;
        struct timeval tv;
        tv.tv_sec = T;
        tv.tv_usec = 0;
        int retval = select(nfds + 1, &readyfds, NULL, NULL, &tv);

        if (retval == -1) {
            perror("select()");
        }
        
        if (retval <= 0) {
            // Timeout occurred - rebuild the file descriptor set
            FD_ZERO(&readfds);
            nfds = 0;
            
            P(sem_SM);
            for (int i = 0; i < N; i++) {
                if (SM[i].is_free == 0) {
                    // Add the socket to the readfds
                    FD_SET(SM[i].udp_socket_id, &readfds);
                    if (SM[i].udp_socket_id > nfds) 
                        nfds = SM[i].udp_socket_id;

                    // Check if the receive window has space now.
                    // FIX (the problem the assignment explicitly flags):
                    // the original code cleared "nospace" the instant it
                    // *attempted* to send this recovery ACK, not once it was
                    // actually received. Since this ACK is just as subject to
                    // dropMessage() as any other packet, if it got lost the
                    // flag was already cleared, so this branch would never
                    // fire again -- the sender's window stayed stuck at 0
                    // forever with no way to recover. Fix: keep "nospace" set
                    // and keep retrying this announcement every timeout cycle
                    // until we see real evidence the sender resumed (a new
                    // DATA message arriving -- cleared in the data-message
                    // branch below), not merely until we attempt to tell it.
                    if (SM[i].nospace && SM[i].rwnd.size > 0) {
                        // Send duplicate ACK with updated rwnd size
                        int lastseq = (SM[i].rwnd.start_seq + 255) % 256; // Last in-order sequence number
                        struct sockaddr_in cliaddr;
                        cliaddr.sin_family = AF_INET;
                        inet_aton(SM[i].ip_address, &cliaddr.sin_addr);
                        cliaddr.sin_port = htons(SM[i].port);

                        // Construct ACK message
                        char ack[16];
                        memset(ack, 0, sizeof(ack));
                        ack[0] = '0'; // Type: ACK
                        
                        // Encode 8-bit sequence number
                        for (int bit = 0; bit < 8; bit++) {
                            ack[bit+1] = ((lastseq >> (7-bit)) & 0x01) + '0';
                        }
                        
                        // Encode 8-bit rwnd size
                        for (int bit = 0; bit < 8; bit++) {
                            ack[bit+9] = ((SM[i].rwnd.size >> (7-bit)) & 0x01) + '0';
                        }
                        
                        sendto(SM[i].udp_socket_id, ack, 16, 0, 
                               (struct sockaddr*)&cliaddr, sizeof(cliaddr));
                    }
                }
            }
            V(sem_SM);
        }
        else {
            // Process incoming messages
            P(sem_SM);
            for (int i = 0; i < N; i++) {
                if (SM[i].is_free == 0 && FD_ISSET(SM[i].udp_socket_id, &readyfds)) {
                    // Ready to read from this socket
                    char buffer[MESSAGE_SIZE + 32]; // Message plus header
                    struct sockaddr_in cliaddr;
                    socklen_t len = sizeof(cliaddr);
                    
                    int n = recvfrom(SM[i].udp_socket_id, buffer, sizeof(buffer), 0, 
                                    (struct sockaddr*)&cliaddr, &len);
                    
                    // Simulate packet loss
                    if (dropMessage()) {
                        continue;
                    }
                    
                    if (n < 0) {
                        perror("recvfrom()");
                    }
                    else {
                        if (buffer[0] == '0') {
                            // Process ACK message
                            int seq = 0;
                            for (int bit = 0; bit < 8; bit++) {
                                seq = (seq << 1) | (buffer[bit+1] - '0');
                            }
                            
                            int rwnd = 0;
                            for (int bit = 0; bit < 8; bit++) {
                                rwnd = (rwnd << 1) | (buffer[bit+9] - '0');
                            }
                            
                            // Update send window if this sequence is still in our window
                            if (SM[i].swnd.wndw[seq] >= 0) {
                                int j = SM[i].swnd.start_seq;
                                while (j != (seq+1) % 256) {
                                    SM[i].swnd.wndw[j] = -1;
                                    SM[i].lastSendTime[j] = -1;
                                    SM[i].send_buffer_sz++;
                                    j = (j+1) % 256;
                                }
                                SM[i].swnd.start_seq = (seq+1) % 256;
                            }
                            SM[i].swnd.size = rwnd;
                        }
                        else {
                            // Process DATA message.
                            // A DATA message arriving at all is direct evidence
                            // the sender is active/transmitting -- see the fix
                            // note above in the select()-timeout branch.
                            SM[i].nospace = 0;

                            int seq = 0;
                            for (int bit = 0; bit < 8; bit++) {
                                seq = (seq << 1) | (buffer[bit+1] - '0');
                            }
                            
                            int msgLen = 0;
                            for (int bit = 0; bit < 11; bit++) {
                                msgLen = (msgLen << 1) | (buffer[bit+9] - '0');
                            }
                            
                            // if (seq == SM[i].rwnd.start_seq) {
                            //     // In-order message
                            //     int buff_ind = SM[i].rwnd.wndw[seq];
                            //     if (buff_ind >= 0) {
                            //         memcpy(SM[i].recv_buffer[buff_ind], buffer+20, msgLen);
                            //         SM[i].recv_buffer_valid[buff_ind] = 1;
                            //         SM[i].rwnd.size--;
                            //         SM[i].lengthOfMessageReceiveBuffer[buff_ind] = msgLen;
                                    
                            //         // Find next expected sequence
                            //         int nextSeq = (seq + 1) % 256;
                            //         SM[i].rwnd.start_seq = nextSeq;
                                    
                            //         // Check if more in-order messages are already received
                            //         while (SM[i].rwnd.wndw[SM[i].rwnd.start_seq] >= 0 && 
                            //                SM[i].recv_buffer_valid[SM[i].rwnd.wndw[SM[i].rwnd.start_seq]] == 1) {
                            //             SM[i].rwnd.start_seq = (SM[i].rwnd.start_seq + 1) % 256;
                            //         }
                            //     }
                            // }
                                    // Replace the section starting around line 428-447 with this code:
                            if (seq == SM[i].rwnd.start_seq) {
                               // In-order message
                                int buff_ind = SM[i].rwnd.wndw[seq];
                                if (buff_ind >= 0) {
                                    memcpy(SM[i].recv_buffer[buff_ind], buffer+20, msgLen);
                                    SM[i].recv_buffer_valid[buff_ind] = 1;
                                    SM[i].rwnd.size--;
                                    SM[i].lengthOfMessageReceiveBuffer[buff_ind] = msgLen;
        
                                    // Update the start sequence and check if we can advance further
                                    SM[i].rwnd.start_seq = (SM[i].rwnd.start_seq + 1) % 256;
        
                                    // Process any buffered packets that are now in-order
                                    while (1) {
                                        int nextSeq = SM[i].rwnd.start_seq;
                                        int nextBuff = SM[i].rwnd.wndw[nextSeq];

                                       if (nextBuff >= 0 && SM[i].recv_buffer_valid[nextBuff]) {
                                           // This packet was already received and buffered
                                            SM[i].rwnd.start_seq = (nextSeq + 1) % 256;
                                        } else {
                                           // No more in-order packets
                                           break;
                                       }
                                   }
                                }
                            }                           
                            else if ((seq > SM[i].rwnd.start_seq && 
                                     seq < SM[i].rwnd.start_seq + RECV_BUFFER_SIZE) || 
                                     (SM[i].rwnd.start_seq + RECV_BUFFER_SIZE > 256 && 
                                     seq < (SM[i].rwnd.start_seq + RECV_BUFFER_SIZE) % 256)) {
                                // Out-of-order but within receive window
                                int buff_ind = SM[i].rwnd.wndw[seq];
                                if (buff_ind >= 0 && SM[i].recv_buffer_valid[buff_ind] == 0) {
                                    memcpy(SM[i].recv_buffer[buff_ind], buffer+20, msgLen);
                                    SM[i].recv_buffer_valid[buff_ind] = 1;
                                    SM[i].rwnd.size--;
                                    SM[i].lengthOfMessageReceiveBuffer[buff_ind] = msgLen;
                                }
                            }
                            // Otherwise discard (duplicate or out of window)
                            
                            // Check if receive buffer is full
                            if (SM[i].rwnd.size == 0) {
                                SM[i].nospace = 1;
                            }
                            
                            // Send ACK
                            int lastseq = (SM[i].rwnd.start_seq + 255) % 256;
                            char ack[16];
                            memset(ack, 0, sizeof(ack));
                            ack[0] = '0'; // Type: ACK
                            
                            // Encode 8-bit sequence number
                            for (int bit = 0; bit < 8; bit++) {
                                ack[bit+1] = ((lastseq >> (7-bit)) & 0x01) + '0';
                            }
                            
                            // Encode 8-bit rwnd size
                            for (int bit = 0; bit < 8; bit++) {
                                ack[bit+9] = ((SM[i].rwnd.size >> (7-bit)) & 0x01) + '0';
                            }
                            
                            sendto(SM[i].udp_socket_id, ack, 16, 0, 
                                  (struct sockaddr*)&cliaddr, sizeof(cliaddr));
                        }
                    }
                }
            }
            V(sem_SM);
        }
    }
    return NULL;
}

// Thread S - handles timeouts and sends new data
void* S() {
    while (1) {
        // Sleep for T/2 seconds
        struct timespec ts;
        ts.tv_sec = T / 2;
        ts.tv_nsec = (T % 2) * 500000000; // Convert 0.5 sec to nanoseconds if T is odd
        nanosleep(&ts, NULL);
        
        P(sem_SM);
        for (int i = 0; i < N; i++) {
            if (SM[i].is_free == 0) {
                struct sockaddr_in serv_addr;
                serv_addr.sin_family = AF_INET;
                serv_addr.sin_port = htons(SM[i].port);
                inet_aton(SM[i].ip_address, &serv_addr.sin_addr);
                
                // Check for timeouts.
                // FIX: scan the full send buffer (SEND_BUFFER_SIZE slots
                // starting at start_seq), NOT just swnd.size. swnd.size is the
                // receiver-advertised window and can shrink AFTER messages
                // were already sent under an earlier, larger window. Bounding
                // this scan by swnd.size meant already-sent messages that fell
                // outside a shrunk window were never checked for timeout again
                // -- if one of them was lost, the transfer stalled forever.
                int timeout = 0;
                int j;
                for (int k = 0; k < SEND_BUFFER_SIZE; k++) {
                    j = (SM[i].swnd.start_seq + k) % 256;
                    if (SM[i].swnd.wndw[j] == -1) continue;  // slot not in use
                    if (SM[i].lastSendTime[j] != -1 && time(NULL) - SM[i].lastSendTime[j] > T) {
                        timeout = 1;
                        break;
                    }
                }

                if (timeout) {
                    // Retransmit every buffered, sent-but-unacknowledged
                    // message -- same full-buffer scan as above, not limited
                    // by the (possibly shrunk) current window size.
                    for (int k = 0; k < SEND_BUFFER_SIZE; k++) {
                        j = (SM[i].swnd.start_seq + k) % 256;
                        if (SM[i].swnd.wndw[j] == -1) continue;

                        char buffer[MESSAGE_SIZE + 32];
                        memset(buffer, 0, sizeof(buffer));

                        buffer[0] = '1'; // Type: DATA

                        // Encode 8-bit sequence number
                        for (int bit = 0; bit < 8; bit++) {
                            buffer[bit+1] = ((j >> (7-bit)) & 0x01) + '0';
                        }

                        int len = SM[i].lengthOfMessageSendBuffer[SM[i].swnd.wndw[j]];

                        // Encode 11-bit message length
                        for (int bit = 0; bit < 11; bit++) {
                            buffer[bit+9] = ((len >> (10-bit)) & 0x01) + '0';
                        }

                        memcpy(buffer+20, SM[i].send_buffer[SM[i].swnd.wndw[j]], len);

                        sendto(SM[i].udp_socket_id, buffer, 20+len, 0,
                              (struct sockaddr*)&serv_addr, sizeof(serv_addr));
                        transmissionCount++;
                        SM[i].lastSendTime[j] = time(NULL);
                    }
                }
                else {
                    // Send new (never-yet-transmitted) messages. This is the
                    // one place we DO bound by swnd.size -- sending brand-new
                    // data beyond the receiver's advertised window would
                    // violate flow control.
                    int limit = SM[i].swnd.size;
                    if (limit > SEND_BUFFER_SIZE) limit = SEND_BUFFER_SIZE;
                    for (int k = 0; k < limit; k++) {
                        j = (SM[i].swnd.start_seq + k) % 256;
                        if (SM[i].swnd.wndw[j] != -1 && SM[i].lastSendTime[j] == -1) {
                            char buffer[MESSAGE_SIZE + 32];
                            memset(buffer, 0, sizeof(buffer));

                            buffer[0] = '1'; // Type: DATA

                            // Encode 8-bit sequence number
                            for (int bit = 0; bit < 8; bit++) {
                                buffer[bit+1] = ((j >> (7-bit)) & 0x01) + '0';
                            }

                            int len = SM[i].lengthOfMessageSendBuffer[SM[i].swnd.wndw[j]];

                            // Encode 11-bit message length
                            for (int bit = 0; bit < 11; bit++) {
                                buffer[bit+9] = ((len >> (10-bit)) & 0x01) + '0';
                            }

                            memcpy(buffer+20, SM[i].send_buffer[SM[i].swnd.wndw[j]], len);

                            sendto(SM[i].udp_socket_id, buffer, 20+len, 0,
                                  (struct sockaddr*)&serv_addr, sizeof(serv_addr));
                            transmissionCount++;
                            messageCount++;
                            SM[i].lastSendTime[j] = time(NULL);
                        }
                    }
                }
            }
        }
        V(sem_SM);
    }
    return NULL;
}

// Thread G - Garbage collector for terminated processes
void* G() {
    while (1) {
        sleep(T);
        P(sem_SM);
        for (int i = 0; i < N; i++) {
            if (SM[i].is_free == 0) {
                // Check if process is still alive
                if (kill(SM[i].process_id, 0) != 0 && errno == ESRCH) {
                    // Process doesn't exist anymore, free the socket
                    close(SM[i].udp_socket_id);
                    SM[i].is_free = 1;
                    printf("Cleaned up socket for terminated process %d\n", SM[i].process_id);
                }
            }
        }
        V(sem_SM);
    }
    return NULL;
}

int main() {
    signal(SIGINT, sigHandler); // Register signal handler for clean exit
    printf("KTP initialization starting...\n");
    
    // Initialize random number generator for dropMessage()
    srand(time(NULL));
    
    // Initialize semaphore operations
    pop.sem_num = vop.sem_num = 0;
    pop.sem_flg = vop.sem_flg = 0;
    pop.sem_op = -1;
    vop.sem_op = 1;

    // Get keys for IPC
    key_t key_shmid_sock_info = ftok("makefile.init", 'A');
    key_t key_shmid_SM = ftok("makefile.init", 'B');
    key_t key_sem1 = ftok("makefile.init", 'C');
    key_t key_sem2 = ftok("makefile.init", 'D');
    key_t key_sem_SM = ftok("makefile.init", 'E');
    key_t key_sem_sock_info = ftok("makefile.init", 'F');

    // Create shared memory segments
    shmid_sock_info = shmget(key_shmid_sock_info, sizeof(SOCK_INFO), 0666|IPC_CREAT);
    if (shmid_sock_info == -1) {
        perror("shmget for sock_info failed");
        exit(1);
    }
    
    shmid_SM = shmget(key_shmid_SM, sizeof(struct SM_entry) * N, 0666|IPC_CREAT);
    if (shmid_SM == -1) {
        perror("shmget for SM failed");
        exit(1);
    }
    
    // Create semaphores
    sem1 = semget(key_sem1, 1, 0666|IPC_CREAT);
    sem2 = semget(key_sem2, 1, 0666|IPC_CREAT);
    sem_SM = semget(key_sem_SM, 1, 0666|IPC_CREAT);
    sem_sock_info = semget(key_sem_sock_info, 1, 0666|IPC_CREAT);
    
    if (sem1 == -1 || sem2 == -1 || sem_SM == -1 || sem_sock_info == -1) {
        perror("semget failed");
        exit(1);
    }

    // Attach to shared memory segments
    sock_info = (SOCK_INFO *)shmat(shmid_sock_info, NULL, 0);
    if (sock_info == (void *)-1) {
        perror("shmat for sock_info failed");
        exit(1);
    }
    
    SM = (struct SM_entry *)shmat(shmid_SM, NULL, 0);
    if (SM == (void *)-1) {
        perror("shmat for SM failed");
        exit(1);
    }

    // Initialize sock_info
    sock_info->sock_id = 0;
    sock_info->err_no = 0;
    sock_info->ip_address[0] = '\0';
    sock_info->port = 0;

    // Initialize SM entries
    for (int i = 0; i < N; i++) {
        SM[i].is_free = 1;
        SM[i].process_id = 0;
        SM[i].udp_socket_id = -1;
        SM[i].send_buffer_sz = SEND_BUFFER_SIZE;
        SM[i].recv_buffer_pointer = 0;
        
        // Initialize send window
        SM[i].swnd.size = SEND_BUFFER_SIZE;
        SM[i].swnd.start_seq = 1; // Start with sequence number 1
        for (int j = 0; j < 256; j++) {
            SM[i].swnd.wndw[j] = -1;
            SM[i].lastSendTime[j] = -1;
        }
        
        // Initialize receive window
        SM[i].rwnd.size = RECV_BUFFER_SIZE;
        SM[i].rwnd.start_seq = 1; // Expect sequence number 1
        for (int j = 0; j < 256; j++) {
            SM[i].rwnd.wndw[j] = -1;
        }
        
        // Set up receive buffer validity flags
        for (int j = 0; j < RECV_BUFFER_SIZE; j++) {
            SM[i].recv_buffer_valid[j] = 0;
        }
        
        SM[i].nospace = 0;
    }

    // Initialize semaphores
    semctl(sem1, 0, SETVAL, 0);
    semctl(sem2, 0, SETVAL, 0);
    semctl(sem_SM, 0, SETVAL, 1);
    semctl(sem_sock_info, 0, SETVAL, 1);

    // Create worker threads
    pthread_t S_thread, R_thread, G_thread;
    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    
    if (pthread_create(&S_thread, &attr, S, NULL) != 0) {
        perror("Failed to create thread S");
        exit(1);
    }
    
    if (pthread_create(&R_thread, &attr, R, NULL) != 0) {
        perror("Failed to create thread R");
        exit(1);
    }
    
    if (pthread_create(&G_thread, &attr, G, NULL) != 0) {
        perror("Failed to create thread G");
        exit(1);
    }
    
    pthread_attr_destroy(&attr);
    
    printf("KTP initialization complete. Running...\n");
    
    // Main service loop for socket creation and binding
    while (1) {
        P(sem1);
        P(sem_sock_info);
        
        if (sock_info->sock_id == 0 && sock_info->ip_address[0] == '\0' && sock_info->port == 0) {
            // New socket request
            int sock_id = socket(AF_INET, SOCK_DGRAM, 0);
            if (sock_id == -1) {
                sock_info->sock_id = -1;
                sock_info->err_no = errno;
            } else {
                sock_info->sock_id = sock_id;
            }
        } else {
            // Bind request
            struct sockaddr_in serv_addr;
            serv_addr.sin_family = AF_INET;
            serv_addr.sin_port = htons(sock_info->port);
            
            if (inet_aton(sock_info->ip_address, &serv_addr.sin_addr) == 0) {
                sock_info->sock_id = -1;
                sock_info->err_no = EINVAL;
            } else if (bind(sock_info->sock_id, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) < 0) {
                sock_info->sock_id = -1;
                sock_info->err_no = errno;
            }
        }
        
        V(sem_sock_info);
        V(sem2);
    }

    return 0;
}