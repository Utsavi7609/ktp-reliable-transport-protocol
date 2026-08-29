
/*
=====================================
Assignment 4 Submission
Name: UTSAVI GOHIL
Roll number: 22CS30058
=====================================
*/
#include "ksocket.h"
#include <stdio.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <time.h>  // For time tracking

#define TIMEOUT_SECONDS 100  // Set timeout limit

int main(int argc, char *argv[]) {
    if (argc != 5) {
        printf("Usage: %s <src_IP> <src_port> <dest_IP> <dest_port>\n", argv[0]);
        return 1;
    }

    int sockfd;
    struct sockaddr_in serverAddr;
    char buffer[512];
    socklen_t addr_size;

    if ((sockfd = k_socket(AF_INET, SOCK_KTP, 0)) < 0) {
        perror("socket creation error");
        return 1;
    }

    char src_ip[16];
    strcpy(src_ip, argv[1]);
    char dest_ip[16];
    strcpy(dest_ip, argv[3]);
    uint16_t src_port = atoi(argv[2]);
    uint16_t dest_port = atoi(argv[4]);

    if (k_bind(src_ip, src_port, dest_ip, dest_port) < 0) {
        perror("binding error");
        return 1;
    }

    char filename[100];
    sprintf(filename, "output.txt");
    int fd = open(filename, O_WRONLY | O_CREAT | O_TRUNC, 0666);
    if (fd < 0) {
        perror("Error in opening/creating file");
        return 1;
    }

    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(dest_port);
    serverAddr.sin_addr.s_addr = inet_addr(dest_ip);
    printf("[INFO] Initiating file read operation...\n");

    int recvlen;
    time_t start_time = time(NULL);  // Record the start time

    while (1) {
        recvlen = k_recvfrom(sockfd, buffer, 512, 0, (struct sockaddr *)&serverAddr, &addr_size);

        if (recvlen > 0) {
            start_time = time(NULL);  // Reset timeout timer since we received data

            if (buffer[0] == '1') {
                printf("[COMPLETE] End of file reached. Stopping reception.\n");
                break;
            }
            printf("[SUCCESS] Received %d bytes. Writing data to file...\n", recvlen - 1);
            if (write(fd, buffer + 1, recvlen - 1) < 0) {
                perror("[ERROR] Failed to write data to file");
                close(fd);
                k_close(sockfd);
                return 1;
            }
        } else if (recvlen == -1) {
            if (errno == ENOMSG) {
                printf("[WAITING] No data received yet. Checking again...\n");

                // Check if the timeout has been reached
                if (time(NULL) - start_time >= TIMEOUT_SECONDS) {
                    printf("[ERROR] Timeout reached! No data received in %d seconds. Exiting...\n", TIMEOUT_SECONDS);
                    break;
                }
                sleep(1);
                continue;
            } else {
                perror("[ERROR] k_recvfrom failed");
                close(fd);
                k_close(sockfd);
                return 1;
            }
        } else {
            // recvlen is 0, which should not happen in UDP. Handle it as an error.
            fprintf(stderr, "[ERROR] k_recvfrom returned 0\n");
            close(fd);
            k_close(sockfd);
            return 1;
        }
    }

    close(fd);
    printf("[INFO] Waiting for final acknowledgment from sender (%f seconds)...\n", 300 * p);
    sleep((unsigned int)(300 * p));  // Ensure final ACK is received by sender

    if (k_close(sockfd) < 0) {
        perror("[ERROR] Socket closing failed");
        return 1;
    }
    printf("[SUCCESS] File transfer completed. Socket closed successfully.\n");
    return 0;
}
