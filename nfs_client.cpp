#include <stdio.h>
#include <sys/wait.h>
#include <sys/types.h>
#include <sys/socket.h> 
#include <netinet/in.h>
#include <netdb.h>
#include <unistd.h>
#include <stdlib.h>
#include <ctype.h>
#include <signal.h>
#include <dirent.h>
#include <cstring>
#include <queue>
#include <string>
#include <ctime>
#include <iostream>
#include <fcntl.h>
#include <errno.h>

void sigchld_handler (int sig); 
// διαχειρίζεται τις εντολες που στελνονται απο manager
void child_server(int newsock);
void perror_exit(std::string message);
int read_line(int fd, char *buf, size_t maxlen);

int main(int argc, char *argv[]) {
    char *manager_log = NULL;
    char *config_file = NULL;
    int port_number;
    
    for(int i = 1; i < argc; i++){
        if(i + 1 < argc){
            if(strcmp(argv[i], "-p") == 0) port_number = atoi(argv[++i]);
        }
    }

    int sock, newsock;
    struct sockaddr_in server, client;
    socklen_t clientlen;
    struct sockaddr *serverptr=(struct sockaddr *)&server;
    struct sockaddr *clientptr=(struct sockaddr *)&client;
    struct hostent *rem;

    signal(SIGCHLD, sigchld_handler);

    // Δημιουργία socket
    if ((sock = socket(AF_INET, SOCK_STREAM, 0)) < 0)
        perror_exit("socket");

    server.sin_family = AF_INET;
    server.sin_addr.s_addr = htonl(INADDR_ANY);
    server.sin_port = htons(port_number);

    if (bind(sock, serverptr, sizeof(server)) < 0)
        perror_exit("bind");

    if (listen(sock, 5) < 0) perror_exit("listen");
        printf("Listening for connections to port %d\n", port_number);

     while (1) {
        clientlen = sizeof(client);
        if ((newsock = accept(sock, clientptr, &clientlen)) < 0) 
        perror_exit("accept");

        switch (fork()) { 
        case-1: 
            perror("fork"); break;
        case 0:
            close(sock); 
            child_server(newsock);
            exit(0);
        }
    }
    return 0;   
}

void sigchld_handler (int sig) {
    // περιμένει όλες το child διεργασίες να τερματίσουν
    while (waitpid(-1, NULL, WNOHANG) > 0);
}

int read_line(int fd, char *buf, size_t buf_size) {
    int bytes, len = 0;
    char c;
    while (len < buf_size - 1) {
        bytes = read(fd, &c, 1);
        if(bytes == 0) break;
        else if (bytes == 1) {
            buf[len++] = c;
            if (c == '\n') break;
        } else {
            if (errno == EINTR) continue; // για signal interupt
            return -1;
        }
    }
    buf[len] = '\0';
    return len;
}

void child_server(int newsock) {
    char buffer[2048], temp_buf[2048];

    while (1) {
        if (read_line(newsock, buffer, sizeof(buffer)) <= 0) {
            close(newsock);
            return;
        }

        while (read_line(newsock, temp_buf, sizeof(temp_buf)) > 0) {
            if (strcmp(temp_buf, "END\n") == 0) {
                break;
            } else {

                strcat(buffer, temp_buf);
            }
        }

        char response[1024];
        char cmd[64], source[256];
        int chunk_size, offset = 0;
        char *data = NULL;

        int n = sscanf(buffer, "%s %s %d %n", cmd, source, &chunk_size, &offset);
        if (n > 2) data = buffer + offset;

        printf("SOURCE: %s\n", source);
        fflush(stdout);

        if (strcmp(cmd, "LIST") == 0) {
            DIR *dir = opendir(source);
            if (dir == NULL) {
                write(STDERR_FILENO, "dir doesn't exist\n", 18);
                return;
            }

            struct dirent *entry;
            while ((entry = readdir(dir)) != NULL) {
                if (entry->d_type != DT_REG) continue;
                write(newsock, entry->d_name, strlen(entry->d_name));
                write(newsock, "\n", 1);
            }
            write(newsock, ".\n", 2);
            closedir(dir);
        } 
        
        else if (strcmp(cmd, "PULL") == 0) {
            int file = open(source, O_RDONLY);
            if (file < 0) {
                write(newsock, "File not found\n", 15);
                write(newsock, ".\n", 2);
                return;
            }

            char buffer[1024];
            ssize_t bytes, total = 0;
            while ((bytes = read(file, buffer, sizeof(buffer))) > 0) {
                total += bytes;
            }
            lseek(file, 0, SEEK_SET); //παει στην αρχη του αρχείου

            char header[64];
            int header_len = snprintf(header, sizeof(header), "%zd ", total);
            write(newsock, header, header_len);

            while ((bytes = read(file, buffer, sizeof(buffer))) > 0) {
                write(newsock, buffer, bytes);
            }

            close(file);
        } 
        
        else if (strcmp(cmd, "PUSH") == 0) {
            int file;

            if (chunk_size == -1) {// αν ειναι -1 ανοιγει αρχείο για γραψιμο απο την αρχή (χρηση για να καθαρίζει το αρχείο πριν από συγχρονισμο)
                file = open(source, O_WRONLY | O_CREAT | O_TRUNC, 0644);
                if (file >= 0) close(file);
                continue;
            } else if (chunk_size == 0) return; 
            else file = open(source, O_WRONLY | O_CREAT | O_APPEND, 0644);

            if (file < 0) {
                write(STDERR_FILENO, "Error opening file\n", 20);
                return;
            }

            ssize_t written_b = write(file, data, chunk_size);
            if (written_b < chunk_size && chunk_size != -1) {
                write(STDERR_FILENO, "Did not write all bytes\n", 25);
            }
            close(file);
        }
    }
    close(newsock);
}

void perror_exit(std::string message) {
    perror(message.c_str());
    exit(EXIT_FAILURE);
}