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

void sigchld_handler (int sig); 
// διαχειρίζεται τις εντολες που στελνονται απο manager
void child_server(int newsock);
void perror_exit(std::string message);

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

void child_server(int newsock) {
    char buffer[1024], temp_buf[1024];
    FILE *sock_fp;
    // ανοιγμα του socket file descriptor σαν αρχείο
    if ((sock_fp = fdopen(newsock, "r+")) == NULL)
        perror_exit("fdopen");

    while (1) {

        if (fgets(buffer, 1024, sock_fp) == NULL) {
            fclose(sock_fp);
            return;
        }

        while (fgets(temp_buf, sizeof(temp_buf), sock_fp) != NULL) {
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
        if(n > 2) data = buffer + offset;

        if(strcmp(cmd, "LIST") == 0){
            DIR *dir;
            struct dirent *entry;

            dir = opendir(source);
            if(dir == NULL){
                printf("dir doesnt exist");
                closedir(dir);
                return;
            }

            while ((entry = readdir(dir)) != NULL) {
                if (entry->d_type != DT_REG) continue; // ελε΄γχει αν είναι κανονικό αρχείο 
                fputs(entry->d_name, sock_fp); // στέλνει το ονομα ενός απο τα αρχεία
                fputs("\n", sock_fp);
            }
            fputs("\n.\n", sock_fp); // χρησιμοποιείται ώστε ο manager να διαβαζει σωστά αυτό που επιστρέφεται απο τον client
        } else if (strcmp(cmd, "PULL") == 0){
            FILE *fp;
            char line[1024];
            fp = fopen(source, "r");
            if (fp == NULL) {
                perror("fopen");
                fputs("ERROR: File not found\n", sock_fp);
                fputs(".\n", sock_fp);
                fflush(sock_fp);
                return;
            }

            while (fgets(line, sizeof(line), fp)) {
                fputs(line, sock_fp);  // επιστρέφει καθε γραμμή του αρχείου
            }

            fputs("\n.\n", sock_fp);
            fclose(fp);
        } else if(strcmp(cmd, "PUSH") == 0){
            printf("%s\n", data);
            fflush(stdout);
            FILE *fp;
            if(chunk_size == -1){ // αν ειναι -1 ανοιγει αρχείο για γραψιμο απο την αρχή
                fp = fopen(source, "w");
            } else if(chunk_size == 0) return; 
            else // αλλιώς ανοιγει για προσθ΄ήκη
                fp = fopen(source, "a");

            if (fp == NULL) {
                perror("Error opening file");
                return;
            }

            size_t written;
            if ((written = fwrite(data, sizeof(char), chunk_size, fp)) < chunk_size) {
                fprintf(stderr, "Did not write all bytes");
            }

            fclose(fp);
        }
        fflush(sock_fp);
    }
    fclose(sock_fp);
    close(newsock);
}

void perror_exit(std::string message) {
    perror(message.c_str());
    exit(EXIT_FAILURE);
}