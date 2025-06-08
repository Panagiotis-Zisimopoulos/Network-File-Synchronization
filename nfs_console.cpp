#include <stdio.h>
#include <cstring>
#include <string.h>
#include <ctime>
#include <string>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h> 
#include <netinet/in.h>
#include <netdb.h>
#define BUFSIZE 1024

void perror_exit(std::string message) {
    perror(message.c_str());
    exit(EXIT_FAILURE);
}

int main(int argc, char* argv[]){

    char* console_logfile = NULL, *host_IP = NULL;
    int host_port;
    for(int i = 1; i < argc; i++){
        if(i + 1 < argc){
            if(strcmp(argv[i], "-l") == 0) console_logfile = argv[++i];
            else if(strcmp(argv[i], "-h") == 0) host_IP = argv[++i];
            else if(strcmp(argv[i], "-p") == 0) host_port = atoi(argv[++i]);
        }
    }

    int sock;
    struct sockaddr_in server;
    struct sockaddr *serverptr = (struct sockaddr*)&server;
    struct hostent *rem;

    if ((sock = socket(AF_INET, SOCK_STREAM, 0)) < 0)
        perror_exit("socket");

    if ((rem = gethostbyname(host_IP)) == NULL) {
        perror("gethostbyname");
        exit(1);
    }

    server.sin_family = AF_INET;
    memcpy(&server.sin_addr, rem->h_addr, rem->h_length);
    server.sin_port = htons(host_port);

    if (connect(sock, serverptr, sizeof(server)) < 0)
        perror_exit("connect");

    FILE *file = fopen(console_logfile, "a");
    if(file == NULL){
        perror("opening file");
        exit(1);
    }

    char *command_buf = NULL;
    size_t size = 0;
    char *command_args;
    char command[BUFSIZE], source[BUFSIZE], target[BUFSIZE];
    int flag = 1, block = 1;
    fd_set read_fds;
    int max_fd = sock > STDIN_FILENO ? sock : STDIN_FILENO;
    int input_given = 1;
    while(flag){
        if(input_given){
            printf("> ");
            fflush(stdout);
            input_given = 0;
        }
        FD_ZERO(&read_fds);
        FD_SET(sock, &read_fds); // για το socket
        FD_SET(STDIN_FILENO, &read_fds); // για την stdin

        // select για να μπορει να διαχειρίζεται τα εισερχόμενα απο τον manager ενώ περιμένει για νέα commands
        if (select(max_fd + 1, &read_fds, NULL, NULL, NULL) < 0)
            perror_exit("select");

        if (FD_ISSET(sock, &read_fds)) { // αν υπαρχουν δεδομένα στην sock
            char buffer[BUFSIZE];
            int bytes_read = read(sock, buffer, BUFSIZE - 1);
            if (bytes_read <= 0) {
                break;
            }
            buffer[bytes_read] = '\0';
            fprintf(file, "%s", buffer);
            fflush(file);
        }

        if (FD_ISSET(STDIN_FILENO, &read_fds)) { // αν υπαρχει εισοδος στην stdin
            if(getline(&command_buf, &size, stdin) != -1){
                command_buf[strcspn(command_buf, "\n")] = '\0';
                char command_to_write[BUFSIZE];
                strcpy(command_to_write, command_buf);

                command[0] = source[0] = target[0] = '\0';
                for(int i = 0; i < 3; i++){
                    if(i == 0){
                        command_args = strtok(command_buf, " ");
                        if(command_args == NULL) {
                            printf("Invalid command\n");
                            break;
                        } else strcpy(command, command_args);
                        if (strcmp(command, "shutdown") == 0) {
                            write(sock, "shutdown\n", 9);
                            flag = 0;
                            break;
                        } 
                    } else if(i == 1){
                        if(strcmp(command, "add") == 0 || strcmp(command, "cancel") == 0){
                            input_given = 1;
                            write(sock, command_to_write, size);
                            command_args = strtok(NULL, " ");
                            if(command_args == NULL) {
                                printf("Invalid command\n");
                                break;
                            } else strcpy(source, command_args);
                        }
                    } else if(i == 2) {
                        if(strcmp(command, "add") == 0){
                            input_given = 1;
                            command_args = strtok(NULL, " -> ");
                            if(command_args == NULL) {
                                printf("Invalid command\n");
                                break;
                            } else strcpy(target, command_args);
                        }
                    } else {
                        printf("Invalid command");
                        break; 
                    }
                }
            }
        }
    }
    fclose(file);
    return 0;
}