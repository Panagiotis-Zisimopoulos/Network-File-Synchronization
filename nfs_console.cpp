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
#define BUFSIZE 256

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
    while(flag){
        printf("> ");
        block = 1;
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
                    command_args = strtok(NULL, " ");
                    if(command_args == NULL) {
                        printf("Invalid command\n");
                        block = 0;
                        break;
                    } else strcpy(source, command_args);
                } else if(i == 2) {
                    if(strcmp(command, "add") == 0){
                        write(sock, command_to_write, size);
                        command_args = strtok(NULL, " -> ");
                        if(command_args == NULL) {
                            printf("Invalid command\n");
                            block = 0;
                            break;
                        } else strcpy(target, command_args);
                    }
                } else {
                    printf("Invalid command");
                    block = 0;
                    break; 
                }
            }
            if(!block) continue;
            time_t cmd_time;
            time(&cmd_time);
            char formatted[BUFSIZE];
            std::tm* timeinfo = std::localtime(&cmd_time);
            std::strftime(formatted, sizeof(formatted), "[%Y-%m-%d %H:%M:%S]", timeinfo);
            
            char log[200] = "";
            strcat(log, formatted);
            strcat(log, " Command ");
            strcat(log, command);
            if(strcmp(command, "shutdown") != 0){
                strcat(log, " ");
                strcat(log, source);
                if(strcmp(command, "add") == 0){ 
                    strcat(log, " -> ");
                    strcat(log, target);
                }   
            }
            strcat(log, "\n");
            fprintf(file, "%s", log);
            fflush(file); //flush το buffer με το log 
        }
    }
    fclose(file);
    return 0;
}