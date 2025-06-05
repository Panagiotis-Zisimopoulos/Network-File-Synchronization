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
#include <cstring>
#include <queue>
#include <string>
#include <ctime>
#include <iostream>
#include <sstream>
#include <queue>

struct DirPair{
    std::string source, s_host, target, t_host;
    int s_port, t_port;
};

// Ουρά για τα ζεύγη
std::queue<DirPair> DirPairQueue;

void perror_exit(std::string message);

// Δημιουργία συνδεσης μεσω socket
int create_socket(const std::string hostname, int port);
void read_config_file(char *config);

int main(int argc, char *argv[]) {
    char *manager_log = NULL;
    char *config_file = NULL;
    int worker_limit = 5, port_number, bufferSize;
    
    for(int i = 1; i < argc; i++){
        if(i + 1 < argc){
            if(strcmp(argv[i], "-l") == 0) manager_log = argv[++i];
            else if(strcmp(argv[i], "-c") == 0) config_file = argv[++i];
            else if(strcmp(argv[i], "-n") == 0) worker_limit = atoi(argv[++i]);
            else if(strcmp(argv[i], "-p") == 0) port_number = atoi(argv[++i]);
            else if(strcmp(argv[i], "-b") == 0) {
                bufferSize = atoi(argv[++i]);
                if(bufferSize <= 0) return 1;
            }
        }
    }

    read_config_file(config_file);
    int sock, i;
    char buf[1024];
    char buffer[1024];
    FILE *sock_fp;
    std::string hostname = "linux14.di.uoa.gr";
    
    // socket για προσομοιωση αποστολ΄ής εντολής
    sock = create_socket(hostname, port_number);

    printf("Connecting - port: %d\n", port_number);

    // ***Χρησιμοποιησε σε thread ppool

    printf("Command: ");
    fgets(buf, sizeof(buf), stdin);

    if ((sock_fp = fdopen(sock, "r+")) == NULL)
        perror_exit("fdopen");

    fprintf(sock_fp, "%s", buf);
    fprintf(sock_fp, "END\n");
    fflush(sock_fp);

    // προσομοίωση target nfs_client για εντολή PUSH
    std::string push_hostname = "linux14.di.uoa.gr"; 
    int push_port = 9090;               

    int push_sock = create_socket(push_hostname, push_port);

    FILE *push_fp;
    if ((push_fp = fdopen(push_sock, "r+")) == NULL)
        perror_exit("fdopen (push)");

    int cur_len = 0, buf_len;
    char partial_res[1024] = "";
    char push_msg[2048];

    while (fgets(buffer, sizeof(buffer), sock_fp)) {
        // όταν βρίσκει '.' θεωρεί τέλος res
        if (strcmp(buffer, ".\n") == 0 || strcmp(buffer, ".") == 0) {
            if (cur_len > 0) {
                // παραδειγμα push
                snprintf(push_msg, sizeof(push_msg), "PUSH target1/abc.cpp %d %s", cur_len, partial_res);
                fprintf(push_fp, "%s", push_msg);
                fprintf(push_fp, "END\n");
                fflush(push_fp);
            }
            break;
        }

        buf_len = strlen(buffer);
        
        // Ελεγχος αν θα ξεπεραστεί το μεγεθος του buffer για να χωριστεί η παραλαβή του res
        if (cur_len + buf_len >= sizeof(partial_res) - 1) {
            snprintf(push_msg, sizeof(push_msg), "PUSH target1/abc.cpp %d %s", cur_len, partial_res);
            fprintf(push_fp, "%s", push_msg);
            fprintf(push_fp, "END\n");
            fflush(push_fp);
            
            cur_len = 0;
            partial_res[0] = '\0';
        }
        if (cur_len == 0) strcpy(partial_res, buffer);
        else strcat(partial_res, buffer);
    
        cur_len += buf_len;
    }
    fclose(sock_fp);
    fclose(push_fp);

    return 0;   
}

void perror_exit(std::string message) {
    perror(message.c_str());
    exit(EXIT_FAILURE);
}

void read_config_file(char *config){
    FILE* file = fopen(config, "r");
    if (file == NULL) {
        perror("Unable to open file");
        return;
    }
    
    char dir_pair[1024];
    while (fgets(dir_pair, sizeof(dir_pair), file)) {
        if (strlen(dir_pair) > 0 && dir_pair[strlen(dir_pair) - 1] == '\n') 
            dir_pair[strlen(dir_pair) - 1] = '\0'; 

        for (char& c : dir_pair) {
            if (c == '@' || c == ':') 
                c = ' ';
        }

        std::istringstream iss(dir_pair);
        std::string source, s_host, s_port, target, t_host, t_port;

        DirPair dp;
        iss >> source >> s_host >> s_port >> target >> t_host >> t_port;
        dp.source = source;
        dp.s_host = s_host;
        dp.s_port = std::stoi(s_port);
        dp.target = target;
        dp.t_host = t_host;
        dp.t_port = std::stoi(t_port);

        DirPairQueue.push(dp);
    }
    fclose(file);
    return;
}

int create_socket(const std::string hostname, int port){
    int sock;
    struct sockaddr_in server;
    struct sockaddr *serverptr = (struct sockaddr*)&server;
    struct hostent *rem;

    if ((sock = socket(AF_INET, SOCK_STREAM, 0)) < 0)
        perror_exit("socket");

    if ((rem = gethostbyname(hostname.c_str())) == NULL) {
        perror("gethostbyname");
        exit(1);
    }

    server.sin_family = AF_INET;
    memcpy(&server.sin_addr, rem->h_addr, rem->h_length);
    server.sin_port = htons(port);

    if (connect(sock, serverptr, sizeof(server)) < 0)
        perror_exit("connect");

    return sock;
}