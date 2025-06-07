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
#include <pthread.h>
#include <list>

pthread_mutex_t mutex;
pthread_cond_t not_full;
pthread_cond_t not_empty;
pthread_cond_t dirpairs_not_empty;

struct DirPair{
    std::string file, source, s_host, target, t_host;
    int s_port, t_port;
};

struct DirPairInfo{
    std::string file, source, s_host, target, t_host;
    int s_port, t_port, in_queue;
};

// Ουρά για τα ζεύγη
std::queue<DirPair> DirPairQueue;
// ολα τα ζευγαρια πριν μπουν στην ουρά των workers DirPairQueue
std::queue<DirPair> DirPairs;
// Λιστα με τα δεδομένα των ζεύγων
std::list<DirPairInfo> DirPairList;
bool done = false;
int bufferSize;
int shutdown_flag = 0;

void perror_exit(std::string message);

// Δημιουργία συνδεσης μεσω socket
int create_socket(const std::string hostname, int port);
void read_config_file(char *config);
void *worker(void *ptr);
void* producer(void* arg);
void *console_command_receiver(void *port);
void list_and_push_files(std::string source, std::string s_host, int s_port,std::string target, std::string t_host, int t_port);

int main(int argc, char *argv[]) {
    char *manager_log = NULL;
    char *config_file = NULL;
    int worker_limit = 5, port_number;
    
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
    pthread_mutex_init(&mutex, NULL);
    pthread_cond_init(&not_empty, NULL);
    pthread_cond_init(&not_full, NULL);
    pthread_cond_init(&dirpairs_not_empty, NULL);

    pthread_t produc, consumers[bufferSize], socket_thread;

    pthread_create(&produc, NULL, producer, (void*)config_file);
    for (int i = 0; i < bufferSize; ++i)
        pthread_create(&consumers[i], NULL, worker, NULL);
    pthread_create(&socket_thread, NULL, console_command_receiver, &port_number);

    pthread_join(produc, NULL);
    for (int i = 0; i < bufferSize; ++i)
        pthread_join(consumers[i], NULL);
    pthread_join(socket_thread, NULL);

    pthread_mutex_destroy(&mutex);
    pthread_cond_destroy(&not_empty);
    pthread_cond_destroy(&not_full);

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

        iss >> source >> s_host >> s_port >> target >> t_host >> t_port;
        list_and_push_files(source,s_host, std::stoi(s_port), target, t_host, std::stoi(t_port));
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

void list_and_push_files(std::string source, std::string s_host, int s_port,std::string target, std::string t_host, int t_port){
    int sock, i;
    char buf[1024];
    char buffer[1024];
    FILE *sock_fp;
    
    sock = create_socket(s_host, s_port);

    snprintf(buf, sizeof(buf), "LIST %s\n", source.c_str());

    if ((sock_fp = fdopen(sock, "r+")) == NULL)
        perror_exit("fdopen");

    fprintf(sock_fp, "%s", buf);
    fprintf(sock_fp, "END\n");
    fflush(sock_fp);

    DirPair dp;
    while (fgets(buffer, sizeof(buffer), sock_fp)) {
        
        if (strcmp(buffer, ".\n") == 0 || strcmp(buffer, ".") == 0) {
            break;
        } else {
            buffer[strcspn(buffer, "\n")] = '\0';
            printf("READ: %s\n", buffer);
            dp.file = buffer;
            dp.source = source;
            dp.s_host = s_host;
            dp.s_port = s_port;
            dp.target = target;
            dp.t_host = t_host;
            dp.t_port = t_port;

            bool found = false;
            for (auto& dpList : DirPairList) {
                if (dp.file == dpList.file && dp.source == dpList.source && dp.s_host == dpList.s_host && dp.target == dpList.target && dp.t_host == dpList.t_host && dp.s_port == dpList.s_port && dp.t_port == dpList.t_port) {
                    found = true;
                    if (dpList.in_queue == 0) {
                        DirPairs.push(dp);
                        dpList.in_queue = 1;
                    }
                    break;
                }
            }
            if (!found) {
                DirPairInfo newDp {dp.file, dp.source, dp.s_host, dp.target, dp.t_host, dp.s_port, dp.t_port, 1};
                DirPairList.push_back(newDp);
                DirPairs.push(dp);
            }
        }
    }
    fclose(sock_fp);
}

void *worker(void *ptr){
    DirPair dp;
    while(1){
        pthread_mutex_lock(&mutex);
        while (DirPairQueue.empty() && !done) {
            pthread_cond_wait(&not_empty, &mutex);
        }

        if (DirPairQueue.empty() && done) {
            pthread_mutex_unlock(&mutex);
            break;
        }

        dp = DirPairQueue.front(); // κανει pop απο την ουρα για να ακολουθησει η διαδικασια του PULL / PUSH
        DirPairQueue.pop();

        pthread_cond_signal(&not_full);
        pthread_mutex_unlock(&mutex);

        int sock, i;
        char buf[1024];
        char buffer[1024];
        FILE *sock_fp;
        
        // για συνδεση με source (για PULL)
        sock = create_socket(dp.s_host, dp.s_port);

        printf("Connecting - port: %d\n", dp.s_port);

        std::string filepath = dp.source + "/" + dp.file;
        std::string pull = "PULL " + filepath + "\nEND\n";
        write(sock, pull.c_str(), pull.size());

        int push_sock = create_socket(dp.t_host, dp.t_port); // socket για την PUSH
        char push_msg[2048], ch;

        filepath = dp.target + "/" + dp.file;
        std::string push = "PUSH " + filepath + " -1\nEND\n";
        write(push_sock, push.c_str(), push.size());

        int data_size_int = 0;
        std::string data_size;

        // Παιρνω τον αριθμό πριν το κενο
        while (read(sock, &ch, 1) == 1) {
            if (ch == ' ') break;
            if (!isdigit(ch)) break;
            data_size += ch;
        }

        data_size_int = std::stoi(data_size);

        char temp[1024];
        int temp_len = 0;
        int bytes_read = 0;

        while (bytes_read < data_size_int) {
            int n = read(sock, &ch, 1);
            if (n <= 0) {
                perror("read");
                break;
            }

            temp[temp_len++] = ch;
            bytes_read++;

            if (temp_len == 1024) {
                snprintf(push_msg, sizeof(push_msg), "PUSH %s %d ", filepath.c_str(), temp_len);
                write(push_sock, push_msg, strlen(push_msg));
                write(push_sock, temp, temp_len);
                write(push_sock, "\nEND\n", 5);
                temp_len = 0;
            }
        }

        if (temp_len > 0) {
            snprintf(push_msg, sizeof(push_msg), "PUSH %s %d ", filepath.c_str(), temp_len);
            write(push_sock, push_msg, strlen(push_msg));
            write(push_sock, temp, temp_len);
            write(push_sock, "\nEND\n", 5);
        }
        close(sock);
        close(push_sock);
    }
    return NULL;
}

void* producer(void* arg) { 
    char* config_file = (char*)arg;

    read_config_file(config_file);

    pthread_mutex_lock(&mutex);
    while (!shutdown_flag) {
        while (DirPairs.empty() && !shutdown_flag)
            pthread_cond_wait(&dirpairs_not_empty, &mutex); // περιμενει να μπει νέο job στο γενικό queue για να συνεχισει
        if (shutdown_flag) break;
        while (DirPairQueue.size() >= bufferSize)
            pthread_cond_wait(&not_full, &mutex);
        
        DirPair dp = DirPairs.front();
        DirPairs.pop();

        for (auto& dpList : DirPairList) {
            if(dp.file == dpList.file && dp.source == dpList.source && dp.s_host == dpList.s_host && dp.target == dpList.target && dp.t_host == dpList.t_host && dp.s_port == dpList.s_port && dp.t_port == dpList.t_port){
                dpList.in_queue = 0;
                break;
            }
        }

        DirPairQueue.push(dp);
        pthread_cond_signal(&not_empty);
    }
    done = true;
    pthread_cond_broadcast(&not_empty); // για τους consumers
    pthread_mutex_unlock(&mutex);

    pthread_exit(NULL);
}

void *console_command_receiver(void *port){
     int port_number = *(int *)port;
     int sock, newsock;
    struct sockaddr_in server, client;
    socklen_t clientlen;
    struct sockaddr *serverptr=(struct sockaddr *)&server;
    struct sockaddr *clientptr=(struct sockaddr *)&client;
    struct hostent *rem;

    if ((sock = socket(AF_INET, SOCK_STREAM, 0)) < 0)
        perror_exit("socket");

    server.sin_family = AF_INET;
    server.sin_addr.s_addr = htonl(INADDR_ANY);
    server.sin_port = htons(port_number);

    if (bind(sock, serverptr, sizeof(server)) < 0)
        perror_exit("bind");

    if (listen(sock, 1) < 0) perror_exit("listen");
        printf("Listening for console on port %d\n", port_number);


    while (1) {

        if (shutdown_flag) {
            break;
        }
        if ((newsock = accept(sock, clientptr, &clientlen)) < 0)
            perror_exit("accept");

        printf("Console connected\n");

        char buffer[512];
        ssize_t n;
        while ((n = read(newsock, buffer, sizeof(buffer)-1)) > 0) {
            buffer[n] = '\0';

            buffer[strcspn(buffer, "\r\n")] = '\0';
            printf("Received from console: %s\n", buffer);

            char cmd[100];
            int offset = 0;
            sscanf(buffer, "%s %n", cmd, &offset);
            std::string data(buffer + offset);

            if(strcmp(cmd, "add") == 0){
                for (char& c : data) {
                    if (c == '@' || c == ':' || c == '-' || c == '>') 
                        c = ' ';
                }
    
                std::istringstream iss(data);
                std::string source, s_host, s_port, target, t_host, t_port;
    
                iss >> source >> s_host >> s_port >> target >> t_host >> t_port;

                list_and_push_files(source,s_host, std::stoi(s_port), target, t_host, std::stoi(t_port));
                pthread_cond_broadcast(&dirpairs_not_empty);

            } else if(strcmp(cmd, "shutdown") == 0){
                shutdown_flag = 1;
                pthread_cond_broadcast(&dirpairs_not_empty);
                pthread_cond_broadcast(&not_full);
                pthread_cond_broadcast(&not_empty);
                break;
            }
            
        }

        close(newsock);
    }

    close(sock);
    pthread_exit(NULL);
    return NULL;
}