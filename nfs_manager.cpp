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
// global για να χρησιμοποιω για write
int newsock = -1;

char *manager_log;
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
    manager_log = NULL;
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
    pthread_cond_init(&dirpairs_not_empty, NULL); // condition var για να ειδοποιήσει τον Producer οτι υπαρχουν νέα jobs στο DirPairs queue

    pthread_t produc, consumers[bufferSize], socket_thread;

    // Δημιουργια thread pool
    pthread_create(&produc, NULL, producer, (void*)config_file);
    for (int i = 0; i < bufferSize; ++i)
        pthread_create(&consumers[i], NULL, worker, NULL);
    // thread για την επικοινωνία με console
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

        // χωριζω το ζευγος στους ενδιαμεσους του χαρακτήρες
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

    // χρηση END για να δηλωνω το τελος της εντολής (πιο χρησιμο στο PUSH)
    fprintf(sock_fp, "%s", buf);
    fprintf(sock_fp, "END\n");
    fflush(sock_fp);

    FILE *file = fopen(manager_log, "a");
    if(file == NULL){
        perror("opening file");
        exit(1);
    }

    DirPair dp;
    while (fgets(buffer, sizeof(buffer), sock_fp)) {
        
        if (strcmp(buffer, ".\n") == 0 || strcmp(buffer, ".") == 0) {
            break;
        } else {
            buffer[strcspn(buffer, "\n")] = '\0';
            dp.file = buffer;
            dp.source = source;
            dp.s_host = s_host;
            dp.s_port = s_port;
            dp.target = target;
            dp.t_host = t_host;
            dp.t_port = t_port;

            // Ελεγχος αν βρισκεται στην ουρα γαι την προσθηκη του
            bool found = false, inqueue = false;
            for (auto& dpList : DirPairList) {
                if (dp.file == dpList.file && dp.source == dpList.source && dp.s_host == dpList.s_host && dp.target == dpList.target && dp.t_host == dpList.t_host && dp.s_port == dpList.s_port && dp.t_port == dpList.t_port) {
                    found = true;
                    if (dpList.in_queue == 0) {
                        DirPairs.push(dp);
                        dpList.in_queue = 1;
                    } else inqueue = true;
                    break;
                }
            }
            if (!found) {
                DirPairInfo newDp {dp.file, dp.source, dp.s_host, dp.target, dp.t_host, dp.s_port, dp.t_port, 1};
                DirPairList.push_back(newDp);
                DirPairs.push(dp);
            }

            time_t cmd_time;
            time(&cmd_time);
            char formatted[1024];
            std::tm* timeinfo = std::localtime(&cmd_time);
            std::strftime(formatted, sizeof(formatted), "[%Y-%m-%d %H:%M:%S]", timeinfo);
            char log[2048] = "";
            if (newsock != -1) {
                if(inqueue){    
                    snprintf(log, sizeof(log), "%s Already in queue: %s/%s@%s:%d\n", formatted, dp.source.c_str(), dp.file.c_str(), dp.s_host.c_str(), dp.s_port);
                    write(newsock, log, strlen(log));
                } else {
                    snprintf(log, sizeof(log), "%s Added file: %s/%s@%s:%d -> %s/%s@%s:%d\n", formatted, dp.source.c_str(), dp.file.c_str(), dp.s_host.c_str(), dp.s_port, dp.target.c_str(), dp.file.c_str(), dp.t_host.c_str(), dp.t_port);
                    write(newsock, log, strlen(log));
                    printf("%s", log);
    
                }
                fprintf(file, "%s", log);
                fflush(file);
            }
        }
    }
    fclose(file);
    fclose(sock_fp);
}

void *worker(void *ptr){ // Ο consumer function του thread pool 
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

        dp = DirPairQueue.front(); 
        DirPairQueue.pop(); // κανει pop απο την ουρα για να ακολουθησει η διαδικασια του PULL / PUSH

        bool inqueue = false;
        for (auto& dpList : DirPairList) {
            if (dp.file == dpList.file && dp.source == dpList.source && dp.s_host == dpList.s_host && dp.target == dpList.target && dp.t_host == dpList.t_host && dp.s_port == dpList.s_port && dp.t_port == dpList.t_port && dpList.in_queue == 1) {
                inqueue = true;
                dpList.in_queue = 0;
                break;
            }
        }

        pthread_cond_signal(&not_full);
        pthread_mutex_unlock(&mutex);

        if(!inqueue) continue;

        int sock, i;
        char buf[1024];
        char buffer[1024];
        FILE *sock_fp;
        
        // για συνδεση με source (για PULL)
        sock = create_socket(dp.s_host, dp.s_port);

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
        char error_buf[1024] = "", error_buf_push[1024] = "";
        int error_count_pull = 0, error_count_push, total_bytes_pull = 0, total_bytes_push = 0;
        char result[64] = "SUCCESS";
        char details[1024] = "";

        FILE *file = fopen(manager_log, "a");
        if(file == NULL){
            perror("opening file");
            exit(1);
        }

        while (bytes_read < data_size_int) {
            int n = read(sock, &ch, 1);
            if (n <= 0) {
                printf("Error: %s\n", strerror(errno));
                snprintf(error_buf, sizeof(error_buf), "%s", strerror(errno));
                error_count_pull++;
                break;
            }
            total_bytes_pull += n;

            temp[temp_len++] = ch;
            bytes_read++;
            // αν φτασει το όριο του chunk το στελνω με push
            if (temp_len == 1024) {
                snprintf(push_msg, sizeof(push_msg), "PUSH %s %d ", filepath.c_str(), temp_len);
                int n = write(push_sock, push_msg, strlen(push_msg));
                if (n == -1 || write(push_sock, temp, temp_len) == -1 || write(push_sock, "\nEND\n", 5) == -1) {
                    total_bytes_push = total_bytes_push + n + temp_len;
                    printf("Error: %s\n", strerror(errno));
                    snprintf(error_buf_push, sizeof(error_buf_push), "%s", strerror(errno));
                    error_count_push++;
                }
                temp_len = 0;
            }
        }
        // αν έχει μείνει chunk γινεται push
        if (temp_len > 0) {
            snprintf(push_msg, sizeof(push_msg), "PUSH %s %d ", filepath.c_str(), temp_len);
            int n = write(push_sock, push_msg, strlen(push_msg));
            if (n == -1 || write(push_sock, temp, temp_len) == -1 || write(push_sock, "\nEND\n", 5) == -1) {
                total_bytes_push = total_bytes_push + n + temp_len;
                printf("Error: %s\n", strerror(errno));
                snprintf(error_buf_push, sizeof(error_buf_push), "%s", strerror(errno));
                error_count_push++;
            }
        }
        close(sock);
        close(push_sock);

        snprintf(details, sizeof(details), "%d bytes pulled", total_bytes_pull);
        if(error_count_pull > 0) {
            snprintf(result, sizeof(result), "ERROR");
            snprintf(details, sizeof(details), "%s", error_buf);
        }
        time_t cmd_time;
        time(&cmd_time);
        char formatted[1024];
        std::tm* timeinfo = std::localtime(&cmd_time);
        std::strftime(formatted, sizeof(formatted), "[%Y-%m-%d %H:%M:%S]", timeinfo);
        char log[4096] = "";
        snprintf(log, sizeof(log), "%s [%s/%s@%s:%d] [%s/%s@%s:%d] [%lu] [%s] [%s]\n", formatted, dp.source.c_str(), dp.file.c_str(),dp.s_host.c_str(), dp.s_port, dp.target.c_str(), dp.file.c_str(), dp.t_host.c_str(), dp.t_port, (unsigned long)pthread_self(), result, details);
        fprintf(file, "%s", log);
        fflush(file);

        char result_push[64] = "SUCCESS";
        char details_push[1024] = "";
        snprintf(details_push, sizeof(details_push), "%d bytes pushed", total_bytes_pull);
        if(error_count_pull > 0) {
            snprintf(result_push, sizeof(result_push), "ERROR");
            snprintf(details_push, sizeof(details_push), "%s", error_buf_push);
        }

        time(&cmd_time);
        timeinfo = std::localtime(&cmd_time);
        std::strftime(formatted, sizeof(formatted), "[%Y-%m-%d %H:%M:%S]", timeinfo);
        snprintf(log, sizeof(log), "%s [%s/%s@%s:%d] [%s/%s@%s:%d] [%lu] [%s] [%s]\n", formatted, dp.source.c_str(), dp.file.c_str(),dp.s_host.c_str(), dp.s_port, dp.target.c_str(), dp.file.c_str(), dp.t_host.c_str(), dp.t_port, (unsigned long)pthread_self(), result_push, details_push);
        fprintf(file, "%s", log);
        fflush(file);
        fclose(file);
    }
    return NULL;
}

void* producer(void* arg) { 
    char* config_file = (char*)arg;

    read_config_file(config_file); // διαβαζει το config

    pthread_mutex_lock(&mutex);
    while (!shutdown_flag) {
        while (DirPairs.empty() && !shutdown_flag)
            pthread_cond_wait(&dirpairs_not_empty, &mutex); // περιμενει να μπει νέο job στο γενικό queue (DirPairs) για να συνεχισει
        if (shutdown_flag) {
            time_t cmd_time;
            time(&cmd_time);
            char formatted[1024];
            std::tm* timeinfo = std::localtime(&cmd_time);
            std::strftime(formatted, sizeof(formatted), "[%Y-%m-%d %H:%M:%S]", timeinfo);
            char log[2048] = "";    
            snprintf(log, sizeof(log), "%s Processing remaining queued tasks.\n", formatted);
            write(newsock, log, strlen(log));
            printf("%s", log);
            break;
        }
        while (DirPairQueue.size() >= bufferSize)
            pthread_cond_wait(&not_full, &mutex);
        
        DirPair dp = DirPairs.front();
        DirPairs.pop();

        for (auto& dpList : DirPairList) {
            if(dp.file == dpList.file && dp.source == dpList.source && dp.s_host == dpList.s_host && dp.target == dpList.target && dp.t_host == dpList.t_host && dp.s_port == dpList.s_port && dp.t_port == dpList.t_port){
                dpList.in_queue = 1;
                break;
            }
        }

        DirPairQueue.push(dp);
        pthread_cond_signal(&not_empty);
    }
    done = true;
    pthread_cond_broadcast(&not_empty); // για τους consumers
    pthread_mutex_unlock(&mutex);

    time_t cmd_time;
    time(&cmd_time);
    char formatted[1024];
    std::tm* timeinfo = std::localtime(&cmd_time);
    std::strftime(formatted, sizeof(formatted), "[%Y-%m-%d %H:%M:%S]", timeinfo);
    char log[2048] = "";    
    snprintf(log, sizeof(log), "%s Manager shutdown complete.\n", formatted);
    write(newsock, log, strlen(log));
    printf("%s", log);

    pthread_exit(NULL);
}

void *console_command_receiver(void *port){
    int port_number = *(int *)port;
    int sock;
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

    while (1) {

        if (shutdown_flag) {
            break;
        }
        if ((newsock = accept(sock, clientptr, &clientlen)) < 0)
            perror_exit("accept");

        printf("Console connected\n");
        FILE *file = fopen(manager_log, "a");
        if(file == NULL){
            perror("opening file");
            exit(1);
        }

        char buffer[512];
        ssize_t n;
        while ((n = read(newsock, buffer, sizeof(buffer)-1)) > 0) {
            buffer[n] = '\0';

            buffer[strcspn(buffer, "\n")] = '\0';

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

                time_t cmd_time;
                time(&cmd_time);
                char formatted[1024];
                std::tm* timeinfo = std::localtime(&cmd_time);
                std::strftime(formatted, sizeof(formatted), "[%Y-%m-%d %H:%M:%S]", timeinfo);
                char log[2048] = "";
                snprintf(log, sizeof(log), "%s Command add %s@%s:%d -> %s@%s:%d\n", formatted, source.c_str(), s_host.c_str(), std::stoi(s_port), target.c_str(), t_host.c_str(), std::stoi(t_port));
                fprintf(file, "%s", log);
                fflush(file);
                list_and_push_files(source,s_host, std::stoi(s_port), target, t_host, std::stoi(t_port));
                pthread_cond_broadcast(&dirpairs_not_empty);
            } else if (strcmp(cmd, "cancel") == 0){
                int count = 0;
                bool found = false;
                DirPairInfo* dp = nullptr;
                for (auto& dpList : DirPairList) { // αναζητηση για το directory
                    if(data == dpList.source){
                        dpList.in_queue = 0;
                        count++;
                        found = true;
                        dp = &dpList;
                        break;
                    }
                }
                time_t cmd_time;
                time(&cmd_time);
                char formatted[1024];
                std::tm* timeinfo = std::localtime(&cmd_time);
                std::strftime(formatted, sizeof(formatted), "[%Y-%m-%d %H:%M:%S]", timeinfo);
                char log[2048] = "";
                snprintf(log, sizeof(log), "%s Command cancel %s\n", formatted, data.c_str());
                fprintf(file, "%s", log);
                fflush(file); 
                if(!found) continue;
                if(!count){
                    snprintf(log, sizeof(log), "%s Synchronization stopped for %s@%s:%d\n", formatted, dp->source.c_str(), dp->s_host.c_str(), dp->s_port);
                    write(newsock, log, strlen(log));
                    printf("%s", log);
                    fprintf(file, "%s", log);
                    fflush(file);
                } else {
                    snprintf(log, sizeof(log), "%s Directory not being synchronized: %s@%s:%d\n", formatted, dp->source.c_str(), dp->s_host.c_str(), dp->s_port);
                    write(newsock, log, strlen(log));
                    printf("%s", log);
                }
            } else if(strcmp(cmd, "shutdown") == 0){
                time_t cmd_time;
                time(&cmd_time);
                char formatted[1024];
                std::tm* timeinfo = std::localtime(&cmd_time);
                std::strftime(formatted, sizeof(formatted), "[%Y-%m-%d %H:%M:%S]", timeinfo);
                char log[4096] = "";    
                snprintf(log, sizeof(log), "%s Command shutdown\n", formatted);
                fprintf(file, "%s", log);
                fflush(file);
                snprintf(log, sizeof(log), "%s Shutting down manager...\n%s Waiting for all active workers to finish.\n", formatted, formatted);
                write(newsock, log, strlen(log));
                printf("%s", log);

                shutdown_flag = 1;
                pthread_cond_broadcast(&dirpairs_not_empty);
                pthread_cond_broadcast(&not_full);
                pthread_cond_broadcast(&not_empty);
                break;
            }
            
        }
        fclose(file);
        close(newsock);
    }

    close(sock);
    pthread_exit(NULL);
    return NULL;
}