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

void perror_exit(std::string message);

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

    int sock, i;
    char buf[1024];
    char buffer[1024];
    FILE *sock_fp;
    std::string hostip = "linux14.di.uoa.gr";
    struct sockaddr_in server;
    struct sockaddr *serverptr = (struct sockaddr*)&server;
    struct hostent *rem;

    // αρχικοποιηση socket
    if ((sock = socket(AF_INET, SOCK_STREAM, 0)) < 0)
    perror_exit("socket");

   if ((rem = gethostbyname(hostip.c_str())) == NULL) {
        perror("gethostbyname");
        exit(1);
    }

    server.sin_family = AF_INET;
    memcpy(&server.sin_addr, rem->h_addr, rem->h_length);
    server.sin_port = htons(port_number);

    if (connect(sock, serverptr, sizeof(server)) < 0)
        perror("connect");
    printf("Connecting - port: %d\n", port_number);

    // ***Χρησιμοποιησε σε thread ppool
    printf("Command: ");
    fgets(buf, sizeof(buf), stdin);

    if ((sock_fp = fdopen(sock, "r+")) == NULL)
        perror_exit("fdopen");

    fprintf(sock_fp, "%s", buf);
    fflush(sock_fp);
    int cur_len = 0;
    char partial_res[1024] = "";

    while (fgets(buffer, sizeof(buffer), sock_fp)) {
        // οταν βρισκει '.' θεωρεί τέλος res
        if (strcmp(buffer, ".\n") == 0 || strcmp(buffer, ".") == 0)
            break;
        int buf_len = strlen(buffer);
        
        // 'Ελεχος αν θα ξεπεραστεί το μεγεθος του buffer για να χωριστεί η παραλαβή του res
        if (cur_len + buf_len >= sizeof(partial_res) - 1) {
            printf("%s", partial_res);
            /*
                ***ΠΡΟΣΘΗΚΗ ΕΠΙΣΤΡΟΦΗΣ ΕΝΤΟΛΗΣ PUSH ΣΤΟΝ CLIENT
            */

            partial_res[0] = '\0';
            cur_len = 0;
        }

        strcat(partial_res, buffer);
        cur_len += buf_len;
    }

    printf("%s", partial_res);
    /*
        ***ΠΡΟΣΘΗΚΗ ΕΠΙΣΤΡΟΦΗΣ ΕΝΤΟΛΗΣ PUSH ΣΤΟΝ CLIENT
    */

    fclose(sock_fp);

    return 0;   
}

void perror_exit(std::string message) {
    perror(message.c_str());
    exit(EXIT_FAILURE);
}