#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <pthread.h>
#include <string.h>
#include <sys/types.h>
#include <sys/wait.h>

typedef enum message_type
{
    REQ, ACK, REL
} message_type_t;

typedef struct queue_message
{
    message_type_t type;
    int LC;
    int pid;
    struct queue_message *next;
} queue_message_t;

typedef struct process
{
    int pid;
    int LC;
    int N;
    int* sockets;
    queue_message_t *message_queue_head;
    queue_message_t *message_queue_tail;
} process_t;

void broadcast(process_t *process, message_type_t type) {

    for (int i = 0; i < process->N; i++) {
        queue_message_t *msg = malloc(sizeof(queue_message_t));
        msg->type = type;
        msg->LC = process->LC;
        msg->pid = process->pid;
        msg->next = NULL;
        send(process->sockets[i], msg, sizeof(message_type_t), 0);
    }
}

void send_message(process_t *process, int socket, message_type_t type) {
    queue_message_t *msg = malloc(sizeof(queue_message_t));
    msg->type = type;
    msg->LC = process->LC;
    msg->pid = process->pid;
    msg->next = NULL;
    send(socket, msg, sizeof(message_type_t), 0);
}

void add_message_to_queue(process_t *process, message_type_t type, int LC, int pid) {
    queue_message_t *new_message = malloc(sizeof(queue_message_t));
    new_message->type = type;
    new_message->LC = LC;
    new_message->pid = pid;
    new_message->next = NULL;

    if (process->message_queue_tail == NULL) {
        process->message_queue_head = new_message;
        process->message_queue_tail = new_message;
    } else {
        process->message_queue_tail->next = new_message;
        process->message_queue_tail = new_message;
    }
}



void delete_message_from_queue(process_t *process) {
    if (process->message_queue_head == NULL) {
        return;
    }

    queue_message_t *temp = process->message_queue_head;
    process->message_queue_head = process->message_queue_head->next;

    if (process->message_queue_head == NULL) {
        process->message_queue_tail = NULL;
    }

    free(temp);
} 


void* receiver_thread(void* arg) {
    process_t *process = (process_t*)arg;
    while (1) {
        for (int i = 0; i < process->N; i++) {
            if (i != process->pid) {
                queue_message_t msg;
                int n = recv(process->sockets[i], &msg, sizeof(queue_message_t), 0);
                if (n > 0) {
                    if (msg.type == REQ) {
                        add_message_to_queue(process, msg.type, msg.LC, msg.pid);
                    } else if (msg.type == REL){
                        delete_message_from_queue(process);
                    }
                    process->LC = (process->LC > msg.LC) ? process->LC + 1 : msg.LC + 1;

                }
            }
        }
    }
    return NULL;
}

int main(int argc, char *argv[]) {
    if (argc != 3) {
        fprintf(stderr, "Usage: %s <id> <filename>\n", argv[0]);
        return 1; 
    }

    const char *filename = argv[2];
    FILE *file = fopen(filename, "r");
    if (file == NULL) {
        perror("Error opening file");
        return 1; 
    }
    int N;
    if (fscanf(file, "%d\n", &N) != 1) {
        fprintf(stderr, "Invalid input file: missing N\n");
        fclose(file);
        return 1;
    }

    process_t* process = malloc(sizeof(process_t));
    process->pid = atoi(argv[1]); 
    process->LC = 0; 
    process->N = N;
    process->sockets = malloc(N * sizeof(int));
    process->message_queue_head = NULL; 
    process->message_queue_tail = NULL;

    pthread_t receiver;
    pthread_create(&receiver, NULL, receiver_thread, (void*)process);
    pthread_join(receiver, NULL);

    // parse instructions one by one
    while (1) {
        int pid_actor;
        char command[32];
        int wait_arg; // can be wait_time or pid_waiting
        int ret = fscanf(file, "%d %s %d", &pid_actor, command, &wait_arg);
        if (ret != 3) break; // EOF or malformed
        //printf("command 0 is %c\n, process id is %d and actor is %d \n", command[0], process->pid, pid_actor);
        if (command[0] == 'W') {
            int pid_waiting = wait_arg;
            if (pid_actor == process->pid) {
                
            }
        } 
        else if (command[0] == 'L') {
            int wait_time = wait_arg;

            if (pid_actor == process->pid) {
                //sending to all processes
                broadcast(process, REQ);
                //adding to its queue
                add_message_to_queue(process, REQ, process->LC, process->pid);
                // launch ./critical <pid> <wait_time>
                char pid_actor_str[16];
                char wait_time_str[16];
                snprintf(pid_actor_str, sizeof(pid_actor_str), "%d", pid_actor);
                snprintf(wait_time_str, sizeof(wait_time_str), "%d", wait_time);

                pid_t c = fork(); // fork pour lancer une commande et l'attendre
                if (c == -1) {
                    fprintf(stderr,"[pid %d] fork failed\n", process->pid);
                    return 1;
                } else if (c == 0) {
                    //printf("critical %d", process->pid);
                    execl("./critical", "./critical", pid_actor_str, wait_time_str, (char *)NULL);
                    return 0;
                } else {
                    int status;
                    waitpid(c, &status, 0);
                }
            }
        }
    }

    fclose(file);
    free(process);
    return 0;
}