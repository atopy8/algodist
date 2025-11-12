#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/time.h>
#include <errno.h>

#define BASE_PORT 9000
#define MAX_PROCESSES 32
#define MAX_INSTRUCTIONS 1000

// Message types
typedef enum { MSG_REQ = 0, MSG_ACK = 1, MSG_REL = 2 } MsgType;

typedef struct {
    MsgType type;
    int timestamp;
    int process_id;
} Message;

typedef struct {
    int timestamp;
    int process_id;
} Request;

typedef struct {
    Request requests[MAX_INSTRUCTIONS];
    int size;
} RequestQueue;

typedef struct {
    char type[10];  // "Lock" or "Wait"
    int arg;        // duration for Lock, process_id for Wait
} Instruction;

typedef struct {
    int process_id;
    int num_processes;
    int sockets[MAX_PROCESSES];
    
    int lamport_clock;
    pthread_mutex_t clock_mutex;
    
    RequestQueue queue;
    pthread_mutex_t queue_mutex;
    
    int ack_timestamps[MAX_PROCESSES];
    pthread_mutex_t ack_mutex;
    
    int my_request_time;
    int has_lock;
    pthread_mutex_t lock_mutex;
    pthread_cond_t lock_cond;
    
    Instruction instructions[MAX_INSTRUCTIONS];
    int instruction_count;
    int current_instruction;
    
    int total_locks;
    int completed_locks;
    int release_count;
    
    pthread_mutex_t state_mutex;
} ProcessState;

// Lamport Clock functions
int lc_tick(ProcessState* state) {
    pthread_mutex_lock(&state->clock_mutex);
    state->lamport_clock++;
    int result = state->lamport_clock;
    pthread_mutex_unlock(&state->clock_mutex);
    return result;
}

int lc_update(ProcessState* state, int received_time) {
    pthread_mutex_lock(&state->clock_mutex);
    if (received_time > state->lamport_clock)
        state->lamport_clock = received_time;
    state->lamport_clock++;
    int result = state->lamport_clock;
    pthread_mutex_unlock(&state->clock_mutex);
    return result;
}

int lc_get(ProcessState* state) {
    pthread_mutex_lock(&state->clock_mutex);
    int result = state->lamport_clock;
    pthread_mutex_unlock(&state->clock_mutex);
    return result;
}

// Request Queue functions (min-heap based on total order)
int compare_requests(Request a, Request b) {
    if (a.timestamp != b.timestamp)
        return a.timestamp < b.timestamp;
    return a.process_id < b.process_id;
}

void queue_insert(RequestQueue* q, Request req) {
    q->requests[q->size++] = req;
    
    // Bubble up
    int i = q->size - 1;
    while (i > 0) {
        int parent = (i - 1) / 2;
        if (compare_requests(q->requests[i], q->requests[parent])) {
            Request tmp = q->requests[i];
            q->requests[i] = q->requests[parent];
            q->requests[parent] = tmp;
            i = parent;
        } else {
            break;
        }
    }
}

Request queue_peek(RequestQueue* q) {
    return q->requests[0];
}

void queue_remove(RequestQueue* q, int timestamp, int process_id) {
    int idx = -1;
    for (int i = 0; i < q->size; i++) {
        if (q->requests[i].timestamp == timestamp && 
            q->requests[i].process_id == process_id) {
            idx = i;
            break;
        }
    }
    
    if (idx == -1) return;
    
    q->requests[idx] = q->requests[--q->size];
    
    // Re-heapify
    while (1) {
        int smallest = idx;
        int left = 2 * idx + 1;
        int right = 2 * idx + 2;
        
        if (left < q->size && compare_requests(q->requests[left], q->requests[smallest]))
            smallest = left;
        if (right < q->size && compare_requests(q->requests[right], q->requests[smallest]))
            smallest = right;
        
        if (smallest != idx) {
            Request tmp = q->requests[idx];
            q->requests[idx] = q->requests[smallest];
            q->requests[smallest] = tmp;
            idx = smallest;
        } else {
            break;
        }
    }
}

// Network functions
void broadcast_message(ProcessState* state, Message* msg) {
    for (int i = 0; i < state->num_processes; i++) {
        if (i != state->process_id && state->sockets[i] != -1) {
            send(state->sockets[i], msg, sizeof(Message), 0);
        }
    }
}

void send_message(ProcessState* state, int peer, Message* msg) {
    if (state->sockets[peer] != -1) {
        send(state->sockets[peer], msg, sizeof(Message), 0);
    }
}

// Lock algorithm
int can_grant_lock(ProcessState* state) {
    pthread_mutex_lock(&state->queue_mutex);
    
    if (state->queue.size == 0) {
        pthread_mutex_unlock(&state->queue_mutex);
        return 0;
    }
    
    Request head = queue_peek(&state->queue);
    
    if (head.process_id != state->process_id || head.timestamp != state->my_request_time) {
        pthread_mutex_unlock(&state->queue_mutex);
        return 0;
    }
    
    pthread_mutex_unlock(&state->queue_mutex);
    
    // Check if we have acks from all processes with timestamp >= my_request_time
    pthread_mutex_lock(&state->ack_mutex);
    for (int i = 0; i < state->num_processes; i++) {
        if (i != state->process_id) {
            if (state->ack_timestamps[i] < state->my_request_time) {
                pthread_mutex_unlock(&state->ack_mutex);
                return 0;
            }
        }
    }
    pthread_mutex_unlock(&state->ack_mutex);
    
    return 1;
}

void request_lock(ProcessState* state) {
    pthread_mutex_lock(&state->lock_mutex);
    
    int timestamp = lc_tick(state);
    state->my_request_time = timestamp;
    
    Request req = {timestamp, state->process_id};
    
    pthread_mutex_lock(&state->queue_mutex);
    queue_insert(&state->queue, req);
    pthread_mutex_unlock(&state->queue_mutex);
    
    Message msg = {MSG_REQ, timestamp, state->process_id};
    broadcast_message(state, &msg);
    
    while (!can_grant_lock(state)) {
        pthread_cond_wait(&state->lock_cond, &state->lock_mutex);
    }
    
    state->has_lock = 1;
    pthread_mutex_unlock(&state->lock_mutex);
}

void release_lock(ProcessState* state) {
    pthread_mutex_lock(&state->lock_mutex);
    
    int timestamp = lc_tick(state);
    
    pthread_mutex_lock(&state->queue_mutex);
    queue_remove(&state->queue, state->my_request_time, state->process_id);
    pthread_mutex_unlock(&state->queue_mutex);
    
    state->has_lock = 0;
    state->my_request_time = -1;
    
    Message msg = {MSG_REL, timestamp, state->process_id};
    broadcast_message(state, &msg);
    
    pthread_mutex_unlock(&state->lock_mutex);
}

void handle_message(ProcessState* state, Message* msg) {
    lc_update(state, msg->timestamp);
    
    if (msg->type == MSG_REQ) {
        Request req = {msg->timestamp, msg->process_id};
        
        pthread_mutex_lock(&state->queue_mutex);
        queue_insert(&state->queue, req);
        pthread_mutex_unlock(&state->queue_mutex);
        
        int ack_time = lc_tick(state);
        Message ack = {MSG_ACK, ack_time, state->process_id};
        send_message(state, msg->process_id, &ack);
        
        pthread_cond_broadcast(&state->lock_cond);
        
    } else if (msg->type == MSG_ACK) {
        pthread_mutex_lock(&state->ack_mutex);
        if (msg->timestamp > state->ack_timestamps[msg->process_id]) {
            state->ack_timestamps[msg->process_id] = msg->timestamp;
        }
        pthread_mutex_unlock(&state->ack_mutex);
        
        pthread_cond_broadcast(&state->lock_cond);
        
    } else if (msg->type == MSG_REL) {
        pthread_mutex_lock(&state->queue_mutex);
        queue_remove(&state->queue, msg->timestamp - 1, msg->process_id);
        pthread_mutex_unlock(&state->queue_mutex);
        
        pthread_mutex_lock(&state->state_mutex);
        state->release_count++;
        pthread_mutex_unlock(&state->state_mutex);
        
        pthread_cond_broadcast(&state->lock_cond);
    }
}

void* receiver_thread(void* arg) {
    ProcessState* state = (ProcessState*)arg;
    
    while (1) {
        fd_set read_fds;
        FD_ZERO(&read_fds);
        int max_fd = -1;
        
        for (int i = 0; i < state->num_processes; i++) {
            if (i != state->process_id && state->sockets[i] != -1) {
                FD_SET(state->sockets[i], &read_fds);
                if (state->sockets[i] > max_fd)
                    max_fd = state->sockets[i];
            }
        }
        
        if (max_fd == -1) break;
        
        struct timeval tv;
        tv.tv_sec = 0;
        tv.tv_usec = 10000;
        
        int activity = select(max_fd + 1, &read_fds, NULL, NULL, &tv);
        
        if (activity > 0) {
            for (int i = 0; i < state->num_processes; i++) {
                if (i != state->process_id && state->sockets[i] != -1 && 
                    FD_ISSET(state->sockets[i], &read_fds)) {
                    Message msg;
                    int n = recv(state->sockets[i], &msg, sizeof(Message), 0);
                    if (n > 0) {
                        handle_message(state, &msg);
                    }
                }
            }
        }
        
        pthread_mutex_lock(&state->state_mutex);
        int should_exit = (state->release_count >= state->total_locks);
        pthread_mutex_unlock(&state->state_mutex);
        
        if (should_exit) break;
    }
    
    return NULL;
}

void setup_connections(ProcessState* state) {
    // Create server socket
    int server_sock = socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1;
    setsockopt(server_sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    
    struct sockaddr_in addr;
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(BASE_PORT + state->process_id);
    
    bind(server_sock, (struct sockaddr*)&addr, sizeof(addr));
    listen(server_sock, state->num_processes);
    
    // Accept connections from lower-id processes
    for (int i = 0; i < state->process_id; i++) {
        int client_sock = accept(server_sock, NULL, NULL);
        int peer_id;
        recv(client_sock, &peer_id, sizeof(peer_id), 0);
        state->sockets[peer_id] = client_sock;
    }
    
    // Connect to higher-id processes
    for (int i = state->process_id + 1; i < state->num_processes; i++) {
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        struct sockaddr_in peer_addr;
        peer_addr.sin_family = AF_INET;
        peer_addr.sin_addr.s_addr = inet_addr("127.0.0.1");
        peer_addr.sin_port = htons(BASE_PORT + i);
        
        while (connect(sock, (struct sockaddr*)&peer_addr, sizeof(peer_addr)) < 0) {
            usleep(10000);
        }
        
        send(sock, &state->process_id, sizeof(state->process_id), 0);
        state->sockets[i] = sock;
    }
    
    close(server_sock);
}

void parse_input_file(const char* filename, ProcessState* state) {
    FILE* f = fopen(filename, "r");
    if (!f) {
        perror("fopen");
        exit(1);
    }
    
    int n;
    fscanf(f, "%d", &n);
    state->num_processes = n;
    
    state->instruction_count = 0;
    state->total_locks = 0;
    
    int pid;
    char cmd[10];
    int arg;
    
    while (fscanf(f, "%d %s %d", &pid, cmd, &arg) == 3) {
        if (pid == state->process_id) {
            Instruction inst;
            strcpy(inst.type, cmd);
            inst.arg = arg;
            state->instructions[state->instruction_count++] = inst;
            
            if (strcmp(cmd, "Lock") == 0) {
                state->total_locks++;
            }
        } else if (strcmp(cmd, "Lock") == 0) {
            state->total_locks++;
        }
    }
    
    fclose(f);
}

void execute_critical_section(int process_id, int duration) {
    char cmd[256];
    snprintf(cmd, sizeof(cmd), "./critical %d %d", process_id, duration);
    system(cmd);
}

int check_wait_condition(ProcessState* state, int wait_for_pid) {
    // Count how many locks the wait_for_pid process should have completed
    FILE* f = fopen("log.txt", "r");
    if (!f) return 0;
    
    int count = 0;
    char line[256];
    while (fgets(line, sizeof(line), f)) {
        int pid;
        if (sscanf(line, "[Process %d]", &pid) == 1 && pid == wait_for_pid) {
            if (strstr(line, "Lock released")) {
                count++;
            }
        }
    }
    fclose(f);
    
    return count > 0;
}

int main(int argc, char* argv[]) {
    if (argc != 3) {
        fprintf(stderr, "Usage: %s <process_id> <input_file>\n", argv[0]);
        return 1;
    }
    
    ProcessState state;
    memset(&state, 0, sizeof(state));
    
    state.process_id = atoi(argv[1]);
    state.lamport_clock = 0;
    state.my_request_time = -1;
    state.has_lock = 0;
    state.current_instruction = 0;
    state.completed_locks = 0;
    state.release_count = 0;
    
    for (int i = 0; i < MAX_PROCESSES; i++) {
        state.sockets[i] = -1;
        state.ack_timestamps[i] = 0;
    }
    
    pthread_mutex_init(&state.clock_mutex, NULL);
    pthread_mutex_init(&state.queue_mutex, NULL);
    pthread_mutex_init(&state.ack_mutex, NULL);
    pthread_mutex_init(&state.lock_mutex, NULL);
    pthread_mutex_init(&state.state_mutex, NULL);
    pthread_cond_init(&state.lock_cond, NULL);
    
    parse_input_file(argv[2], &state);
    setup_connections(&state);
    
    pthread_t receiver;
    pthread_create(&receiver, NULL, receiver_thread, &state);
    
    // Execute instructions
    for (int i = 0; i < state.instruction_count; i++) {
        Instruction inst = state.instructions[i];
        
        if (strcmp(inst.type, "Wait") == 0) {
            while (!check_wait_condition(&state, inst.arg)) {
                usleep(10000);
            }
        } else if (strcmp(inst.type, "Lock") == 0) {
            request_lock(&state);
            execute_critical_section(state.process_id, inst.arg);
            release_lock(&state);
            
            pthread_mutex_lock(&state.state_mutex);
            state.completed_locks++;
            pthread_mutex_unlock(&state.state_mutex);
        }
    }
    
    pthread_join(receiver, NULL);
    
    for (int i = 0; i < state.num_processes; i++) {
        if (state.sockets[i] != -1) {
            close(state.sockets[i]);
        }
    }
    
    pthread_mutex_destroy(&state.clock_mutex);
    pthread_mutex_destroy(&state.queue_mutex);
    pthread_mutex_destroy(&state.ack_mutex);
    pthread_mutex_destroy(&state.lock_mutex);
    pthread_mutex_destroy(&state.state_mutex);
    pthread_cond_destroy(&state.lock_cond);
    
    return 0;
}