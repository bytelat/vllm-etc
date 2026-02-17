#include <iostream>
#include <string>
#include <chrono>
#include <cstring>
#include <zmq.h>
#include <assert.h>
#include <unistd.h>
#include "concurrentqueue.h"

using namespace std;
using moodycamel::ConcurrentQueue;
//using namespace zmq;

const char* SOCKET_ROUTER_PATH = "ipc:///tmp/zmq_router.sock";
const char* SOCKET_PULL_PATH = "ipc:///tmp/zmq_push.sock";

enum Mode { 
    FRONT_END, 
    CORE_ENGINE 
};

struct Msg {
    uint32_t size;
    char data[1];
};

struct params_t {
    Mode mode;
    size_t batch_size;
    size_t num_batches;
    size_t message_size;
    
    void reset() {
        mode = FRONT_END;
        batch_size = 0;
        message_size = 0;
    };
};

Mode parse_input(int argc, char* argv[], params_t& params) {
    if (argc < 5) {
        cout << "Usage: " << argv[0] << " [fe|ce] [-b num_batchs -m message_size -c batch_size]" << endl;
        exit(1);
    }
    string mode = argv[1];
    
    // Check for -i counter option
    for (int i = 2; i < argc; i++) {
        string arg = argv[i];
        if (arg == "-c" && i + 1 < argc) {
            params.batch_size = stoi(argv[i + 1]);
            i++; // Skip next argument since we processed it
        }
        if (arg == "-m" && i + 1 < argc) {
            params.message_size = stoi(argv[i + 1]);
            i++; // Skip next argument since we processed it
        }
        if (arg == "-b" && i + 1 < argc) {
            params.num_batches = stoi(argv[i + 1]);
            i++; // Skip next argument since we processed it
        }
    }
    
    if (mode == "fe") {
        params.mode = FRONT_END;
        return FRONT_END;
    } else if (mode == "ce") {
        params.mode = CORE_ENGINE;
        return CORE_ENGINE;
    } else {
        cout << "Invalid mode: " << mode << endl;
        exit(1);
    }
}

void core_engine_reader_thread(void* dealer, ConcurrentQueue<Msg*>* in_queue, std::atomic<bool>* running) {

    while (running->load()) {

        zmq_msg_t msg;
        
        zmq_msg_init(&msg);

        //zmq_msg_recv(&msg, dealer, 0);
        if (zmq_msg_recv(&msg, dealer, ZMQ_DONTWAIT) == -1) { 
            zmq_msg_close(&msg); 
        //    continue; 
        } else {
            int msg_size = zmq_msg_size(&msg);
            Msg* message =  (Msg*)malloc(msg_size);
            message->size = msg_size;
            memcpy(message, zmq_msg_data(&msg), msg_size);
            /*
            printf("Reader thread: received message %d %s\n", 
                    msg_size, 
                    (char*)message->data);        
                    */
            in_queue->enqueue(message);
            zmq_msg_close(&msg);
        }
    }
    printf("Reader thread: exiting...\n");
}

void core_engine_writer_thread(void* push, ConcurrentQueue<Msg*>* out_queue, std::atomic<bool>* running) {
    Msg* message = nullptr;
    
    while (running->load()) {   
        if (out_queue->try_dequeue(message)) {
            /*
            printf("Writer thread: send message to PUSH %d %s...\n", message->size, message->data);
            */
            if( (zmq_send(push, message, message->size, ZMQ_DONTWAIT)) == -1) {
                printf("Writer thread: failed to send message to PUSH %s...\n", message->data);
            } 
            free(message);
        } else {
            std::this_thread::sleep_for(std::chrono::microseconds(5));    
        }
    }
    printf("Writer thread: exiting...\n");
}

int core_engine(params_t* params) {
    int counter = 0;
    std::atomic<bool> running(true);
    //char* message = new char[params->message_size];
    printf("Starting core engine...\n");
    void *ctx = zmq_ctx_new();
    //void *responder = zmq_socket(ctx, ZMQ_REP);
    void* dealer = zmq_socket(ctx, ZMQ_DEALER);

    zmq_connect(dealer, SOCKET_ROUTER_PATH);
    printf("CE DEALER: connected to ROUTER...\n");

    // PUSH SOCKET
    void* push = zmq_socket(ctx, ZMQ_PUSH);
    zmq_connect(push, SOCKET_PULL_PATH);
    printf("CE DEALER: connected to PUSH...\n");

    const char* hand_shake_msg = "Hand Shake";
    zmq_send(dealer, hand_shake_msg, strlen(hand_shake_msg), 0);
    printf("CE DEALER: sent hand shake message...\n");

    ConcurrentQueue<Msg*> in_queue;
    ConcurrentQueue<Msg*> out_queue;

    std::thread reader(core_engine_reader_thread, dealer, &in_queue, &running);
    std::thread writer(core_engine_writer_thread, push, &out_queue, &running);
    
   // reader.detach();
    //writer.detach();
    //int rc = zmq_bind(responder, SOCKET_PATH);
    //assert(rc == 0);
    int num_batches = 0;
    while(num_batches < params->num_batches) {
        // MAIN THREAD: process N messages 
        for (int i = 0; i < (int)params->batch_size; i++) 
        { 
            Msg* m = nullptr; 
            // Wait for message from reader thread 
            while (!in_queue.try_dequeue(m)) { 
                std::this_thread::sleep_for(std::chrono::microseconds(1)); 
            } 
            /*
            printf("MAIN THREAD: received from DEALER: %.*s\n", (int)m->size, m->data); 
            */
            // Here you can modify/process m->data if you want 
            // For now, just forward it to writer thread 
            out_queue.enqueue(m); 
        }
        num_batches++;
    }
   
    std::this_thread::sleep_for(std::chrono::microseconds(1000)); 
    running.store(false);
    reader.join();
    writer.join();
    zmq_close(dealer);
    zmq_close(push);
    zmq_ctx_destroy(ctx);   
    //delete[] message;
    return 0;
}

int front_end(params_t* params) {
    int rc = 0;
    zmq_msg_t identity; 
    zmq_msg_t out_id;
    zmq_msg_t empty; 
    zmq_msg_t body;

    //char *message = new char[params->message_size];
   
    void *ctx = zmq_ctx_new();

    printf("Starting front end...\n");
    void *router = zmq_socket(ctx, ZMQ_ROUTER);
    assert( (rc = zmq_bind(router, SOCKET_ROUTER_PATH)) == 0);
    printf("FE ROUTER: bound to socket %s..\n", SOCKET_ROUTER_PATH);
    //zmq_connect(router, SOCKET_PATH);
     

    void *pull = zmq_socket(ctx, ZMQ_PULL);
    assert( (rc = zmq_bind(pull, SOCKET_PULL_PATH)) == 0);
    printf("FE ROUTER: bound to socket %s..\n", SOCKET_PULL_PATH);

    zmq_msg_init(&identity); 
    zmq_msg_recv(&identity, router, 0);

   
    zmq_msg_init(&body); 
    zmq_msg_recv(&body, router, 0);

    printf("FE ROUTER: router hand shake from dealer: %.*s\n", 
        (int)zmq_msg_size(&body), 
        (char*)zmq_msg_data(&body));
    /*
    zmq_msg_init_size(&out_id, zmq_msg_size(&identity)); 
    memcpy(zmq_msg_data(&out_id), 
            zmq_msg_data(&identity), 
            zmq_msg_size(&identity));*/
    size_t id_size = zmq_msg_size(&identity);
    std::string id((char*)zmq_msg_data(&identity), id_size);

    zmq_msg_close(&identity);
    zmq_msg_close(&body);
    
    Msg* msg;
    char* buffer = new char[params->message_size + sizeof(uint32_t)];
    msg = (Msg*)buffer;

    auto start_time = std::chrono::high_resolution_clock::now();
    
    int num_batches = 0;
    while(num_batches < params->num_batches) {
        for (int i = 0; i < params->batch_size; i++) {
            zmq_pollitem_t items[] = { 
                { router, 0, ZMQ_POLLOUT, 0 } 
            }; 

            zmq_poll(items, 1, -1);

            if(items[0].revents & ZMQ_POLLOUT) {

                zmq_send(router, id.data(), id.size(), ZMQ_SNDMORE);
                memset(buffer, 0, params->message_size + sizeof(uint32_t));
                snprintf(msg->data, params->message_size, "Message %d", i);
                //size_t len = strlen(msg->data) + 1;
                msg->size = params->message_size + sizeof(uint32_t);
                zmq_send(router, msg, msg->size, 0);
                /*printf("FE ROUTER: sent message to dealer: %d %s\n", msg->size, msg->data);*/
           
            }

        }
    
        for (int i = 0; i < params->batch_size; i++) {

            zmq_msg_t msg;
            zmq_msg_init(&msg);
        
        //zmq_send(router, message, params->message_size, 0);
           
            zmq_msg_recv(&msg, pull, 0 /*flags*/);
            Msg* ipc_msg = (Msg*)zmq_msg_data(&msg);
            /*
            printf("FE ROUTER: received back from DEALER: %d %s\n", 
                ipc_msg->size, 
                (char*)ipc_msg->data);
            */
            zmq_msg_close(&msg);
        }
        num_batches++;
    }

    auto end_time = std::chrono::high_resolution_clock::now();
    auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
    printf("Loop execution time: %ld ms batch size: %ld num batches: %ld\n", 
        elapsed_ms, 
        params->batch_size, params->num_batches);
 
    zmq_msg_close(&out_id);
    zmq_close(router);
    zmq_close(pull);
    zmq_ctx_destroy(ctx);
    delete[] buffer;
    //delete[] message;

    return 0;
}

int main(int argc, char* argv[]) {
    params_t params;

    params.reset();
    switch(parse_input(argc, argv, params)) {
        case FRONT_END:
            front_end(&params);
            break;
        case CORE_ENGINE:
            core_engine(&params);
            break;
    }

    return 0;
}