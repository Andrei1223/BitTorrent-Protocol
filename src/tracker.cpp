#include "tracker.h"

char received_hashes[MAX_CHUNKS][HASH_SIZE];

swarm_entry swarm_sending_buffer[MAX_FILES];
packet request, response;
tracker_data t;

/*
    function that converts from a C char array into a C++ string
*/
string convert_to_string(char *chr) { return *new string(chr); }

/*
    function that reads all the hashes for each file that a client
    owns
*/
void process_data(packet *p, int sender_rank)
{
    // check for the corrent status
    if (p->status != INIT) {
        cout << "ERROR with initialization phase!\n";
        return ;
    }

    int num_files = p->misc;
    int num_segments;

    for (int i = 0; i < num_files; i++) {
        // wait for the filename and number of segments
        MPI_Recv((void *)p, PACKET_SIZE, MPI_CHAR, sender_rank, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

        if (p->status != INIT) {
            cout << "ERROR with initialization phase!\n";
            return ;
        }

        num_segments = p->misc;
        t.file_sizes.push_back(num_segments);

        // add the current client as seed for this file
        t.swarms[p->file_name].push_back(make_pair(sender_rank, SEED));

        // receive all the segments in order
        MPI_Recv((void *)received_hashes, HASH_SIZE * num_segments, MPI_CHAR, sender_rank, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

        if (t.insertion_order_data[p->file_name].size() > 0)
            continue;

        for (int j = 0; j < num_segments; j++) {
            t.insertion_order_data[p->file_name].push_back(convert_to_string(received_hashes[j]));
            t.data[p->file_name].push_back(convert_to_string(received_hashes[j]));
        }
    }
}

/*
    function used to send the hashed for a certain file(it is the operation
    that is requested with the GET_DATA status from the client)
*/
void send_hashes(char *wanted_filename, int sender_rank)
{
    request = {.status = GET_WANTED_HASHES};
    int cnt = 0;

    /*
        STEP 1: send the number of hashes
    */
    request.misc = t.data[convert_to_string(wanted_filename)].size();

    // each file has at least a hash
    if (request.misc == 0) {
        cout << "Error: wrong file name\n";
    }

    MPI_Send((void *)&request, PACKET_SIZE, MPI_CHAR, sender_rank, 0, MPI_COMM_WORLD);

    /*
        STEP 2: send the hashes for the current file
    */
    for (string hash : t.insertion_order_data[convert_to_string(wanted_filename)]) {
        strcpy(received_hashes[cnt++], hash.c_str());
    }

    MPI_Send((void *)&received_hashes, cnt * HASH_SIZE, MPI_CHAR, sender_rank, 0, MPI_COMM_WORLD);
}


/*
    function that sends the swarm of clients for a certain file
*/
void send_swarm(char *wanted_filename, int sender_rank, vector<pair<int, FILE_STATUS> > &swarm_vect)
{
    int cnt = 0;
    packet send;
    bool found = false;

    /*
        STEP 1: traverse all the clients in the swarm and add the clients
        into a buffer
    */
    for (auto pair : swarm_vect) {
        swarm_sending_buffer[cnt++] = {pair.first, pair.second};
    }

    /*
        STEP 2: send the number of clients in the swarm
    */
    send.misc = cnt;
    send.status = GET_DATA;

    MPI_Send((void *)&send, PACKET_SIZE, MPI_CHAR, sender_rank, DOWNLOAD_TAG, MPI_COMM_WORLD);

    /*
        STEP 3: send to the client the swarm
    */
    MPI_Send((void *)&swarm_sending_buffer, cnt * ENTRY_SIZE, MPI_CHAR, sender_rank, DOWNLOAD_TAG, MPI_COMM_WORLD);

    /*
        STEP 4: if the client is not present in the swarm add it as a PEER
    */
    for (auto &pair : swarm_vect) {
        if (pair.first == sender_rank) {
            found = true;
            break;
        }
    }

    if (!found) {
        // add the client as peer
        swarm_vect.push_back({sender_rank, PEER});
    }
}

/*
    function used to transfer the initial data between the clients and the tracker
*/
void initialization(int numtasks)
{
    request.status = INIT;
    t.clients_finished = 0;

    /*
        STEP 1: send to all the clients an init message(to start the initialization process)
    */
    for (int i = 0; i < numtasks; i++)
        if (i != TRACKER_RANK)
            MPI_Send((void *)&request, PACKET_SIZE, MPI_CHAR, i, 0, MPI_COMM_WORLD);

    /*
        STEP 2: wait for a confirmation from the clients and receive the hashes
        for the files they own
    */
    for (int i = 0; i < numtasks; i++) {
        if (i != TRACKER_RANK) {
            MPI_Recv((void *)&response, PACKET_SIZE, MPI_CHAR, i, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

            process_data(&response, i);
        }
    }

    request.status = ACK;

    /*
        STEP 3: send to all the clients an ACK to signal that the INIT phase has ended
    */
    for (int i = 0; i < numtasks; i++)
        if (i != TRACKER_RANK)
            MPI_Send((void *)&request, PACKET_SIZE, MPI_CHAR, i, 0, MPI_COMM_WORLD);
}

/*
    function that signals all the clients to close 
    either all the clients have downloaded the files or an error occured
*/
void close_all(int numtasks)
{
    request = {.status = FIN,
                .misc = 0};

    /*
        STEP 1: send each client a packet to close
    */
    for (int i = 0; i < numtasks; i++)
        if (i != TRACKER_RANK)
            MPI_Send((void *)&request, PACKET_SIZE, MPI_CHAR, i, UPLOAD_TAG, MPI_COMM_WORLD);

    /*
        STEP 2: wait for the ACK response from each client
    */
    for (int i = 0; i < numtasks; i++) {
        if (i != TRACKER_RANK) {
            MPI_Recv((void *)&response, PACKET_SIZE, MPI_CHAR, i, UPLOAD_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

            if (response.status != ACK)  {
                cout << "Error: wrong reply from client " + to_string(i) + " when closing\n";
            }
        }
    }
}

void tracker(int numtasks, int rank)
{
    MPI_Status status;
    int source;
    char file_name[FILENAME_MAX];
    bool loop = true, found;

    /*
        STEP 1: initialization phase
        wait for all the other processes to send the hashes for the files they own
    */
    initialization(numtasks);

    while (loop) {

        /*
            STEP 2: wait until the tracker receives a request from a client
        */
        MPI_Recv((void *)&response, PACKET_SIZE, MPI_CHAR, MPI_ANY_SOURCE, DOWNLOAD_TAG, MPI_COMM_WORLD, &status);
        source = status.MPI_SOURCE;

        strcpy(file_name, response.file_name);
        auto swarm_iterator = t.swarms.find(file_name);
        auto &swarm_vector = swarm_iterator->second;
        found = false;

        /*
            STEP 3: respond to the request based on the type
        */
        switch (response.status) {
        /* 
            the tracker must send the swarm for the given file
        */
        case GET_DATA:
            // get the clients that are in the swarm

            // each file should have at least a client in the swarm
            if (swarm_iterator == t.swarms.end()) {
                cout << "Error: invalid filename in tracker\n";
                loop = false;
                break;
            }

            send_swarm(file_name, source, swarm_vector);

            break;
        
        /*
            the tracker must set the client as seed for the file
        */
        case FILE_DONE:

            // each file should appear in the tracker
            if (swarm_iterator == t.swarms.end()) {
                loop = false;
                cout << "Error: invalid filename in tracker\n";
                break;
            }

            for (auto &pair : swarm_vector) {
                if (pair.first == source) {
                    // set the client to seed (it has the entire file)
                    pair.second = SEED;

                    found = true;
                    break;
                }
            }

            if (!found) {
                loop = false;
                cout << "Error: a client finished to download a file but in the tracker swarm it didn t appear\n";
                break;
            }

            break;

        /*
            a client has finished to download all the files
        */
        case FINISHED_DOWNLOAD:
            // mark that another thread has finished
            t.clients_finished++;

            // if all the clients have finished exit the main loop
            if (t.clients_finished == numtasks - 1) {
                loop = false;
            }

            break;

        /*
            a client requests the hashes for a certain file(in order to
            know the exact hashes for a file)
        */
        case GET_WANTED_HASHES:
            // send the hashes
            send_hashes(file_name, source);   
            break;
        
        /*
            whether unknown status or the tracker should't get this type of status
        */
        default:
            loop = false;
            cout << "ERROR: unknown packet type received by the tracker\n";
            break;
        }
    }

    /*
        STEP 4: signal all the clients to close the connection
    */
    close_all(numtasks);
}
