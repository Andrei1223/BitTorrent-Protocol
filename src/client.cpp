#include "client.h"

using namespace std;

/*
    function that converts from a C char array into a string
*/
string convert_string(char *chr)
{
    return *new string(chr);
}


int random_number(int max)
{
    static std::random_device rd;
    static std::mt19937 gen(rd());
    std::uniform_int_distribution<> dist(0, max);

    return dist(gen);
}

/*
    function that communicates with the tracker in order to
    update the swarm for the current file
*/
void update_swarm(client_data *files, int rank)
{
    packet request = {.status = GET_DATA}, response;
    swarm_entry swarm_buffer[MAX_FILES];
    int number;
    char file_name[FILENAME_MAX];
    char hashes[MAX_CHUNKS][HASH_SIZE];

    strcpy(file_name, files->current_file.c_str());
    strcpy(request.file_name, file_name);

    /*
        STEP 0: empty the previous swarm buffer
    */
    files->file_swarm.clear();

    /*
        STEP 1: send a request for the updated swarm
    */
    MPI_Send((void *)&request, PACKET_SIZE, MPI_CHAR, TRACKER_RANK, DOWNLOAD_TAG, MPI_COMM_WORLD);

    /*
        STEP 2: receive the number of clients in the swarm
    */
    MPI_Recv((void *)&response, PACKET_SIZE, MPI_CHAR, TRACKER_RANK, DOWNLOAD_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

    if (response.status != GET_DATA) {
        cout << "Error: wrong response status\n";
    }

    int num_clients = response.misc;

    /*
        STEP 3: receive the array of clients
    */
    MPI_Recv((void *)&swarm_buffer, num_clients * ENTRY_SIZE, MPI_CHAR, TRACKER_RANK, DOWNLOAD_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

    for (int i = 0; i < num_clients; i++) {
        files->file_swarm.push_back(swarm_buffer[i]);
    }

    int size = files->insertion_order_wanted[file_name].size();

    // check if the client already has the hashes
    if (size > 0)
        return;

    /*
        STEP 4: send a request for the hashes of the file
    */
    request.status = GET_WANTED_HASHES;
    strcpy(request.file_name, file_name);
    MPI_Send((void *)&request, PACKET_SIZE, MPI_CHAR, TRACKER_RANK, DOWNLOAD_TAG, MPI_COMM_WORLD);

    /*
        STEP 4: receive the number of segments
    */
    MPI_Recv((void *)&response, PACKET_SIZE, MPI_CHAR, TRACKER_RANK, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

    if (response.status != GET_WANTED_HASHES) {
        cout << "Error: incorrect reply status\n";
    }

    /*
        STEP 5: receive the array of segments
    */
    number = response.misc;
    MPI_Recv((void *)&hashes, number * HASH_SIZE, MPI_CHAR, TRACKER_RANK, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

    pthread_mutex_lock(&files->mutex);

    // add the hashes into the client's array
    for (int i = 0; i < number; i++) {
        files->insertion_order_wanted[file_name].push_back(convert_string(hashes[i]));
        //files->wanted_files[file_name][convert_string(hashes[i])] = false;
        files->wanted_files[file_name].insert({convert_string(hashes[i]), false});
    }

    pthread_mutex_unlock(&files->mutex);
}

/*
    function that writes all the segments into a file
*/
void write_data(int rank, client_data *files)
{
    string downloaded_file_name = files->current_file;
    string output_file = "client" + to_string(rank) + "_" + downloaded_file_name;

    ofstream output(output_file);

    // write all the segments. each on a line
    auto hash_map = files->wanted_files[downloaded_file_name];

    for (string hash : files->insertion_order_wanted[downloaded_file_name]) {
        if (hash_map[hash] == true)
            output << hash << "\n";
    }

    output.close();
}

/*
    function that compute the next client that will be asked for the next hash
    it will alternate by asking 5 hashes from a random peer and 5 hashes from
    a random seed. if the request to a peer returns NACK then it will ask
    a seed for that hash
*/
int next_client(client_data *files, int rank, int cnt)
{
    vector<int> seeds, peers;
    /*
        STEP 0: create a vector to store the seed id and 
        the peer id
    */
    for (swarm_entry v : files->file_swarm) {
        // ignore myself
        if (v.client_id != rank) {
            if (v.status == SEED) {
                seeds.push_back(v.client_id);
            } else {
                peers.push_back(v.client_id);
            }
        }
    }

    /*
        STEP 1: check if the last request was a NACK
        in this case choose a seed client
    */
    if (files->last_req_success == false) {
        files->last_req_success = true;
        return seeds[random_number(seeds.size() - 1)];
    } else {
        /*
            STEP 2: ask either a peer or a seed based on the 
            number of the request
        */
        if (cnt < 5 && peers.size() > 0) { // also check if there are any peers
            return peers[random_number(peers.size() - 1)];
        } else {
            return seeds[random_number(seeds.size() - 1)];
        }
    }

    cout << "Error: no client was chosen\n";

    return -1;
}


/*
    main function used by the download thread
*/
void *download_thread_func(void *arg)
{
    client_argument *aux = (client_argument *)arg;
    client_data *files = &aux->files;
    int rank = aux->rank, destination;
    char wanted_hash[HASH_SIZE];
    packet request, response;
    vector<string> wanted_file_names;

    // for the first iteration the client has to get the swarm
    unsigned int cnt = 10, current_file_cnt = 0, wanted_hash_cnt = 0;
    files->last_req_success = true;

    // copy the names of the files that need to be downloaded into an array
    for (auto it = files->wanted_files.begin(); it != files->wanted_files.end(); it++)
        wanted_file_names.push_back(it->first);

    // check if the client doesn t want to download any files
    if (wanted_file_names.size() == 0) {//if (files->num_wanted_files == 0) {
        files->download_running = false;
    } else {
        // choose a file to download
        files->current_file = wanted_file_names[current_file_cnt];
        request.status = REQ_SEGMENT;
        strcpy(request.file_name, files->current_file.c_str());
    }

    while (files->download_running) {
        /*
            STEP 1: check if the client needs to update the swarm for the current file
        */
        if (cnt == 10) {
            update_swarm(files, rank);

            cnt = 0;
        }

        /*
            STEP 2: compute the client to ask for a file segment
        */
        destination = next_client(files, rank, cnt);

        /*
            STEP 3: send a request to the client for the segment
        */
        strcpy(wanted_hash, files->insertion_order_wanted[files->current_file][wanted_hash_cnt].c_str());

        // add into the packet the wanted hash
        strcpy(request.hash, wanted_hash);
        MPI_Send((void *)&request, PACKET_SIZE, MPI_CHAR, destination, UPLOAD_TAG, MPI_COMM_WORLD);

        /*
            STEP 4: wait for the response from the client
            if the response status is NACK return to the beginning of the loop
        */
        MPI_Recv((void *)&response, PACKET_SIZE, MPI_CHAR, destination, DOWNLOAD_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

        files->last_req_success = false;
        if (response.status == NACK) {
            continue;
        }
        // set that the current request was valid
        files->last_req_success = true;
        cnt++;

        /*
            STEP 5: mark that another segment has been downloaded.
            if the file has been downloaded go to the next one and notify the tracker
        */
        pthread_mutex_lock(&files->mutex);
        auto wanted_map = files->wanted_files.find(files->current_file);

        // set the wanted hash as received
        if (wanted_map != files->wanted_files.end()) {
            wanted_map->second[wanted_hash] = true;
        }
        pthread_mutex_unlock(&files->mutex);

        wanted_hash_cnt++;
        if (wanted_hash_cnt == files->insertion_order_wanted[files->current_file].size()) {
            wanted_hash_cnt = 0;

            /*
                STEP 5.0: write in the output file the segments
            */
            write_data(rank, files);

            current_file_cnt++;

            /*
                STEP 5.1: check if the client has finished to download all the files
            */
            if (current_file_cnt == wanted_file_names.size()) {
                files->download_running = false;
            } else {
                /*
                    STEP 5.2: tell the tracker that this client has finished to download the current file
                */
                request.status = FILE_DONE;
                // the file name is already in the packet
                MPI_Send((void *)&request, PACKET_SIZE, MPI_CHAR, TRACKER_RANK, DOWNLOAD_TAG, MPI_COMM_WORLD);

                /*
                    STEP 5.3: choose the next file to be downloaded
                */
                // compute the new message that contains a new filename
                files->current_file = wanted_file_names[current_file_cnt];
                cnt = 10;
                request.status = REQ_SEGMENT;
                strcpy(request.file_name, files->current_file.c_str());
            }
        }
    }

    /*
        STEP 6: notify the tracker that this client has finished to download all the files
    */
    request.status = FINISHED_DOWNLOAD;
    MPI_Send((void *)&request, PACKET_SIZE, MPI_CHAR, TRACKER_RANK, DOWNLOAD_TAG, MPI_COMM_WORLD);

    return NULL;
}

/*
    thread used to respond to requests that came from other clients
*/
void *upload_thread_func(void *arg)
{
    client_argument *aux = (client_argument *)arg;
    client_data *files = &aux->files;
    int source;
    char wanted_hash[HASH_SIZE], file_name[MAX_FILENAME];
    MPI_Status status;
    packet response;

    while (1) {
        /*
            STEP 1: wait for a request from a client. note that the request can come
            also from the tracker when it signals the client to close
        */

        MPI_Recv((void *)&response, PACKET_SIZE, MPI_CHAR, MPI_ANY_SOURCE, UPLOAD_TAG, MPI_COMM_WORLD, &status);

        strcpy(wanted_hash, response.hash);
        strcpy(file_name, response.file_name);
        source = status.MPI_SOURCE;

        // the packet came from the tracker
        if (source == TRACKER_RANK) {
            if (response.status != FIN) {
                cout << "Error message to close sent from the tracker but does not need to close\n";
            } else {
                break;
            }
        }

        // no tracker should send succesfully a packet to this thread(it is only for clients)
        if (source == TRACKER_RANK) {
            cout << "ERROR: No packet from the tracker should end in the upload thread\n";
            return NULL;
        }

        /*
            STEP 2: check if this process has the hash the client wants
        */
        bool has_segment = false;

        /*
            STEP 2.1: if the requested file is owned by this client (100% it has the hash)
        */

        // check if the client has the file
        auto owned_map = files->owned_files.find(file_name);

        if (owned_map != files->owned_files.end()) {
            // if it has the file check if it has the hash
            string name = owned_map->first;
            auto map = owned_map->second;

            // find if the hash exists in the map
            auto hash_map = map.find(wanted_hash);
            if (hash_map != map.end()) {
                has_segment = true;
            }
        }

        /*
            STEP 2.2: if the requested file is wanted by the client. maybe it has the hash
        */
        // check if the client wants the same file
        pthread_mutex_lock(&files->mutex);
        auto wanted_map = files->wanted_files.find(file_name);

        if (wanted_map != files->wanted_files.end()) {
            string name = wanted_map->first;

            // check if the client has the hash(the value asociated with the hash is true)
            if (wanted_map->second[wanted_hash] == true) {
                has_segment = true;
            }
        }

        pthread_mutex_unlock(&files->mutex);

        /*
            STEP 3: send either ACK or NACK if this process has the hash
        */
        if (has_segment)
            response.status = ACK;
        else
            response.status = NACK;

        MPI_Send((void *)&response, PACKET_SIZE, MPI_CHAR, source, DOWNLOAD_TAG, MPI_COMM_WORLD);
    }

    /*
        STEP 4: send to the tracker an ACK message to signal that the client has closed
    */
    response.status = ACK;
    MPI_Send((void *)&response, PACKET_SIZE, MPI_CHAR, TRACKER_RANK, UPLOAD_TAG, MPI_COMM_WORLD);

    return NULL;
}

void initialize(client_data *files)
{
    packet response;
    char hashes[MAX_CHUNKS][HASH_SIZE];

    files->download_running = true;

    /*
        STEP 1: wait for the INIT packet from the tracker
    */
    MPI_Recv((void *)&response, PACKET_SIZE, MPI_CHAR, TRACKER_RANK, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

    if (response.status != INIT) {
        cout << "Error with initialization: recv from tracker!\n";
        return ;
    }

    /*
        STEP 2: send the total number of owned files
    */

    packet send = {.status = INIT,
                   .misc = files->num_owned_files};

    MPI_Send((void *)&send, PACKET_SIZE, MPI_CHAR, TRACKER_RANK, 0, MPI_COMM_WORLD);

    /*
        STEP 3: send each file's hashes, total size and name
    */

    for (auto i = files->owned_files.begin(); i != files->owned_files.end(); i++) {
        /*
            STEP 3.1: send for the current file the number of segments and the name
        */
        auto pair = *i;

        send.misc = pair.second.size();
        strcpy(send.file_name, pair.first.c_str());

        MPI_Send((void *)&send, PACKET_SIZE, MPI_CHAR, TRACKER_RANK, 0, MPI_COMM_WORLD);

        /*
            STEP 3.2: send the segments
        */
        int cnt = 0;

        for (string hash : files->insertion_order_owned[send.file_name]) {
            strcpy(hashes[cnt++], hash.c_str());
        }

        MPI_Send((void *) hashes, cnt * HASH_SIZE, MPI_CHAR, TRACKER_RANK, 0, MPI_COMM_WORLD);
    }

    /*
        STEP 4: wait for the tracker to signal that the tracker's completion of the database is done
    */
    MPI_Recv((void *)&response, PACKET_SIZE, MPI_CHAR, TRACKER_RANK, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

    if (response.status != ACK) {
        cout << "Error with synchronization\n";
        return;
    }
}

/*
    function that reads the input for the current client thread
*/
void read_data(string file_path, client_data *files)
{
    ifstream input(file_path);

    /*
        STEP 1: read the owned files and all the hashes
    */
    input >> files->num_owned_files;

    string file_name;
    int num_segments;

    for (int i = 0; i < files->num_owned_files; i++) {
        input >> file_name;
        input >> num_segments;

        unordered_map<string, int> hashes;
        vector<string> indexes;
        string hash;

        // read all the hashes for the current file
        for (int j = 0; j < num_segments; j++) {
            input >> hash;

            indexes.push_back(hash);
            hashes[hash] = 1;
        }

        // add the hash and the index
        files->owned_files[file_name] = hashes;
        files->insertion_order_owned[file_name] = indexes;
    }


    /*
        STEP 2: read all the wanted files
    */
    input >> files->num_wanted_files;

    for (int i = 0; i < files->num_wanted_files; i++) {
        input >> file_name;

        files->wanted_files[file_name] = {};
        files->insertion_order_owned[file_name] = {};
    }

    input.close();
}

/*
    the main function for the each client 
*/
void peer(int numtasks, int rank)
{
    pthread_t download_thread;
    pthread_t upload_thread;
    client_argument *arg = new client_argument;
    client_data *files = &arg->files;
    void *status;
    int r;

    arg->rank = rank;
    pthread_mutex_init(&files->mutex, NULL);

    // read the data from the input file
    read_data("in" + to_string(rank) + ".txt", &arg->files);

    // communicate with the tracker to give the segments I know
    initialize(&arg->files);

    // create threads
    r = pthread_create(&download_thread, NULL, download_thread_func, (void *) arg);
    if (r) {
        cout << "Eroare la crearea thread-ului de download\n";
        exit(-1);
    }

    r = pthread_create(&upload_thread, NULL, upload_thread_func, (void *) arg);
    if (r) {
        cout << "Eroare la crearea thread-ului de upload\n";
        exit(-1);
    }

    // wait for the threads to finish
    r = pthread_join(download_thread, &status);
    if (r) {
        cout << "Eroare la asteptarea thread-ului de download\n";
        exit(-1);
    }

    r = pthread_join(upload_thread, &status);
    if (r) {
        cout << "Eroare la asteptarea thread-ului de upload\n";
        exit(-1);
    }

    pthread_mutex_destroy(&files->mutex);

    delete arg;
}
