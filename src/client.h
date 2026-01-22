#pragma once

#include <mpi.h>
#include <iostream>
#include <pthread.h>
#include <string>
#include <vector>
#include <unordered_map>
#include <fstream>
#include <random>

#include "constants.h"

using namespace std;

/*
    structure used by each client
*/
typedef struct client_data {
    int num_owned_files;
    int num_wanted_files;

    bool download_running; /* stores if the download thread should be running */
    bool last_req_success; /* stores if the last request for a segment was successful */

    string current_file; /* the current file the client wants to download */
    vector<swarm_entry> file_swarm; /* the sarm of clients for the current file */
    pthread_mutex_t mutex; /* mutex for wanted file */

    /*
        maps used to store for each file the exact order of insertion
        for each hash
    */
    unordered_map<string, vector<string> > insertion_order_owned;
    unordered_map<string, vector<string> > insertion_order_wanted;

    /*
        maps used to store the segments for each file(they are used
        for efficiency when searching for a hash)
    */
    unordered_map<string, unordered_map<string, int> > owned_files;
    unordered_map<string, unordered_map<string, bool> > wanted_files;

} client_data;

/*
    structure used to pass all the values to the thread function
*/
typedef struct client_argument {
    int rank;
    client_data files;
} client_argument;

/*
    main function for the downlaod thread
*/
void *download_thread_func(void *arg);


/*
    main function for the upload thread
*/
void *upload_thread_func(void *arg);

void peer(int numtasks, int rank);
