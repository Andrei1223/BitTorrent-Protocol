#pragma once

#include <mpi.h>
#include <iostream>
#include <vector>
#include <string>
#include <unordered_map>

#include "constants.h"

using namespace std;

/*
    structure used by the tracker to manage all the clients
*/
typedef struct tracker_data {
    int clients_finished;

    // values that are not changed after the initialization phase
    vector<int> file_sizes;
    unordered_map<string, vector<string> > insertion_order_data;
    unordered_map<string, vector<string> > data;

    // stores the swarm for each file
    unordered_map<string, vector<pair<int, FILE_STATUS> > > swarms;
}tracker_data;

void tracker(int numtasks, int rank);
