#pragma once

#define TRACKER_RANK 0
#define MAX_FILES 10
#define MAX_FILENAME 15
#define HASH_SIZE 33
#define MAX_CHUNKS 100

// tag that allows only cliends to communicate
#define UPLOAD_TAG 0x1234
// tag that allows a client to communicate with the tracker
#define DOWNLOAD_TAG 0x4321

#define PACKET_SIZE sizeof(packet)
#define ENTRY_SIZE sizeof(swarm_entry)

/*
    status that each thread has for each file
*/
enum FILE_STATUS {
    PEER,
    SEED,
    LEECHER
};

/*
    status for a packet that is send between processes
*/
enum STATUS {
    REQ_SEGMENT, /* request to download a segment from a file */
    ACK, /* success status */
    NACK, /* failure status */
    FILE_DONE, /* a client has finished to download a file */
    GET_DATA, /* request to the tracker to get the updated swarm for a file */
    GET_WANTED_HASHES, /* request to the tracker to get the hashes for a certain file */
    INIT, /* used for the initial change of segments and files */
    FINISHED_DOWNLOAD, /* used to tell the tracker that the user has finised all the downloads */
    FIN /* all the clients must close */
};

/*
    data sent to the clients by the tracker
*/
typedef struct swarm_entry {
    int client_id;
    FILE_STATUS status;
}swarm_entry;

/*
    structure used by the BitTorrent protocol to comunicate
*/
typedef struct packet {
    STATUS status;

    char file_name[MAX_FILENAME];
    char hash[HASH_SIZE];

    // field used for various reasons(number of files, number of segments etc)
    int misc;
}packet;

