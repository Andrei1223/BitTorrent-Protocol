# APD - Homework 2

## Overview

  The goal of this assignment is to simulate the BitTorrent peer-to-peer file-sharing protocol using MPI.
BitTorrent is a decentralized protocol that allows users to share files efficiently by distributing the task of downloading and uploading segments across multiple peers. 

  In this simulation, a tracker acts as an intermediary that helps peers locate one another and organize the distribution
of file segments. A peer can act in different roles: as a seed (fully available file), a peer (holds some file segments),
or a leecher (actively downloading segments). The key aspect of BitTorrent’s operation is that it splits files into segments,
with each segment identified by a cryptographic hash.

  The simulation will include multiple clients communicating with a tracker and exchanging file segments. Clients will
request segments from peers or seeds, download the data, and eventually upload the segments they’ve received to other peers.

## Execution Flow

  The execution flow of the simulation involves several key steps that simulate the operations of both clients and the tracker.

1. Initialization:
  • Tracker Initialization:
    • The tracker waits for messages from clients and initializes the list of files and segments it is responsible for. For
    each file, the tracker stores the segments and identifies the clients who are seeds for those files.
    • The tracker acknowledges receipt of the client initialization messages, allowing communication between clients.

2. Download and Upload Threads:
  • Each client runs two threads:
      • Download thread: Responsible for downloading file segments from other peers or seeds.
      • Upload thread: Handles requests from peers asking for file segments the client possesses.
  • The download thread asks the tracker for a list of available seeds/peers for the files the client wants to download.

3. Downloading Segments:
  • After receiving confirmation from the tracker, the client starts downloading missing file segments from peers and seeds.
  • Each client contacts different seeds or peers to fetch different segments of the files they want to download. This is
  done by sending a request for a specific segment, identified by its cryptographic hash.
  • The peer or seed responds with an acknowledgment or the requested segment. Once a segment is received, it is marked as downloaded.
  • Clients update the tracker every 10 segments they download to receive an updated list of peers and seeds, ensuring that
  they can continue fetching segments from various sources.

4. Completion of File Download:
  • When a client finishes downloading all the segments for a particular file, it informs the tracker and saves the file in an output file.
  • The client continues to act as a seed, uploading the segments it possesses to other clients.

5. Finalization:
  • Once a client has completed downloading all the files it requested, it sends a message to the tracker indicating that
  it has finished.
  • The tracker, upon receiving completion messages from all clients, sends a finalization message to inform all clients to
  stop the process.

6. Tracker Role:
  • The tracker maintains a list of all available files and their associated swarms
  • It processes different types of messages from clients: requests for file segments, updates to the swarm, and
  finalization messages when a client completes downloading.
  • The tracker ensures that the correct peers and seeds are assigned to each client and facilitates efficient communication.


  This flow will continue iteratively until all clients have finished downloading their desired files. The tracker ensures
that all the peers are correctly managed, while clients communicate with each other to ensure the file transfer process is
completed effectively.


## Functions and Their Roles

1) Client functions

  • string convert_string(char *chr)
    • Purpose: Converts a C-style character array into a C++ std::string.
    • Steps:
            1. Creates a new std::string object from the input character array.
            2. Returns the created string.


  • int random_number(int max)
    • Purpose: Generates a random number between 0 and a specified maximum value (max).


  • void update_swarm(client_data *files, int rank)
    • Purpose: Communicates with the tracker to update the swarm information for the current file.
    • Steps:
            1. Clears the previous swarm buffer in files->file_swarm.
            2. Sends a request to the tracker to get the latest swarm data for the current file.
            3. Receives the number of clients in the swarm and their details.
            4. Populates the swarm vector with the updated swarm data.
            5. Requests and retrieves the hash segments for the file if not already received.
            6. Updates files->insertion_order_wanted and files->wanted_files with the new hashes.


  • void write_data(int rank, client_data *files)
    • Purpose: Writes downloaded file segments to an output file.
    • Steps:
            1. Constructs the output file name based on the client rank and file name.
            2. Iterates over files->insertion_order_wanted to retrieve hashes.
            3. Writes downloaded hashes to the output file.
            4. Closes the file.


  • int next_client(client_data *files, int rank, int cnt)
    • Purpose: Determines the next client to request a file segment from, alternating between peers and seeds.
    • Steps:
            1. Categorizes clients in the swarm as seeds or peers, excluding the current client.
            2. If the last request was unsuccessful (NACK), selects a seed.
            3. Alternates between peers and seeds for subsequent requests, based on the count (cnt).
            4. Returns the selected client ID.


  • void *download_thread_func(void *arg)
    • Purpose: Manages the downloading of file segments by the client.
    • Steps:
            1. Extracts client_data and rank from the input argument.
            2. Initializes local variables and populates wanted_file_names from files->wanted_files.
            3. Loops to manage the download process until all files are downloaded:
                • Updates the swarm periodically.
                • Determines the next client to request a segment from.
                • Sends a request for a specific file segment.
                • Handles responses, updating the download state based on success or failure.
                • Writes completed files to disk and notifies the tracker upon file completion.
            4. Signals the tracker when all files are downloaded.


  • void *upload_thread_func(void *arg)
    • Purpose: Responds to upload requests from other clients.
    • Steps:
            1. Continuously listens for incoming requests.
            2. Checks if the requested hash is available locally (either fully owned or partially downloaded).
            3. Sends an ACK if the hash is available or a NACK otherwise.
            4. Breaks the loop and signals the tracker upon receiving a termination signal.


  • void initialize(client_data *files)
    • Purpose: Sets up the client by exchanging initialization data with the tracker.
    • Steps:
            1. Waits for an initialization packet (INIT) from the tracker.
            2. Sends the number of owned files to the tracker.
            3. Initializes necessary data structures for download and upload management.


  • void write_data(int rank, client_data *files)
    • Purpose: Writes downloaded file segments to disk in the correct order.
    • Steps:
            1. Constructs a unique output file name based on the client rank and file name.
            2. Iterates through insertion_order_wanted to ensure segments are written in the correct order.
            3. Writes valid (downloaded) segments to the output file.


2) Tracker Functions

  • *void process_data(packet p, int sender_rank)
    • Purpose: Processes initialization data from a client, including received hashes and file ownership information.
    • Steps:
            1. Verifies the status of the initialization packet.
            2. Receives the file name and number of file segments from the client.
            3. Adds the client as a seed for the file.
            4. Receives file segments and updates the tracker with the file's data and insertion order.


  • *void send_hashes(char wanted_filename, int sender_rank)
    • Purpose: Sends the hashes for a requested file to a client.
    • Steps:
            1. Sends the number of hashes for the requested file.
            2. Sends the actual hashes to the client.


  • *void send_swarm(char wanted_filename, int sender_rank, vector<pair<int, FILE_STATUS> > &swarm_vect)
    • Purpose: Sends the list of clients (swarm) for a given file to a client.
    • Steps:
            1. Traverses the list of clients in the swarm and populates the swarm buffer.
            2. Sends the number of clients in the swarm to the requesting client.
            3. Sends the swarm details (client ID and status) to the requesting client.
            4. Adds the requesting client to the swarm as a peer if not already present.


  • void initialization(int numtasks)
    • Purpose: Initializes the tracker by sending and receiving data related to file ownership from clients.
    • Steps:
            1. Sends an initialization message to all clients.
            2. Waits for clients to send their file ownership data.
            3. Processes the received data and updates the tracker.
            4. Sends an acknowledgment message to clients to indicate the end of the initialization phase.


  • void close_all(int numtasks)
    • Purpose: Signals all clients to close the connection once the file download process is complete or if an error occurs.
    • Steps:
            1. Sends a termination signal to each client.
            2. Waits for acknowledgment from each client to ensure they have received the termination signal.


  • void tracker(int numtasks, int rank)
    • Purpose: Manages the communication between the tracker and the clients, handling file requests and swarm updates.
    • Steps:
            1. Initializes the tracker and handles the initialization phase by receiving file ownership data from clients.
            2. Enters a loop to handle various types of client requests:
                • Responds with swarm information when a client requests data.
                • Updates the tracker to mark a client as a seed when a file is fully downloaded.
                • Monitors when clients have finished downloading and closes the connection when all clients are done.
                • Sends file hashes when requested by a client.
