# BitTorrent Protocol Simulation using MPI

## Overview
This project is a distributed application written in C/C++ that simulates the BitTorrent peer-to-peer (P2P) file-sharing protocol. The application uses the Message Passing Interface (MPI) to facilitate decentralized data distribution across multiple network nodes. 

To simulate the protocol accurately, the system divides files into segments protected by cryptographic hashes, allowing nodes to join a swarm and simultaneously download and upload parts of a file.

## Key Features

### The Tracker Phase (Rank 0)
* **Swarm Management:** The tracker acts as an intermediary server that maintains an updated list of clients (seeds and peers) associated with each file's swarm.
* **State Tracking:** It keeps track of which clients own segments of a file but does not store or transfer the actual segments itself.
* **Synchronization:** The tracker coordinates the initial network handshake, provides swarm updates upon request, and issues a final shutdown signal to all clients once every node has finished downloading its desired files.

### The Client Phase (Rank > 0)
* **Multithreaded Architecture:** Each client operates using two concurrent POSIX threads to separate network concerns.
* **Download Thread:** Clients query the tracker for swarm information, request missing 32-character segment hashes directly from peers, and periodically refresh their swarm list from the tracker after every 10 downloaded segments.
* **Upload Thread:** Clients actively listen for segment requests and reply with an acknowledgment ("ACK") to simulate a successful transfer if they possess the requested hash.
* **Load Balancing:** The download logic maximizes transfer efficiency by diversifying the seeds and peers it requests segments from, preventing any single node from becoming a bottleneck.

## Tech Stack & Architecture

* **Language:** C++
* **Distributed Computing:** MPI (Message Passing Interface) 
* **Threading:** POSIX Threads (Pthreads) 
* **Build System:** Make
* **Testing / Deployment:** Bash Scripting, Docker

## Getting Started

### Prerequisites
* A Linux environment.
* MPI Library (e.g., OpenMPI).
* GCC compiler and `make`.
* (Optional) Docker for containerized and uniform testing.

### Installation & Compilation

1. **Clone the repository:**
    ```
    git clone https://github.com/Andrei1223/BitTorrent-Protocol.git
    cd BitTorrent-Protocol
    ```

2. **Navigate to the repository and build the project:**
   The provided Makefile includes a build directive that compiles the source code and generates the `tema2` executable in the root directory.

    ```
    make build
    ```

### Running the Application
The application is executed using mpirun and requires a minimum of 3 MPI tasks, where rank 0 is the tracker and the rest are clients.

```
mpirun -np <N> ./tema2
```

Each client reads its initial state from an input file named in R.txt (where R is the task rank), which contains the files it currently owns, their segment hashes, and the files it wishes to download.


### Testing
You can run the automated tests locally or inside a Docker container using the provided scripts and test files.


 - Local Execution:

```
cd checker && ./checker.sh
```


 - Docker Execution:

```
./run_with_docker.sh
```