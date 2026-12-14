#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <string.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <infiniband/verbs.h>
#include <stdint.h> // For fixed-width integers
#include <endian.h> // For htobe64, be64toh
#include <time.h>   // For time-related functions (though not directly used by print_data, it was requested)

// Largest all-reduce message, for both protocols.
#define MAX_MSG_SIZE (1024 * 1024)
// Pipelining: each chunk is sent in pieces of up to SEG_SIZE bytes, so the network carries
// the next piece while the CPU reduces the current one.
#define SEG_SIZE (64 * 1024)
// Eager protocol: every node keeps EAGER_SLOTS registered bounce slots, one piece each,
// that its left neighbor SENDs into. The control slots (credits / CTSs) use the same count,
// and up to one chunk's worth of CTSs is handed out ahead, so it must cover the largest
// chunk: MAX_MSG_SIZE / 2 / SEG_SIZE = 8 pieces on 2 nodes.
#define EAGER_SLOTS 8
#define EAGER_SLOT_SIZE SEG_SIZE
#define MR_CACHE 8 // user buffers kept registered between calls

// --- Configuration Macros ---
#define CQ_DEPTH            200
#define MAX_SEND_WR         100
#define MAX_RECV_WR         100
#define MAX_SEND_SGE        1
#define MAX_RECV_SGE        1
// RNR NAK delay a sender waits when our receive isn't posted yet. 1 = 0.01ms (12 was 0.64ms,
// which made every 3+ node all-reduce cost tens of ms as neighbors raced ahead of each other).
#define MIN_RNR_TIMER       1
#define MAX_DEST_RD_ATOMIC  1
#define MAX_RD_ATOMIC       1
#define QP_TIMEOUT          14
#define RETRY_CNT           7
#define RNR_RETRY           7
// ----------------------------

// -----------------------------------------------------------------------------
// 1. Core Structures
// -----------------------------------------------------------------------------

// The Out-Of-Band (TCP) data we need to exchange to connect QPs.
// This struct is exchanged as-is, so we use fixed-size types and
// handle endianness conversion to make it portable.
// The fields are ordered to minimize padding.
struct rdma_dest {
    uint64_t vaddr;      // Buffer virtual address
    uint32_t rkey;       // Remote key
    uint32_t qpn;        // Queue pair number
    uint32_t psn;        // Packet sequence number
    uint16_t lid;        // LID of the IB port
};

// The hidden implementation of your void **pg_handle
struct pg_handle_t {
    struct ibv_context *context;
    struct ibv_pd      *pd;
    struct ibv_mr      *mr;
    struct ibv_cq      *cq;
    
    // Ring topology requires 2 QPs per node
    struct ibv_qp      *left_qp;  // Receives from the left neighbor
    struct ibv_qp      *right_qp; // Sends to the right neighbor
    
    void               *buf;      // The RDMA memory buffer
    
    struct rdma_dest   left_remote_dest;
    struct rdma_dest   right_remote_dest;

    // OOB TCP sockets to neighbors (kept open until QPs are RTS and pairwise sync completes)
    int left_sockfd;
    int right_sockfd;

    // --- New fields for All-Reduce ---
    int my_rank;
    int num_nodes;

    int rndv;                           // 1 = rendezvous, 0 = eager
    struct ibv_mr *mr_cache[MR_CACHE];  // user buffers registered for zero copy
    int mr_next;

    // Progress counters. Receive queues are FIFO, so a counter also says which slot is next.
    uint64_t data_recvd, data_used;     // chunks arrived from the left / consumed
    uint64_t ctrl_recvd, ctrl_used;     // credits (eager) or CTSs (rendezvous) arrived from the right / consumed
    uint64_t sends_posted, sends_done;  // data sends to the right
};

// Rendezvous "clear to send": the receiver tells its left neighbor where to RDMA-write the next chunk.
struct cts {
    uint64_t addr;
    uint32_t rkey;
    uint32_t pad;
};

// handle->buf layout: EAGER_SLOTS data slots, then EAGER_SLOTS control slots (credits / CTSs).
#define BUF_SIZE   ((size_t)EAGER_SLOTS * (EAGER_SLOT_SIZE + sizeof(struct cts)))
#define SLOT(h, k) ((char *)(h)->buf + (size_t)((k) % EAGER_SLOTS) * EAGER_SLOT_SIZE)
#define CTRL(h, k) ((struct cts *)((char *)(h)->buf + (size_t)EAGER_SLOTS * EAGER_SLOT_SIZE) + (k) % EAGER_SLOTS)

enum { WR_DATA_RECV, WR_CTRL_RECV, WR_DATA_SEND, WR_CTRL_SEND }; // wr_id of every work request

// Enumeration for collective operations (per your exercise instructions)
typedef enum {
    TYPE_INT,
    TYPE_FLOAT,
    TYPE_DOUBLE
} DATATYPE;

typedef enum {
    OP_SUM,
    OP_MAX,
    OP_MIN
} OPERATION;


// -----------------------------------------------------------------------------
// 2. Verbs Setup Functions
// -----------------------------------------------------------------------------

static struct ibv_qp* create_qp(struct pg_handle_t *handle) {
    struct ibv_qp_init_attr attr = {
        .send_cq = handle->cq,
        .recv_cq = handle->cq,
        .cap     = {
            .max_send_wr  = MAX_SEND_WR,
            .max_recv_wr  = MAX_RECV_WR,
            .max_send_sge = MAX_SEND_SGE,
            .max_recv_sge = MAX_RECV_SGE,
            .max_inline_data = sizeof(struct cts), // CTSs are sent inline
        },
        .qp_type = IBV_QPT_RC // Reliable Connection
    };
    return ibv_create_qp(handle->pd, &attr);
}

static int modify_qp_to_init(struct ibv_qp *qp, int ib_port) {// initiation qp
    struct ibv_qp_attr attr = {
        .qp_state        = IBV_QPS_INIT,
        .pkey_index      = 0,
        .port_num        = ib_port,
        .qp_access_flags = IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE
    };
    return ibv_modify_qp(qp, &attr, IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);
}

static int modify_qp_to_rtr(struct ibv_qp *qp, struct rdma_dest *remote, int ib_port) { //ready to recive
    struct ibv_qp_attr attr = {
        .qp_state           = IBV_QPS_RTR,
        .path_mtu           = IBV_MTU_1024,
        .dest_qp_num        = remote->qpn,
        .rq_psn             = remote->psn,
        .max_dest_rd_atomic = MAX_DEST_RD_ATOMIC,
        .min_rnr_timer      = MIN_RNR_TIMER,
        .ah_attr            = {
            .is_global      = 0,
            .dlid           = remote->lid,
            .sl             = 0,
            .src_path_bits  = 0,
            .port_num       = ib_port
        }
    };
    return ibv_modify_qp(qp, &attr, IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN | IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER);
}

static int modify_qp_to_rts(struct ibv_qp *qp, int my_psn) { //ready to send
    struct ibv_qp_attr attr = {
        .qp_state       = IBV_QPS_RTS,
        .timeout        = QP_TIMEOUT,
        .retry_cnt      = RETRY_CNT,
        .rnr_retry      = RNR_RETRY,
        .sq_psn         = my_psn,
        .max_rd_atomic  = MAX_RD_ATOMIC
    };
    return ibv_modify_qp(qp, &attr, IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN | IBV_QP_MAX_QP_RD_ATOMIC);
}


// -----------------------------------------------------------------------------
// 3. TCP Out-Of-Band Exchange
// -----------------------------------------------------------------------------

// Accepts connection from the LEFT neighbor
// Accepts connection from the LEFT neighbor
// On success returns 0 and stores an open connected socket fd in *connfd_out (DO NOT close it)
static int exchange_with_left(struct pg_handle_t *handle, uint16_t my_lid, uint32_t my_psn, int port, int *connfd_out) {
    int sockfd, connfd;
    struct sockaddr_in serv_addr;
    ssize_t bytes;

    sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd < 0) {
        perror("socket");
        return -1;
    }

    int opt = 1;
    if (setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("setsockopt");
        close(sockfd);
        return -1;
    }

    memset(&serv_addr, 0, sizeof(serv_addr));
    serv_addr.sin_family = AF_INET;
    serv_addr.sin_addr.s_addr = htonl(INADDR_ANY);
    serv_addr.sin_port = htons(port);

    if (bind(sockfd, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0) {
        perror("bind");
        close(sockfd);
        return -1;
    }
    if (listen(sockfd, 1) < 0) {
        perror("listen");
        close(sockfd);
        return -1;
    }
    
    printf("Listening for LEFT neighbor on port %d...\n", port);
    connfd = accept(sockfd, NULL, NULL);
    close(sockfd); // No longer need listening socket
    if (connfd < 0) {
        perror("accept");
        return -1;
    }

    // 1. Read Left's coordinates
    struct rdma_dest remote_dest_net;
    bytes = read(connfd, &remote_dest_net, sizeof(remote_dest_net));
    if (bytes != sizeof(remote_dest_net)) {
        fprintf(stderr, "Error: Failed to read from left neighbor (read returned %zd).\n", bytes);
        close(connfd);
        return -1;
    }

    // Convert from network to host byte order
    handle->left_remote_dest.vaddr = be64toh(remote_dest_net.vaddr);
    handle->left_remote_dest.rkey = ntohl(remote_dest_net.rkey);
    handle->left_remote_dest.qpn = ntohl(remote_dest_net.qpn);
    handle->left_remote_dest.psn = ntohl(remote_dest_net.psn);
    handle->left_remote_dest.lid = ntohs(remote_dest_net.lid);

    // 2. Send My coordinates (specifically my left_qp so they can write to me)
    struct rdma_dest my_dest_net;
    my_dest_net.vaddr = htobe64((uint64_t)handle->buf);
    my_dest_net.rkey = htonl(handle->mr->rkey);
    my_dest_net.qpn = htonl(handle->left_qp->qp_num);
    my_dest_net.psn = htonl(my_psn);
    my_dest_net.lid = htons(my_lid);

    bytes = write(connfd, &my_dest_net, sizeof(my_dest_net));
    if (bytes != sizeof(my_dest_net)) {
        fprintf(stderr, "Error: Failed to write to left neighbor (write returned %zd).\n", bytes);
        close(connfd);
        return -1;
    }

    // Leave connfd open for the pairwise READY sync later
    *connfd_out = connfd;
    return 0;
}

// Initiates connection to the RIGHT neighbor
// On success returns 0 and stores an open connected socket fd in *sockfd_out (DO NOT close it)
static int exchange_with_right(struct pg_handle_t *handle, const char *right_ip, uint16_t my_lid, uint32_t my_psn, int port, int *sockfd_out) {
    int sockfd;
    ssize_t bytes;
    struct addrinfo hints, *res;
    char port_str[16];

    // Convert port integer to string for getaddrinfo
    snprintf(port_str, sizeof(port_str), "%d", port);

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;       // IPv4
    hints.ai_socktype = SOCK_STREAM; // TCP

    // Resolve the hostname or IP address
    if (getaddrinfo(right_ip, port_str, &hints, &res) != 0) {
        fprintf(stderr, "Error: Could not resolve hostname or IP '%s'.\n", right_ip);
        return -1;
    }

    printf("Connecting to RIGHT neighbor at %s:%d...\n", right_ip, port);

    // Retry connection until the other side is ready
    while (1) {
        sockfd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
        if (sockfd < 0) {
            perror("socket");
            freeaddrinfo(res);
            return -1; // Non-recoverable
        }

        if (connect(sockfd, res->ai_addr, res->ai_addrlen) == 0) {
            break; // Success
        }
        close(sockfd);
        usleep(100000); // Retry every 100ms
    }

    freeaddrinfo(res); // Clean up the resolved address memory

    // 1. Send My coordinates (specifically my right_qp so I can read their acks)
    struct rdma_dest my_dest_net;
    my_dest_net.vaddr = htobe64((uint64_t)handle->buf);
    my_dest_net.rkey = htonl(handle->mr->rkey);
    my_dest_net.qpn = htonl(handle->right_qp->qp_num);
    my_dest_net.psn = htonl(my_psn);
    my_dest_net.lid = htons(my_lid);

    bytes = write(sockfd, &my_dest_net, sizeof(my_dest_net));
    if (bytes != sizeof(my_dest_net)) {
        fprintf(stderr, "Error: Failed to write to right neighbor (write returned %zd).\n", bytes);
        close(sockfd);
        return -1;
    }

    // 2. Read Right's coordinates
    struct rdma_dest remote_dest_net;
    bytes = read(sockfd, &remote_dest_net, sizeof(remote_dest_net));
    if (bytes != sizeof(remote_dest_net)) {
        fprintf(stderr, "Error: Failed to read from right neighbor (read returned %zd).\n", bytes);
        close(sockfd);
        return -1;
    }

    // Convert from network to host byte order
    handle->right_remote_dest.vaddr = be64toh(remote_dest_net.vaddr);
    handle->right_remote_dest.rkey = ntohl(remote_dest_net.rkey);
    handle->right_remote_dest.qpn = ntohl(remote_dest_net.qpn);
    handle->right_remote_dest.psn = ntohl(remote_dest_net.psn);
    handle->right_remote_dest.lid = ntohs(remote_dest_net.lid);

    // Leave sockfd open for the pairwise READY sync later
    *sockfd_out = sockfd;
    return 0;
}


// -----------------------------------------------------------------------------
// 4. Exercise API Implementation
// -----------------------------------------------------------------------------

int pg_close(void *pg_handle); // Forward declaration
static int post_recv(struct pg_handle_t *h, struct ibv_qp *qp, void *addr, uint32_t len, uint64_t wr_id);

/* * 'servername' acts as the IP address of your right-hand neighbor.
 */
int connect_process_group(char *servername, int my_rank, int num_nodes, void **pg_handle, int oob_port, int rndv) {
    struct pg_handle_t *handle = calloc(1, sizeof(struct pg_handle_t));
    if (!handle) {
        fprintf(stderr, "Error: Could not allocate memory for pg_handle_t\n");
        return -1;
    }
    *pg_handle = handle;
    handle->my_rank = my_rank;
    handle->num_nodes = num_nodes;
    handle->rndv = rndv;
    handle->left_sockfd = -1;
    handle->right_sockfd = -1;

    uint32_t my_psn = rand() & 0xffffff;
    struct ibv_device **dev_list = NULL;
    int rc = 0;
    int num_devices = 0;
    int ib_port = -1;
    struct ibv_port_attr portinfo;

    // 1. Device and Memory Setup
    dev_list = ibv_get_device_list(&num_devices);
    if (!dev_list || num_devices == 0) {
        fprintf(stderr, "Error: Failed to get IB device list.\n");
        rc = -1;
        goto error;
    }
    // look for an infiniband device
    for (int i = 0; i < num_devices; i++) {
        handle->context = ibv_open_device(dev_list[i]);
        if (!handle->context) continue;

        struct ibv_device_attr device_attr;
        if (ibv_query_device(handle->context, &device_attr) != 0) {
            ibv_close_device(handle->context);
            handle->context = NULL;
            continue;
        }
        // look for an available port
        for (uint8_t p = 1; p <= device_attr.phys_port_cnt; p++) {
            if (ibv_query_port(handle->context, p, &portinfo) == 0) {
                if (portinfo.state == IBV_PORT_ACTIVE) {
                    ib_port = p;
                    break;
                }
            }
        }

        if (ib_port != -1) {
            break; // Found active port
        }

        ibv_close_device(handle->context);
        handle->context = NULL;
    }

    if (!handle->context || ib_port == -1) {
        fprintf(stderr, "Error: Failed to find an active IB device and port.\n");
        rc = -1;
        goto error;
    }
    // allocate memory to the protection domain
    handle->pd = ibv_alloc_pd(handle->context);
    if (!handle->pd) {
        fprintf(stderr, "Error: Failed to allocate PD.\n");
        rc = -1;
        goto error;
    }
    // allocate memory to the process' buffer
    handle->buf = malloc(BUF_SIZE);
    if (!handle->buf) {
        fprintf(stderr, "Error: Failed to allocate memory for buffer.\n");
        rc = -1;
        goto error;
    }
    memset(handle->buf, 0, BUF_SIZE);
    // allow for RDMA write and read operations to the buffer by local and remote precesses
    handle->mr = ibv_reg_mr(handle->pd, handle->buf, BUF_SIZE, 
                            IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ);
    if (!handle->mr) {
        fprintf(stderr, "Error: Failed to register MR.\n");
        rc = -1;
        goto error;
    }
    // create a copletion queue
    handle->cq = ibv_create_cq(handle->context, CQ_DEPTH, NULL, NULL, 0);
    if (!handle->cq) {
        fprintf(stderr, "Error: Failed to create CQ.\n");
        rc = -1;
        goto error;
    }

    // 2. Create the Two Ring QPs, left and right
    handle->left_qp = create_qp(handle);
    if (!handle->left_qp) {
        fprintf(stderr, "Error: Failed to create left QP.\n");
        rc = -1;
        goto error;
    }

    handle->right_qp = create_qp(handle);
    if (!handle->right_qp) {
        fprintf(stderr, "Error: Failed to create right QP.\n");
        rc = -1;
        goto error;
    }
    // initialize left and right qps
    if (modify_qp_to_init(handle->left_qp, ib_port) != 0) {
        fprintf(stderr, "Error: Failed to modify left QP to INIT.\n");
        rc = -1;
        goto error;
    }

    if (modify_qp_to_init(handle->right_qp, ib_port) != 0) {
        fprintf(stderr, "Error: Failed to modify right QP to INIT.\n");
        rc = -1;
        goto error;
    }

    uint16_t my_lid = portinfo.lid;

    // 3. Avoid Deadlocks using Rank (Even listens first, Odd connects first)
    if (my_rank % 2 == 0) {
        if (exchange_with_left(handle, my_lid, my_psn, oob_port, &handle->left_sockfd) != 0) {
            fprintf(stderr, "Rank %d: OOB exchange with left neighbor failed.\n", my_rank);
            rc = -1;
            goto error;
        }
        if (exchange_with_right(handle, servername, my_lid, my_psn, oob_port, &handle->right_sockfd) != 0) {
            fprintf(stderr, "Rank %d: OOB exchange with right neighbor failed.\n", my_rank);
            rc = -1;
            goto error;
        }
    } else {
        if (exchange_with_right(handle, servername, my_lid, my_psn, oob_port, &handle->right_sockfd) != 0) {
            fprintf(stderr, "Rank %d: OOB exchange with right neighbor failed.\n", my_rank);
            rc = -1;
            goto error;
        }
        if (exchange_with_left(handle, my_lid, my_psn, oob_port, &handle->left_sockfd) != 0) {
            fprintf(stderr, "Rank %d: OOB exchange with left neighbor failed.\n", my_rank);
            rc = -1;
            goto error;
        }
    }

    // 4. Plug in the connections (INIT -> RTR -> RTS)
    if (modify_qp_to_rtr(handle->left_qp, &handle->left_remote_dest, ib_port) != 0) {
        fprintf(stderr, "Error: Failed to modify left QP to RTR.\n");
        rc = -1;
        goto error;
    }
    if (modify_qp_to_rts(handle->left_qp, my_psn) != 0) {
        fprintf(stderr, "Error: Failed to modify left QP to RTS.\n");
        rc = -1;
        goto error;
    }
    if (modify_qp_to_rtr(handle->right_qp, &handle->right_remote_dest, ib_port) != 0) {
        fprintf(stderr, "Error: Failed to modify right QP to RTR.\n");
        rc = -1;
        goto error;
    }
    if (modify_qp_to_rts(handle->right_qp, my_psn) != 0) {
        fprintf(stderr, "Error: Failed to modify right QP to RTS.\n");
        rc = -1;
        goto error;
    }

    // Post every receive before the neighbors may send: a data slot per eager credit
    // (rendezvous uses them only to catch the WRITE WITH IMM), and a control slot per credit / CTS.
    for (int k = 0; k < EAGER_SLOTS; k++) {
        if (post_recv(handle, handle->left_qp, SLOT(handle, k), EAGER_SLOT_SIZE, WR_DATA_RECV) ||
            post_recv(handle, handle->right_qp, CTRL(handle, k), sizeof(struct cts), WR_CTRL_RECV)) {
            fprintf(stderr, "Error: Failed to post initial receives.\n");
            rc = -1;
            goto error;
        }
    }

    // --- PAIRWISE TCP SYNC (Hardware-ready barrier) ---
    // Each node writes a 1-byte READY to both neighbors and then reads a 1-byte READY from both.
    {
        char ready = 1;
        char peer_ready = 0;
        ssize_t n;

        // Send READY to left and right neighbors (non-blocking from protocol perspective).
        n = write(handle->left_sockfd, &ready, 1);
        if (n != 1) {
            fprintf(stderr, "Rank %d: Failed to send READY to LEFT neighbor (wrote %zd).\n", my_rank, n);
            rc = -1;
            goto error;
        }
        n = write(handle->right_sockfd, &ready, 1);
        if (n != 1) {
            fprintf(stderr, "Rank %d: Failed to send READY to RIGHT neighbor (wrote %zd).\n", my_rank, n);
            rc = -1;
            goto error;
        }

        // Read READY from left neighbor
        n = read(handle->left_sockfd, &peer_ready, 1);
        if (n != 1) {
            fprintf(stderr, "Rank %d: Failed to read READY from LEFT neighbor (read %zd).\n", my_rank, n);
            rc = -1;
            goto error;
        }
        // Read READY from right neighbor
        n = read(handle->right_sockfd, &peer_ready, 1);
        if (n != 1) {
            fprintf(stderr, "Rank %d: Failed to read READY from RIGHT neighbor (read %zd).\n", my_rank, n);
            rc = -1;
            goto error;
        }

        // Close the OOB sockets after successful handshake
        close(handle->left_sockfd);
        close(handle->right_sockfd);
        handle->left_sockfd = -1;
        handle->right_sockfd = -1;
    }

    printf("Rank %d of %d successfully formed the RDMA Ring!\n", my_rank, num_nodes);
    ibv_free_device_list(dev_list);
    return 0;

error:
    if (dev_list) {
        ibv_free_device_list(dev_list);
    }
    pg_close(handle); 
    *pg_handle = NULL;
    return rc;
}

int pg_close(void *pg_handle) {
    struct pg_handle_t *handle = (struct pg_handle_t *)pg_handle;
    if (!handle) {
        return 0;
    }
    for (int i = 0; i < MR_CACHE; i++)
        if (handle->mr_cache[i]) ibv_dereg_mr(handle->mr_cache[i]);
    if (handle->left_sockfd >= 0) close(handle->left_sockfd);
    if (handle->right_sockfd >= 0) close(handle->right_sockfd);
    if (handle->left_qp) ibv_destroy_qp(handle->left_qp);
    if (handle->right_qp) ibv_destroy_qp(handle->right_qp);
    if (handle->cq) ibv_destroy_cq(handle->cq);
    if (handle->mr) ibv_dereg_mr(handle->mr);
    if (handle->pd) ibv_dealloc_pd(handle->pd);
    if (handle->context) ibv_close_device(handle->context);
    free(handle->buf); // free(NULL) is safe
    free(handle);
    return 0;
}

// -----------------------------------------------------------------------------
// All-Reduce Helper Functions
// -----------------------------------------------------------------------------

static size_t get_datatype_size(DATATYPE datatype) {
    switch (datatype) {
        case TYPE_INT: return sizeof(int);
        case TYPE_FLOAT: return sizeof(float);
        case TYPE_DOUBLE: return sizeof(double);
        default: return 0;
    }
}

static int post_recv(struct pg_handle_t *h, struct ibv_qp *qp, void *addr, uint32_t len, uint64_t wr_id) {
    struct ibv_sge sge = { .addr = (uintptr_t)addr, .length = len, .lkey = h->mr->lkey };
    struct ibv_recv_wr wr = { .wr_id = wr_id, .sg_list = &sge, .num_sge = 1 }, *bad_wr;
    return ibv_post_recv(qp, &wr, &bad_wr);
}

// Every send goes through here: eager data (SEND), rendezvous data (RDMA WRITE WITH IMM to dst),
// eager credits (zero-byte SEND) and CTSs (inline SEND).
static int post_send(struct ibv_qp *qp, enum ibv_wr_opcode opcode, const void *addr, uint32_t len,
                     uint32_t lkey, const struct cts *dst, uint64_t wr_id, int flags) {
    struct ibv_sge sge = { .addr = (uintptr_t)addr, .length = len, .lkey = lkey };
    struct ibv_send_wr wr = { .wr_id = wr_id, .sg_list = &sge, .num_sge = len ? 1 : 0,
                              .opcode = opcode, .send_flags = IBV_SEND_SIGNALED | flags }, *bad_wr;
    if (dst) {
        wr.wr.rdma.remote_addr = dst->addr;
        wr.wr.rdma.rkey = dst->rkey;
    }
    return ibv_post_send(qp, &wr, &bad_wr);
}

// Drain the CQ and bump the counters. The only work done here is handing an eager credit's
// receive straight back (it carries no data); a CTS is reposted after it has been read.
static int progress(struct pg_handle_t *h) {
    struct ibv_wc wc[16];
    int n = ibv_poll_cq(h->cq, 16, wc);
    if (n < 0) {
        fprintf(stderr, "Error: ibv_poll_cq failed.\n");
        return -1;
    }
    for (int i = 0; i < n; i++) {
        if (wc[i].status != IBV_WC_SUCCESS) {
            fprintf(stderr, "Error: Work completion failed with status %s.\n", ibv_wc_status_str(wc[i].status));
            return -1;
        }
        if (wc[i].wr_id == WR_DATA_RECV) h->data_recvd++;
        else if (wc[i].wr_id == WR_DATA_SEND) h->sends_done++;
        else if (wc[i].wr_id == WR_CTRL_RECV) {
            if (!h->rndv && post_recv(h, h->right_qp, CTRL(h, h->ctrl_recvd), sizeof(struct cts), WR_CTRL_RECV))
                return -1;
            h->ctrl_recvd++;
        }
    }
    return 0;
}

// The user's buffers are sent from and written to directly, so they must be registered.
// Registering costs far more than a small all-reduce, so keep them registered between calls.
// (Assumes a cached buffer isn't freed and its address reused while the handle is open.)
// `keep` is an MR the caller still needs, so it is never the one evicted.
static struct ibv_mr *get_mr(struct pg_handle_t *h, void *p, size_t len, struct ibv_mr *keep) {
    for (int i = 0; i < MR_CACHE; i++) {
        struct ibv_mr *m = h->mr_cache[i];
        if (m && (char *)p >= (char *)m->addr && (char *)p + len <= (char *)m->addr + m->length) return m;
    }
    if (h->mr_cache[h->mr_next] == keep && keep) h->mr_next = (h->mr_next + 1) % MR_CACHE;
    struct ibv_mr **slot = &h->mr_cache[h->mr_next];
    h->mr_next = (h->mr_next + 1) % MR_CACHE;
    if (*slot) ibv_dereg_mr(*slot);
    *slot = ibv_reg_mr(h->pd, p, len, IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
    if (!*slot) perror("Error: ibv_reg_mr of user buffer (check ulimit -l)");
    return *slot;
}

// dst = a op b, element by element (dst may be b).
static void reduce_chunk(void *dst, const void *a, const void *b, int n, DATATYPE datatype, OPERATION op) {
    if (datatype == TYPE_INT) {
        int *d = dst; const int *x = a, *y = b;
        if (op == OP_SUM) for (int i = 0; i < n; i++) d[i] = x[i] + y[i];
        else if (op == OP_MAX) for (int i = 0; i < n; i++) d[i] = (x[i] > y[i]) ? x[i] : y[i];
        else if (op == OP_MIN) for (int i = 0; i < n; i++) d[i] = (x[i] < y[i]) ? x[i] : y[i];
    } else if (datatype == TYPE_FLOAT) {
        float *d = dst; const float *x = a, *y = b;
        if (op == OP_SUM) for (int i = 0; i < n; i++) d[i] = x[i] + y[i];
        else if (op == OP_MAX) for (int i = 0; i < n; i++) d[i] = (x[i] > y[i]) ? x[i] : y[i];
        else if (op == OP_MIN) for (int i = 0; i < n; i++) d[i] = (x[i] < y[i]) ? x[i] : y[i];
    } else if (datatype == TYPE_DOUBLE) {
        double *d = dst; const double *x = a, *y = b;
        if (op == OP_SUM) for (int i = 0; i < n; i++) d[i] = x[i] + y[i];
        else if (op == OP_MAX) for (int i = 0; i < n; i++) d[i] = (x[i] > y[i]) ? x[i] : y[i];
        else if (op == OP_MIN) for (int i = 0; i < n; i++) d[i] = (x[i] < y[i]) ? x[i] : y[i];
    }
}

// Helper function to print a 2D matrix cleanly to the console
void print_data(int rank, const char* label, int *data, int rows, int cols) {
    printf("\n=== Node %d: %s ===\n", rank, label);
    for (int i = 0; i < rows; ++i) {
        for (int j = 0; j < cols; ++j) {
            printf("%4d ", data[i * cols + j]);
        }
        printf("\n");
    }
    printf("=====================\n");
}

// -----------------------------------------------------------------------------

// Rendezvous CTS for piece k of this call (see the loop in pg_all_reduce for k = step * nseg + piece).
static int post_cts(struct pg_handle_t *h, char *recvbuf, uint32_t rkey, size_t chunk_bytes, int nseg, int k) {
    int c = ((h->my_rank - k / nseg - 1) % h->num_nodes + h->num_nodes) % h->num_nodes;
    struct cts m = { .addr = (uintptr_t)(recvbuf + c * chunk_bytes + (size_t)(k % nseg) * SEG_SIZE), .rkey = rkey };
    return post_send(h->left_qp, IBV_WR_SEND, &m, sizeof(m), 0, NULL, WR_CTRL_SEND, IBV_SEND_INLINE);
}

#define WAIT_UNTIL(cond) while (!(cond)) if (progress(h) != 0) return -1

int pg_all_reduce(void *sendbuf, void *recvbuf, int count, DATATYPE datatype, OPERATION op, void *pg_handle) {
    struct pg_handle_t *h = (struct pg_handle_t *)pg_handle;
    int my_rank = h->my_rank;
    int num_nodes = h->num_nodes;

    size_t dt_size = get_datatype_size(datatype);
    if (dt_size == 0) {
        fprintf(stderr, "Error: Invalid datatype specified.\n");
        return -1;
    }
    if (count % num_nodes != 0) {
        fprintf(stderr, "Error: Element count must be divisible by the number of nodes.\n");
        return -1;
    }
    int chunk_elems = count / num_nodes;
    size_t chunk_bytes = (size_t)chunk_elems * dt_size;
    size_t total_bytes = (size_t)count * dt_size;

    if (total_bytes > MAX_MSG_SIZE) {
        fprintf(stderr, "Error: Message of %zu bytes is larger than the %d byte maximum.\n", total_bytes, MAX_MSG_SIZE);
        return -1;
    }
    if (h->rndv && sendbuf == recvbuf) {
        fprintf(stderr, "Error: Rendezvous writes straight into recvbuf, so it can't be the same buffer as sendbuf.\n");
        return -1;
    }
    struct ibv_mr *smr = get_mr(h, sendbuf, total_bytes, NULL);
    struct ibv_mr *rmr = smr ? get_mr(h, recvbuf, total_bytes, smr) : NULL;
    if (!rmr) return -1;

    // Ring of 2(N-1) steps. At step s every node sends chunk (rank - s) to the right and receives
    // chunk (rank - s - 1) from the left. The first N-1 steps are reduce-scatter (reduce what
    // arrives into recvbuf), the rest all-gather (what arrives is final).
    // Pipelining: each chunk goes as nseg pieces, so the loop runs over (step, piece). A piece of
    // step s only needs the same piece of step s-1, and we don't wait for our own sends to finish.
    int nseg = (chunk_bytes + SEG_SIZE - 1) / SEG_SIZE;
    int total = 2 * (num_nodes - 1) * nseg;
    // Rendezvous: hand out one step's worth of CTSs ahead, so the left neighbor never waits
    // for a CTS round trip between pieces. Piece k's CTS goes out once piece k - nseg is done.
    for (int k = 0; h->rndv && k < nseg && k < total; k++)
        if (post_cts(h, recvbuf, rmr->rkey, chunk_bytes, nseg, k)) return -1;
    for (int m = 0; m < total; m++) {
        int s = m / nseg;
        size_t off = (size_t)(m % nseg) * SEG_SIZE;
        uint32_t len = chunk_bytes - off < SEG_SIZE ? chunk_bytes - off : SEG_SIZE;
        int send_c = ((my_rank - s) % num_nodes + num_nodes) % num_nodes;
        int recv_c = ((my_rank - s - 1) % num_nodes + num_nodes) % num_nodes;
        char *src = (char *)(s == 0 ? sendbuf : recvbuf) + send_c * chunk_bytes + off; // step 0 sends our own data
        uint32_t src_lkey = (s == 0 ? smr : rmr)->lkey;
        char *dst = (char *)recvbuf + recv_c * chunk_bytes + off;
        int rc;

        // 1. At most one step's worth of pieces in flight. A recvbuf piece we sent is received again
        //    two or more steps later, so this also guarantees our send of it is done before we let
        //    it be overwritten (CTS) or write it ourselves.
        WAIT_UNTIL(h->sends_posted - h->sends_done < (uint64_t)nseg);

        // 2. Wait until the right neighbor can take our piece: its CTS (rendezvous),
        //    or a credit, i.e. a free eager slot (eager).
        WAIT_UNTIL(h->rndv ? h->ctrl_recvd > h->ctrl_used : h->sends_posted - h->ctrl_recvd < EAGER_SLOTS);

        // 3. Send the piece from the user's buffer, no staging copy.
        if (h->rndv) {
            struct cts *c = CTRL(h, h->ctrl_used);
            rc = post_send(h->right_qp, IBV_WR_RDMA_WRITE_WITH_IMM, src, len, src_lkey, c, WR_DATA_SEND, 0) ||
                 post_recv(h, h->right_qp, c, sizeof(*c), WR_CTRL_RECV); // CTS used up, give its receive back
            h->ctrl_used++;
        } else {
            rc = post_send(h->right_qp, IBV_WR_SEND, src, len, src_lkey, NULL, WR_DATA_SEND, 0);
        }
        if (rc) {
            fprintf(stderr, "Error: Failed to post send in step %d.\n", s);
            return -1;
        }
        h->sends_posted++;

        // 4. Wait for this piece from the left.
        WAIT_UNTIL(h->data_recvd > h->data_used);
        char *in = h->rndv ? dst : SLOT(h, h->data_used);

        // 5. Reduce-scatter: recvbuf piece = our own data op incoming.
        //    All-gather: the piece is final. Eager still has to move it out of the bounce slot:
        //    that is the one copy eager can't avoid; rendezvous already wrote it in place.
        if (s < num_nodes - 1) reduce_chunk(dst, (char *)sendbuf + recv_c * chunk_bytes + off, in, len / dt_size, datatype, op);
        else if (!h->rndv) memcpy(dst, in, len);

        // 6. Free the slot: repost its receive and, for eager, return the credit to the left neighbor.
        if (post_recv(h, h->left_qp, SLOT(h, h->data_used), EAGER_SLOT_SIZE, WR_DATA_RECV) ||
            (!h->rndv && post_send(h->left_qp, IBV_WR_SEND, NULL, 0, 0, NULL, WR_CTRL_SEND, 0))) {
            fprintf(stderr, "Error: Failed to free slot in step %d.\n", s);
            return -1;
        }
        h->data_used++;

        // 7. Rendezvous: this piece is done, let the left neighbor write the piece one step ahead.
        if (h->rndv && m + nseg < total && post_cts(h, recvbuf, rmr->rkey, chunk_bytes, nseg, m + nseg)) {
            fprintf(stderr, "Error: Failed to post CTS in step %d.\n", s);
            return -1;
        }
    }
    // Our sends read the user's buffers, so they must be done before we return.
    WAIT_UNTIL(h->sends_done == h->sends_posted);
    return 0;
}


// -----------------------------------------------------------------------------
// 5. Test Main
// -----------------------------------------------------------------------------

// Small 2x10 correctness demo with random data, printed on every node.
static int run_demo(int my_rank, int num_nodes, void *handle) {
    const int total_elements = 20;
    const int rows = 2;
    const int cols = 10;

    if (total_elements % num_nodes != 0) {
        if (my_rank == 0)
            printf("Skipping demo: %d elements not divisible by %d nodes.\n", total_elements, num_nodes);
        return 0;
    }

    int sendbuf[20], recvbuf[20];
    srand(time(NULL) + my_rank); // Seed random number generator uniquely per node
    for (int i = 0; i < total_elements; ++i) {
        sendbuf[i] = rand() % 100; // Random integers between 0 and 99
    }
    memset(recvbuf, 0, sizeof(recvbuf));

    print_data(my_rank, "BEFORE ALL-REDUCE", sendbuf, rows, cols);
    if (pg_all_reduce(sendbuf, recvbuf, total_elements, TYPE_INT, OP_SUM, handle) != 0) {
        fprintf(stderr, "Error: pg_all_reduce failed.\n");
        return -1;
    }
    print_data(my_rank, "AFTER ALL-REDUCE", recvbuf, rows, cols);
    return 0;
}

static double now_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec * 1e-9;
}

static const char *human_size(size_t bytes, char *out, size_t out_len) {
    // Sizes with 3 nodes aren't powers of 2 (e.g. 2040 B), so show decimals when not exact
    if (bytes >= (1 << 20))
        snprintf(out, out_len, bytes % (1 << 20) ? "%.2f MB" : "%.0f MB", bytes / 1048576.0);
    else if (bytes >= (1 << 10))
        snprintf(out, out_len, bytes % (1 << 10) ? "%.2f KB" : "%.0f KB", bytes / 1024.0);
    else
        snprintf(out, out_len, "%zu B", bytes);
    return out;
}

// Sweeps message sizes (powers of 2, rounded down to a multiple of num_nodes ints),
// times pg_all_reduce at each size and verifies the result.
// Time per size is the slowest rank's average, obtained with a MAX all-reduce.
// Rank 0 prints a table and writes a CSV.
static int run_benchmark(int my_rank, int num_nodes, void *handle, size_t max_bytes, const char *csv_path, int rndv) {
    if (max_bytes > MAX_MSG_SIZE) max_bytes = MAX_MSG_SIZE;

    int *sendbuf = malloc(max_bytes);
    int *recvbuf = malloc(max_bytes);
    double *t_stat = malloc(num_nodes * sizeof(double));
    double *t_max = malloc(num_nodes * sizeof(double));
    int *e_stat = malloc(num_nodes * sizeof(int));
    int *e_sum = malloc(num_nodes * sizeof(int));
    if (!sendbuf || !recvbuf || !t_stat || !t_max || !e_stat || !e_sum) {
        fprintf(stderr, "Error: Failed to allocate benchmark buffers.\n");
        free(sendbuf); free(recvbuf); free(t_stat); free(t_max); free(e_stat); free(e_sum);
        return -1;
    }

    // Deterministic input so every node can check the result locally:
    // sendbuf[i] = rank + (i % 1000)  =>  sum = N(N-1)/2 + N * (i % 1000)
    for (size_t i = 0; i < max_bytes / sizeof(int); i++) {
        sendbuf[i] = my_rank + (int)(i % 1000);
    }

    FILE *csv = NULL;
    if (my_rank == 0) {
        csv = fopen(csv_path, "w");
        if (!csv) {
            perror("Error: fopen CSV");
        } else {
            fprintf(csv, "protocol,num_nodes,bytes,elements,iters,avg_time_us,throughput_MBps,errors\n");
        }
        printf("\n=== Ring All-Reduce benchmark: %d nodes, TYPE_INT, OP_SUM, %s ===\n", num_nodes, rndv ? "rendezvous" : "eager");
        printf("%10s %12s %10s %7s %14s %16s %6s\n",
               "Size", "Bytes", "Elements", "Iters", "Avg time (us)", "Throughput MB/s", "Check");
        printf("---------------------------------------------------------------------------------\n");
    }

    int rc = 0;

    // One-time warm-up at the largest size: pays first-touch costs (page faults, NIC address
    // translation for the whole buffer) once, so they don't land on whichever size runs first.
    const int global_warmup = 20;
    int max_count = (int)(max_bytes / sizeof(int)) / num_nodes * num_nodes;
    if (max_count == 0) max_count = num_nodes;
    for (int w = 0; w < global_warmup; w++) {
        if (pg_all_reduce(sendbuf, recvbuf, max_count, TYPE_INT, OP_SUM, handle) != 0) { rc = -1; goto out; }
    }

    size_t prev_bytes = 0;
    for (size_t target = sizeof(int); target <= max_bytes; target *= 2) {
        int count = (int)(target / sizeof(int)) / num_nodes * num_nodes;
        if (count == 0) count = num_nodes;
        size_t bytes = (size_t)count * sizeof(int);
        if (bytes == prev_bytes || bytes > max_bytes) continue;
        prev_bytes = bytes;

        // Short per-size warm-up (re-syncs the ranks and settles caches for this size), then size
        // the timed loop to ~TARGET_SEC from the slowest rank's warm-up time.
        // All ranks must run the same number of iterations, hence the MAX all-reduce.
        const double TARGET_SEC = 0.5;
        const int warmup = 10;
        const int MIN_ITERS = 100;
        const int MAX_ITERS = 1000;
        memset(recvbuf, 0, bytes);
        double tw = now_sec();
        for (int w = 0; w < warmup; w++) {
            if (pg_all_reduce(sendbuf, recvbuf, count, TYPE_INT, OP_SUM, handle) != 0) { rc = -1; goto out; }
        }
        for (int i = 0; i < num_nodes; i++) t_stat[i] = (now_sec() - tw) / warmup;
        if (pg_all_reduce(t_stat, t_max, num_nodes, TYPE_DOUBLE, OP_MAX, handle) != 0) { rc = -1; goto out; }
        double iters_d = TARGET_SEC / t_max[0];
        int iters = iters_d > MAX_ITERS ? MAX_ITERS : (iters_d < MIN_ITERS ? MIN_ITERS : (int)iters_d);

        double t0 = now_sec();
        for (int it = 0; it < iters; it++) {
            if (pg_all_reduce(sendbuf, recvbuf, count, TYPE_INT, OP_SUM, handle) != 0) { rc = -1; goto out; }
        }
        double avg = (now_sec() - t0) / iters;

        int errors = 0;
        int base = num_nodes * (num_nodes - 1) / 2;
        for (int i = 0; i < count; i++) {
            if (recvbuf[i] != base + num_nodes * (i % 1000)) errors++;
        }

        // Aggregate across ranks: slowest rank's time, total error count
        for (int i = 0; i < num_nodes; i++) { t_stat[i] = avg; e_stat[i] = errors; }
        if (pg_all_reduce(t_stat, t_max, num_nodes, TYPE_DOUBLE, OP_MAX, handle) != 0 ||
            pg_all_reduce(e_stat, e_sum, num_nodes, TYPE_INT, OP_SUM, handle) != 0) {
            rc = -1;
            goto out;
        }

        if (my_rank == 0) {
            double t = t_max[0];
            double mbps = bytes / t / (1024.0 * 1024.0); // message bytes per second, MB = 2^20
            char hs[32];
            printf("%10s %12zu %10d %7d %14.2f %16.2f %6s\n",
                   human_size(bytes, hs, sizeof(hs)), bytes, count, iters,
                   t * 1e6, mbps, e_sum[0] == 0 ? "OK" : "FAIL");
            fflush(stdout);
            if (csv) {
                fprintf(csv, "%s,%d,%zu,%d,%d,%.4f,%.4f,%d\n", rndv ? "rndv" : "eager",
                        num_nodes, bytes, count, iters, t * 1e6, mbps, e_sum[0]);
            }
        }
        if (e_sum[0] != 0) rc = -1;
    }

    if (my_rank == 0) {
        printf("---------------------------------------------------------------------------------\n");
        printf("Throughput = message size / average time per all-reduce (MB = 2^20 bytes).\n");
        if (csv) printf("Results written to %s\n", csv_path);
    }

out:
    if (csv) fclose(csv);
    free(sendbuf); free(recvbuf); free(t_stat); free(t_max); free(e_stat); free(e_sum);
    return rc;
}

int main(int argc, char *argv[]) {
    if (argc < 4 || argc > 8) {
        printf("Usage: %s <my_rank> <right_neighbor_ip> <num_nodes> [oob_port] [max_bytes] [csv_path] [eager|rndv]\n", argv[0]);
        printf("  oob_port   default 18515\n");
        printf("  max_bytes  largest message in the size sweep, default and maximum 1MB\n");
        printf("  csv_path   written by rank 0, default allreduce_results.csv\n");
        printf("  protocol   eager or rndv (rendezvous), default rndv; all ranks must use the same one\n");
        return 1;
    }

    int my_rank = atoi(argv[1]);
    char *right_ip = argv[2];
    int num_nodes = atoi(argv[3]);
    int oob_port = (argc >= 5) ? atoi(argv[4]) : 18515;
    size_t max_bytes = (argc >= 6) ? strtoull(argv[5], NULL, 10) : MAX_MSG_SIZE;
    const char *csv_path = (argc >= 7) ? argv[6] : "allreduce_results.csv";
    int rndv = (argc >= 8) ? strcmp(argv[7], "eager") != 0 : 1;
    void *handle = NULL;

    // Build the Ring
    if (connect_process_group(right_ip, my_rank, num_nodes, &handle, oob_port, rndv) != 0) {
        fprintf(stderr, "Failed to connect process group. Exiting.\n");
        return 1;
    }

    int rc = run_demo(my_rank, num_nodes, handle);
    if (rc == 0) rc = run_benchmark(my_rank, num_nodes, handle, max_bytes, csv_path, rndv);

    // Teardown
    pg_close(handle);
    return rc == 0 ? 0 : 1;
}