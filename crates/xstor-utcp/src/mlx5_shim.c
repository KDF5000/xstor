#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <infiniband/verbs.h>
#include <poll.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#define MLX5_SLOT_SIZE 2048
#define MLX5_RING_DEPTH 128
#define MLX5_RING_MASK (MLX5_RING_DEPTH - 1)
#define MLX5_MAX_BATCH 32
#define MLX5_SIGNAL_INTERVAL 16

typedef struct {
    struct ibv_context *ctx;
    struct ibv_pd *pd;
} mlx5_dev_t;

typedef struct {
    mlx5_dev_t *dev;
    struct ibv_comp_channel *rx_ch;
    struct ibv_cq *rx_cq;
    struct ibv_cq *tx_cq;
    struct ibv_qp *qp;
    struct ibv_flow *flow;
    struct ibv_mr *mr;
    uint8_t *buf; // [0..RING_DEPTH) = RX, [RING_DEPTH..2*RING_DEPTH) = TX
    uint32_t tx_head;
    uint32_t tx_inflight;
    uint32_t tx_unsignaled;
} mlx5_qp_t;

mlx5_dev_t *mlx5_dev_open(void) {
    int n = 0;
    struct ibv_device **list = ibv_get_device_list(&n);
    if (!list || n <= 0) {
        if (list) ibv_free_device_list(list);
        return NULL;
    }
    // Prefer mlx5_bond_0 or mlx5_0
    struct ibv_device *chosen = list[0];
    for (int i = 0; i < n; i++) {
        const char *name = ibv_get_device_name(list[i]);
        if (name && strncmp(name, "mlx5", 4) == 0) {
            chosen = list[i];
            break;
        }
    }
    struct ibv_context *ctx = ibv_open_device(chosen);
    ibv_free_device_list(list);
    if (!ctx) return NULL;

    struct ibv_pd *pd = ibv_alloc_pd(ctx);
    if (!pd) {
        ibv_close_device(ctx);
        return NULL;
    }
    mlx5_dev_t *dev = (mlx5_dev_t *)calloc(1, sizeof(mlx5_dev_t));
    dev->ctx = ctx;
    dev->pd = pd;
    return dev;
}

void mlx5_dev_close(mlx5_dev_t *dev) {
    if (!dev) return;
    if (dev->pd) ibv_dealloc_pd(dev->pd);
    if (dev->ctx) ibv_close_device(dev->ctx);
    free(dev);
}

static int post_rx_slot(mlx5_qp_t *q, uint32_t slot) {
    struct ibv_sge sge;
    sge.addr = (uintptr_t)(q->buf + (size_t)slot * MLX5_SLOT_SIZE);
    sge.length = MLX5_SLOT_SIZE;
    sge.lkey = q->mr->lkey;

    struct ibv_recv_wr wr;
    memset(&wr, 0, sizeof(wr));
    wr.wr_id = slot;
    wr.sg_list = &sge;
    wr.num_sge = 1;

    struct ibv_recv_wr *bad = NULL;
    return ibv_post_recv(q->qp, &wr, &bad);
}

mlx5_qp_t *mlx5_qp_create(mlx5_dev_t *dev, const uint8_t dst_ip6[16], uint16_t dst_port_host) {
    if (!dev) return NULL;
    mlx5_qp_t *q = (mlx5_qp_t *)calloc(1, sizeof(mlx5_qp_t));
    if (!q) return NULL;
    q->dev = dev;

    q->rx_ch = ibv_create_comp_channel(dev->ctx);
    if (q->rx_ch) {
        int fl = fcntl(q->rx_ch->fd, F_GETFL, 0);
        if (fl >= 0) fcntl(q->rx_ch->fd, F_SETFL, fl | O_NONBLOCK);
    }
    q->rx_cq = ibv_create_cq(dev->ctx, MLX5_RING_DEPTH * 2, NULL, q->rx_ch, 0);
    q->tx_cq = ibv_create_cq(dev->ctx, MLX5_RING_DEPTH * 2, NULL, NULL, 0);
    if (!q->rx_cq || !q->tx_cq) goto fail;

    struct ibv_qp_init_attr init;
    memset(&init, 0, sizeof(init));
    init.qp_type = IBV_QPT_RAW_PACKET;
    init.send_cq = q->tx_cq;
    init.recv_cq = q->rx_cq;
    init.cap.max_send_wr = MLX5_RING_DEPTH;
    init.cap.max_recv_wr = MLX5_RING_DEPTH;
    init.cap.max_send_sge = 1;
    init.cap.max_recv_sge = 1;
    init.cap.max_inline_data = 256;

    q->qp = ibv_create_qp(dev->pd, &init);
    if (!q->qp) {
        // Retry with max_inline_data = 0 if NIC/firmware rejects 256
        init.cap.max_inline_data = 0;
        q->qp = ibv_create_qp(dev->pd, &init);
    }
    if (!q->qp) goto fail;

    struct ibv_qp_attr attr;
    memset(&attr, 0, sizeof(attr));
    attr.qp_state = IBV_QPS_INIT;
    attr.port_num = 1;
    if (ibv_modify_qp(q->qp, &attr, IBV_QP_STATE | IBV_QP_PORT)) goto fail;

    memset(&attr, 0, sizeof(attr));
    attr.qp_state = IBV_QPS_RTR;
    if (ibv_modify_qp(q->qp, &attr, IBV_QP_STATE)) goto fail;

    memset(&attr, 0, sizeof(attr));
    attr.qp_state = IBV_QPS_RTS;
    if (ibv_modify_qp(q->qp, &attr, IBV_QP_STATE)) goto fail;

    size_t total_bytes = (size_t)(MLX5_RING_DEPTH * 2) * MLX5_SLOT_SIZE;
    if (posix_memalign((void **)&q->buf, 4096, total_bytes) != 0) goto fail;
    memset(q->buf, 0, total_bytes);

    q->mr = ibv_reg_mr(dev->pd, q->buf, total_bytes, IBV_ACCESS_LOCAL_WRITE);
    if (!q->mr) goto fail;

    for (uint32_t i = 0; i < MLX5_RING_DEPTH; i++) {
        if (post_rx_slot(q, i) != 0) goto fail;
    }

    // Install Mellanox ConnectX-6 hardware Flow Steering rule for (IPv6, dst_ip6, UDP dst_port)
    struct {
        struct ibv_flow_attr attr;
        struct ibv_flow_spec_eth eth;
        struct ibv_flow_spec_ipv6 ipv6;
        struct ibv_flow_spec_tcp_udp udp;
    } __attribute__((packed)) rule;
    memset(&rule, 0, sizeof(rule));
    rule.attr.type = IBV_FLOW_ATTR_NORMAL;
    rule.attr.num_of_specs = 3;
    rule.attr.port = 1;

    rule.eth.type = IBV_FLOW_SPEC_ETH;
    rule.eth.size = sizeof(rule.eth);
    rule.eth.val.ether_type = htons(0x86DD);
    rule.eth.mask.ether_type = 0xFFFF;

    rule.ipv6.type = IBV_FLOW_SPEC_IPV6;
    rule.ipv6.size = sizeof(rule.ipv6);
    memcpy(rule.ipv6.val.dst_ip, dst_ip6, 16);
    memset(rule.ipv6.mask.dst_ip, 0xFF, 16);

    rule.udp.type = IBV_FLOW_SPEC_UDP;
    rule.udp.size = sizeof(rule.udp);
    rule.udp.val.dst_port = htons(dst_port_host);
    rule.udp.mask.dst_port = 0xFFFF;

    q->flow = ibv_create_flow(q->qp, &rule.attr);
    if (!q->flow) goto fail;

    return q;

fail:
    if (q->flow) ibv_destroy_flow(q->flow);
    if (q->mr) ibv_dereg_mr(q->mr);
    if (q->buf) free(q->buf);
    if (q->qp) ibv_destroy_qp(q->qp);
    if (q->rx_cq) ibv_destroy_cq(q->rx_cq);
    if (q->tx_cq) ibv_destroy_cq(q->tx_cq);
    if (q->rx_ch) ibv_destroy_comp_channel(q->rx_ch);
    free(q);
    return NULL;
}

void mlx5_qp_destroy(mlx5_qp_t *q) {
    if (!q) return;
    if (q->flow) ibv_destroy_flow(q->flow);
    if (q->qp) ibv_destroy_qp(q->qp);
    if (q->mr) ibv_dereg_mr(q->mr);
    if (q->buf) free(q->buf);
    if (q->rx_cq) ibv_destroy_cq(q->rx_cq);
    if (q->tx_cq) ibv_destroy_cq(q->tx_cq);
    if (q->rx_ch) ibv_destroy_comp_channel(q->rx_ch);
    free(q);
}

// Hybrid interrupt-driven sleep when RX CQ is idle: arms NIC MSI-X completion interrupt
// and sleeps on poll(rx_ch->fd) -> 0% CPU when idle, instant hardware wakeup on RX packet!
void mlx5_qp_wait_rx(mlx5_qp_t *q, int timeout_ms) {
    if (!q || !q->rx_ch) return;
    if (ibv_req_notify_cq(q->rx_cq, 0) != 0) return;
    struct pollfd pfd;
    pfd.fd = q->rx_ch->fd;
    pfd.events = POLLIN;
    pfd.revents = 0;
    if (poll(&pfd, 1, timeout_ms) > 0 && (pfd.revents & POLLIN)) {
        struct ibv_cq *ev_cq = NULL;
        void *ev_ctx = NULL;
        if (ibv_get_cq_event(q->rx_ch, &ev_cq, &ev_ctx) == 0) {
            ibv_ack_cq_events(ev_cq, 1);
        }
    }
}

static inline void reap_tx_completions(mlx5_qp_t *q) {
    struct ibv_wc wc[32];
    int n = ibv_poll_cq(q->tx_cq, 32, wc);
    if (n > 0) {
        uint32_t reaped = (uint32_t)n * MLX5_SIGNAL_INTERVAL;
        if (reaped >= q->tx_inflight) {
            q->tx_inflight = 0;
        } else {
            q->tx_inflight -= reaped;
        }
    }
}

int mlx5_qp_send_batch(
    mlx5_qp_t *q,
    const uint8_t *const *frames,
    const uint32_t *lens,
    uint32_t count
) {
    if (!q || count == 0) return 0;
    if (count > MLX5_MAX_BATCH) count = MLX5_MAX_BATCH;

    if (q->tx_inflight >= MLX5_RING_DEPTH - MLX5_MAX_BATCH) {
        reap_tx_completions(q);
        // If still full, spin briefly for hardware TX completion
        int spins = 0;
        while (q->tx_inflight >= MLX5_RING_DEPTH - count && spins < 10000) {
            reap_tx_completions(q);
            spins++;
        }
        if (q->tx_inflight >= MLX5_RING_DEPTH - count) {
            return 0; // WouldBlock
        }
    }

    struct ibv_sge sges[MLX5_MAX_BATCH];
    struct ibv_send_wr wrs[MLX5_MAX_BATCH];

    for (uint32_t i = 0; i < count; i++) {
        uint32_t len = lens[i];
        if (len > MLX5_SLOT_SIZE) len = MLX5_SLOT_SIZE;
        uint32_t slot = q->tx_head & MLX5_RING_MASK;
        q->tx_head++;
        uint8_t *dst = q->buf + (size_t)(MLX5_RING_DEPTH + slot) * MLX5_SLOT_SIZE;
        memcpy(dst, frames[i], len);

        sges[i].addr = (uintptr_t)dst;
        sges[i].length = len;
        sges[i].lkey = q->mr->lkey;

        memset(&wrs[i], 0, sizeof(wrs[i]));
        wrs[i].wr_id = slot;
        wrs[i].sg_list = &sges[i];
        wrs[i].num_sge = 1;
        wrs[i].opcode = IBV_WR_SEND;
        wrs[i].next = (i + 1 < count) ? &wrs[i + 1] : NULL;

        q->tx_unsignaled++;
        if (q->tx_unsignaled >= MLX5_SIGNAL_INTERVAL) {
            wrs[i].send_flags = IBV_SEND_SIGNALED;
            q->tx_unsignaled = 0;
        }
    }

    struct ibv_send_wr *bad = NULL;
    if (ibv_post_send(q->qp, &wrs[0], &bad) != 0) {
        return -1;
    }
    q->tx_inflight += count;
    if (q->tx_inflight >= MLX5_SIGNAL_INTERVAL) {
        reap_tx_completions(q);
    }
    return (int)count;
}

int mlx5_qp_recv_batch(
    mlx5_qp_t *q,
    uint8_t **out_bufs,
    const uint32_t *out_caps,
    uint32_t *out_lens,
    uint32_t max_count
) {
    if (!q || max_count == 0) return 0;
    if (max_count > MLX5_MAX_BATCH) max_count = MLX5_MAX_BATCH;

    struct ibv_wc wc[MLX5_MAX_BATCH];
    int n = ibv_poll_cq(q->rx_cq, (int)max_count, wc);
    if (n <= 0) return n;

    struct ibv_sge sges[MLX5_MAX_BATCH];
    struct ibv_recv_wr wrs[MLX5_MAX_BATCH];
    int delivered = 0;

    for (int i = 0; i < n; i++) {
        uint32_t slot = (uint32_t)wc[i].wr_id & MLX5_RING_MASK;
        uint8_t *src = q->buf + (size_t)slot * MLX5_SLOT_SIZE;

        if (wc[i].status == IBV_WC_SUCCESS && wc[i].byte_len > 0) {
            uint32_t len = wc[i].byte_len;
            if (len > out_caps[delivered]) len = out_caps[delivered];
            memcpy(out_bufs[delivered], src, len);
            out_lens[delivered] = len;
            delivered++;
        }

        sges[i].addr = (uintptr_t)src;
        sges[i].length = MLX5_SLOT_SIZE;
        sges[i].lkey = q->mr->lkey;
        memset(&wrs[i], 0, sizeof(wrs[i]));
        wrs[i].wr_id = slot;
        wrs[i].sg_list = &sges[i];
        wrs[i].num_sge = 1;
        wrs[i].next = (i + 1 < n) ? &wrs[i + 1] : NULL;
    }

    struct ibv_recv_wr *bad = NULL;
    ibv_post_recv(q->qp, &wrs[0], &bad);
    return delivered;
}
