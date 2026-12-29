/* Optional build-host check. No RDMA device or link-time libraries needed. */
#include <infiniband/verbs.h>
#include <infiniband/mlx5dv.h>
#include <stddef.h>

#define SIZE(t, n) _Static_assert(sizeof(struct t) == n, #t " size")
#define OFFSET(t, f, n) _Static_assert(offsetof(struct t, f) == n, #t "." #f)
#define CHECK(t, n) _Static_assert((t) == n, #t " value")

SIZE(ibv_port_attr, 56);
OFFSET(ibv_port_attr, state, 0);
OFFSET(ibv_port_attr, active_mtu, 8);
OFFSET(ibv_port_attr, lid, 34);
OFFSET(ibv_port_attr, link_layer, 46);
SIZE(ibv_gid_entry, 32);
OFFSET(ibv_gid_entry, gid_index, 16);
OFFSET(ibv_gid_entry, port_num, 20);
OFFSET(ibv_gid_entry, gid_type, 24);
OFFSET(ibv_gid_entry, ndev_ifindex, 28);
OFFSET(ibv_mr, rkey, 40);
OFFSET(ibv_qp, qp_num, 52);
SIZE(ibv_srq_init_attr, 24);
OFFSET(ibv_srq_init_attr, attr.max_wr, 8);
OFFSET(ibv_srq_init_attr, attr.max_sge, 12);
SIZE(ibv_qp_init_attr_ex, 136);
OFFSET(ibv_qp_init_attr_ex, send_cq, 8);
OFFSET(ibv_qp_init_attr_ex, recv_cq, 16);
OFFSET(ibv_qp_init_attr_ex, srq, 24);
OFFSET(ibv_qp_init_attr_ex, cap.max_recv_wr, 36);
OFFSET(ibv_qp_init_attr_ex, cap.max_recv_sge, 44);
OFFSET(ibv_qp_init_attr_ex, qp_type, 52);
OFFSET(ibv_qp_init_attr_ex, comp_mask, 60);
OFFSET(ibv_qp_init_attr_ex, pd, 64);
SIZE(mlx5dv_qp_init_attr, 40);
OFFSET(mlx5dv_qp_init_attr, dc_init_attr.dc_type, 16);
OFFSET(mlx5dv_qp_init_attr, dc_init_attr.dct_access_key, 24);
SIZE(ibv_qp_attr, 144);
OFFSET(ibv_qp_attr, qp_state, 0);
OFFSET(ibv_qp_attr, path_mtu, 8);
OFFSET(ibv_qp_attr, qp_access_flags, 32);
OFFSET(ibv_qp_attr, ah_attr.grh.sgid_index, 76);
OFFSET(ibv_qp_attr, ah_attr.grh.hop_limit, 77);
OFFSET(ibv_qp_attr, ah_attr.is_global, 85);
OFFSET(ibv_qp_attr, ah_attr.port_num, 86);
OFFSET(ibv_qp_attr, min_rnr_timer, 128);
OFFSET(ibv_qp_attr, port_num, 129);
CHECK(IBV_PORT_ACTIVE, 4);
CHECK(IBV_LINK_LAYER_ETHERNET, 2);
CHECK(IBV_GID_TYPE_ROCE_V2, 2);
CHECK(IBV_QPT_DRIVER, 255);
CHECK(IBV_QP_INIT_ATTR_PD, 1);
CHECK(MLX5DV_QP_INIT_ATTR_MASK_DC, 2);
CHECK(MLX5DV_DCTYPE_DCT, 1);
CHECK(IBV_QPS_INIT, 1);
CHECK(IBV_QPS_RTR, 2);
CHECK(IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_LOCAL_WRITE, 7);
CHECK(IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS, 57);
CHECK(IBV_QP_STATE | IBV_QP_MIN_RNR_TIMER | IBV_QP_PATH_MTU | IBV_QP_AV, 33153);
