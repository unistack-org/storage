package main

import (
	"fmt"
	"strings"
)

// emittedFile is one generated Go source file.
type emittedFile struct {
	name string
	body string
}

// genSpec is a curated list of kernel symbols to emit as Go constants.
//
// Three kinds of values:
//
//   - const: the symbol's value is already the final constant
//     (an #define of an arithmetic expression, an enum entry, a string
//     macro). Emitted as-is.
//   - shift: the kernel defines a raw bit NUMBER (the virtio feature-bit
//     style: VIRTIO_BLK_F_SIZE_MAX 1, VIRTIO_F_VERSION_1 32, ...). The
//     emitted value is 1 << bit, which is what the rest of the daemon
//     expects.
//   - size: the emitted value is the computed sizeof() of the struct,
//     from the layout engine.
//
// Everything here is curated: the generator fails loudly if a listed
// symbol does not parse or evaluate to the expected value. The full
// header surface is parsed, but only this list is emitted.
type genSpec struct {
	file    string
	comment string
	name    string
	kind    string // "const", "shift", "size", "str"
	sym     string // kernel symbol ("" for size: use sizeOf)
	sizeOf  string // struct name (kind "size")
	want    uint64 // expected value (0 = "any" — still checked to parse)
}

// specs is the full curated constant list. Go names keep the existing
// consumer names where they exist (see the pkg/* const blocks they
// replace); kernel symbols are recorded in the comment of each constant.
var specs = []genSpec{
	// ---- io_uring ----
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IORING_OP_NOP", kind: "const", sym: "IORING_OP_NOP", want: 0},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IORING_OP_READV", kind: "const", sym: "IORING_OP_READV", want: 1},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IORING_OP_WRITEV", kind: "const", sym: "IORING_OP_WRITEV", want: 2},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IORING_OP_READ_FIXED", kind: "const", sym: "IORING_OP_READ_FIXED", want: 4},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IORING_OP_WRITE_FIXED", kind: "const", sym: "IORING_OP_WRITE_FIXED", want: 5},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IORING_OP_READ", kind: "const", sym: "IORING_OP_READ", want: 22},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IORING_OP_WRITE", kind: "const", sym: "IORING_OP_WRITE", want: 23},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IOSQE_FIXED_FILE", kind: "const", sym: "IOSQE_FIXED_FILE", want: 1 << 0},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IORING_REGISTER_BUFFERS", kind: "const", sym: "IORING_REGISTER_BUFFERS", want: 0},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IORING_UNREGISTER_BUFFERS", kind: "const", sym: "IORING_UNREGISTER_BUFFERS", want: 1},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IORING_REGISTER_FILES", kind: "const", sym: "IORING_REGISTER_FILES", want: 2},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IORING_UNREGISTER_FILES", kind: "const", sym: "IORING_UNREGISTER_FILES", want: 3},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IORING_ENTER_GETEVENTS", kind: "const", sym: "IORING_ENTER_GETEVENTS", want: 1 << 0},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h (io_sqring_offsets)",
		name: "IORING_OFF_SQ_RING", kind: "const", sym: "IORING_OFF_SQ_RING", want: 0},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h (io_sqring_offsets)",
		name: "IORING_OFF_CQ_RING", kind: "const", sym: "IORING_OFF_CQ_RING", want: 0x8000000},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h (io_sqring_offsets)",
		name: "IORING_OFF_SQES", kind: "const", sym: "IORING_OFF_SQES", want: 0x10000000},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IO_URING_SQE_SIZE", kind: "size", sizeOf: "io_uring_sqe", want: 64},
	{file: "iouring_consts.go", comment: "uapi/linux/io_uring.h",
		name: "IO_URING_CQE_SIZE", kind: "size", sizeOf: "io_uring_cqe", want: 16},

	// ---- vduse ----
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_API_VERSION", kind: "const", sym: "VDUSE_API_VERSION", want: 0},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_API_VERSION_1", kind: "const", sym: "VDUSE_API_VERSION_1", want: 1},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_NAME_MAX", kind: "const", sym: "VDUSE_NAME_MAX", want: 256},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_ACCESS_RO", kind: "const", sym: "VDUSE_ACCESS_RO", want: 0x1},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_ACCESS_WO", kind: "const", sym: "VDUSE_ACCESS_WO", want: 0x2},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_ACCESS_RW", kind: "const", sym: "VDUSE_ACCESS_RW", want: 0x3},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_EVENTFD_DEASSIGN", kind: "const", sym: "VDUSE_EVENTFD_DEASSIGN", want: 0xFFFFFFFFFFFFFFFF},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOVA_CAP_UMEM", kind: "const", sym: "VDUSE_IOVA_CAP_UMEM", want: 1 << 0},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h (enum vduse_req_result)",
		name: "VDUSE_REQ_RESULT_OK", kind: "const", sym: "VDUSE_REQ_RESULT_OK", want: 0},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h (enum vduse_req_result)",
		name: "VDUSE_REQ_RESULT_FAILED", kind: "const", sym: "VDUSE_REQ_RESULT_FAILED", want: 1},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h (enum vduse_req_type)",
		name: "VDUSE_GET_VQ_STATE", kind: "const", sym: "VDUSE_GET_VQ_STATE", want: 0},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h (enum vduse_req_type)",
		name: "VDUSE_SET_STATUS", kind: "const", sym: "VDUSE_SET_STATUS", want: 1},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h (enum vduse_req_type)",
		name: "VDUSE_UPDATE_IOTLB", kind: "const", sym: "VDUSE_UPDATE_IOTLB", want: 2},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h (enum vduse_req_type)",
		name: "VDUSE_SET_VQ_GROUP_ASID", kind: "const", sym: "VDUSE_SET_VQ_GROUP_ASID", want: 3},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_GET_API_VERSION", kind: "const", sym: "VDUSE_GET_API_VERSION", want: 0x80088100},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_SET_API_VERSION", kind: "const", sym: "VDUSE_SET_API_VERSION", want: 0x40088101},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_CREATE_DEV", kind: "const", sym: "VDUSE_CREATE_DEV", want: 0x41508102},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_DESTROY_DEV", kind: "const", sym: "VDUSE_DESTROY_DEV", want: 0x41008103},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_IOTLB_GET_FD", kind: "const", sym: "VDUSE_IOTLB_GET_FD", want: 0xc0208110},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_DEV_GET_FEATURES", kind: "const", sym: "VDUSE_DEV_GET_FEATURES", want: 0x80088111},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_DEV_SET_CONFIG", kind: "const", sym: "VDUSE_DEV_SET_CONFIG", want: 0x40088112},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_DEV_INJECT_CONFIG_IRQ", kind: "const", sym: "VDUSE_DEV_INJECT_CONFIG_IRQ", want: 0x00008113},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_VQ_SETUP", kind: "const", sym: "VDUSE_VQ_SETUP", want: 0x40208114},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_VQ_GET_INFO", kind: "const", sym: "VDUSE_VQ_GET_INFO", want: 0xc0308115},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_VQ_SETUP_KICKFD", kind: "const", sym: "VDUSE_VQ_SETUP_KICKFD", want: 0x40088116},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_VQ_INJECT_IRQ", kind: "const", sym: "VDUSE_VQ_INJECT_IRQ", want: 0x40048117},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_IOTLB_REG_UMEM", kind: "const", sym: "VDUSE_IOTLB_REG_UMEM", want: 0x40308118},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_IOTLB_DEREG_UMEM", kind: "const", sym: "VDUSE_IOTLB_DEREG_UMEM", want: 0x40308119},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_IOTLB_GET_INFO", kind: "const", sym: "VDUSE_IOTLB_GET_INFO", want: 0xc030811a},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_IOC_IOTLB_GET_FD2", kind: "const", sym: "VDUSE_IOTLB_GET_FD2", want: 0xc050811b},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_DEV_REQUEST_SIZE", kind: "size", sizeOf: "vduse_dev_request", want: 152},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_DEV_RESPONSE_SIZE", kind: "size", sizeOf: "vduse_dev_response", want: 152},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_DEV_CONFIG_SIZE", kind: "size", sizeOf: "vduse_dev_config", want: 336},
	{file: "vduse_consts.go", comment: "uapi/linux/vduse.h",
		name: "VDUSE_DEV_MSG_SIZE", kind: "size", sizeOf: "vduse_dev_request", want: 152},

	// ---- virtio ----
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_blk.h",
		name: "VIRTIO_ID_BLOCK", kind: "const", sym: "VIRTIO_ID_BLOCK", want: 2},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_blk.h (bit number)",
		name: "VIRTIO_BLK_F_SIZE_MAX", kind: "shift", sym: "VIRTIO_BLK_F_SIZE_MAX", want: 1 << 1},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_blk.h (bit number)",
		name: "VIRTIO_BLK_F_SEG_MAX", kind: "shift", sym: "VIRTIO_BLK_F_SEG_MAX", want: 1 << 2},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_blk.h (bit number)",
		name: "VIRTIO_BLK_F_GEOMETRY", kind: "shift", sym: "VIRTIO_BLK_F_GEOMETRY", want: 1 << 4},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_blk.h (bit number)",
		name: "VIRTIO_BLK_F_BLK_SIZE", kind: "shift", sym: "VIRTIO_BLK_F_BLK_SIZE", want: 1 << 6},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_blk.h (bit number)",
		name: "VIRTIO_BLK_F_TOPOLOGY", kind: "shift", sym: "VIRTIO_BLK_F_TOPOLOGY", want: 1 << 10},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_blk.h (bit number)",
		name: "VIRTIO_BLK_F_RO", kind: "shift", sym: "VIRTIO_BLK_F_RO", want: 1 << 5},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_blk.h (bit number)",
		name: "VIRTIO_BLK_F_FLUSH", kind: "shift", sym: "VIRTIO_BLK_F_FLUSH", want: 1 << 9},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_blk.h (bit number)",
		name: "VIRTIO_BLK_F_MQ", kind: "shift", sym: "VIRTIO_BLK_F_MQ", want: 1 << 12},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_blk.h (bit number)",
		name: "VIRTIO_BLK_F_DISCARD", kind: "shift", sym: "VIRTIO_BLK_F_DISCARD", want: 1 << 13},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_blk.h (bit number)",
		name: "VIRTIO_BLK_F_WRITE_ZEROES", kind: "shift", sym: "VIRTIO_BLK_F_WRITE_ZEROES", want: 1 << 14},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_config.h (bit number)",
		name: "VIRTIO_F_VERSION_1", kind: "shift", sym: "VIRTIO_F_VERSION_1", want: 1 << 32},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_config.h (bit number)",
		name: "VIRTIO_F_ACCESS_PLATFORM", kind: "shift", sym: "VIRTIO_F_ACCESS_PLATFORM", want: 1 << 33},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_ring.h (bit number)",
		name: "VIRTIO_RING_F_INDIRECT_DESC", kind: "shift", sym: "VIRTIO_RING_F_INDIRECT_DESC", want: 1 << 28},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_config.h (enum virtio_config_status)",
		name: "VIRTIO_CONFIG_S_ACKNOWLEDGE", kind: "const", sym: "VIRTIO_CONFIG_S_ACKNOWLEDGE", want: 1},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_config.h (enum virtio_config_status)",
		name: "VIRTIO_CONFIG_S_DRIVER", kind: "const", sym: "VIRTIO_CONFIG_S_DRIVER", want: 2},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_config.h (enum virtio_config_status)",
		name: "VIRTIO_CONFIG_S_DRIVER_OK", kind: "const", sym: "VIRTIO_CONFIG_S_DRIVER_OK", want: 4},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_config.h (enum virtio_config_status)",
		name: "VIRTIO_CONFIG_S_FEATURES_OK", kind: "const", sym: "VIRTIO_CONFIG_S_FEATURES_OK", want: 8},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_config.h (enum virtio_config_status)",
		name: "VIRTIO_CONFIG_S_FAILED", kind: "const", sym: "VIRTIO_CONFIG_S_FAILED", want: 128},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_ring.h",
		name: "VRING_DESC_F_NEXT", kind: "const", sym: "VRING_DESC_F_NEXT", want: 1},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_ring.h",
		name: "VRING_DESC_F_WRITE", kind: "const", sym: "VRING_DESC_F_WRITE", want: 2},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_ring.h",
		name: "VRING_DESC_F_INDIRECT", kind: "const", sym: "VRING_DESC_F_INDIRECT", want: 4},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_blk.h",
		name: "VIRTIO_BLK_CONFIG_SIZE", kind: "size", sizeOf: "virtio_blk_config", want: 96},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_blk.h",
		name: "VIRTIO_BLK_OUTHDR_SIZE", kind: "size", sizeOf: "virtio_blk_outhdr", want: 16},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_ring.h",
		name: "VRING_DESC_SIZE", kind: "size", sizeOf: "vring_desc", want: 16},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_ring.h",
		name: "VRING_PACKED_DESC_SIZE", kind: "size", sizeOf: "vring_packed_desc", want: 16},
	{file: "virtio_consts.go", comment: "uapi/linux/virtio_ring.h",
		name: "VRING_USED_ELEM_SIZE", kind: "size", sizeOf: "vring_used_elem", want: 8},

	// ---- genetlink / netlink / nbd-netlink ----
	{file: "genl_consts.go", comment: "uapi/linux/genetlink.h",
		name: "GENL_ID_CTRL", kind: "const", sym: "GENL_ID_CTRL", want: 16},
	{file: "genl_consts.go", comment: "uapi/linux/genetlink.h",
		name: "GENL_HDRLEN", kind: "const", sym: "GENL_HDRLEN", want: 4},
	{file: "genl_consts.go", comment: "uapi/linux/genetlink.h (enum)",
		name: "CTRL_CMD_NEWFAMILY", kind: "const", sym: "CTRL_CMD_NEWFAMILY", want: 1},
	{file: "genl_consts.go", comment: "uapi/linux/genetlink.h (enum)",
		name: "CTRL_CMD_GETFAMILY", kind: "const", sym: "CTRL_CMD_GETFAMILY", want: 3},
	{file: "genl_consts.go", comment: "uapi/linux/genetlink.h (enum)",
		name: "CTRL_ATTR_FAMILY_ID", kind: "const", sym: "CTRL_ATTR_FAMILY_ID", want: 1},
	{file: "genl_consts.go", comment: "uapi/linux/genetlink.h (enum)",
		name: "CTRL_ATTR_FAMILY_NAME", kind: "const", sym: "CTRL_ATTR_FAMILY_NAME", want: 2},
	{file: "genl_consts.go", comment: "uapi/linux/netlink.h",
		name: "NLMSG_HDRLEN", kind: "const", sym: "NLMSG_HDRLEN", want: 16},
	{file: "genl_consts.go", comment: "uapi/linux/netlink.h",
		name: "NLA_HDRLEN", kind: "const", sym: "NLA_HDRLEN", want: 4},
	{file: "genl_consts.go", comment: "uapi/linux/netlink.h",
		name: "NLM_F_REQUEST", kind: "const", sym: "NLM_F_REQUEST", want: 1},
	{file: "genl_consts.go", comment: "uapi/linux/netlink.h",
		name: "NLM_F_ACK", kind: "const", sym: "NLM_F_ACK", want: 4},
	{file: "genl_consts.go", comment: "uapi/linux/netlink.h (enum)",
		name: "NLMSG_OVERRUN", kind: "const", sym: "NLMSG_OVERRUN", want: 4},
	{file: "genl_consts.go", comment: "uapi/linux/netlink.h (enum)",
		name: "NLMSG_ERROR", kind: "const", sym: "NLMSG_ERROR", want: 2},
	{file: "genl_consts.go", comment: "uapi/linux/netlink.h (enum)",
		name: "NLMSG_DONE", kind: "const", sym: "NLMSG_DONE", want: 3},
	{file: "genl_consts.go", comment: "uapi/linux/netlink.h",
		name: "NLA_F_NESTED", kind: "const", sym: "NLA_F_NESTED", want: 1 << 15},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h",
		name: "NBD_GENL_FAMILY_NAME", kind: "str", sym: "NBD_GENL_FAMILY_NAME", want: 0},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h",
		name: "NBD_GENL_VERSION", kind: "const", sym: "NBD_GENL_VERSION", want: 1},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h (enum nbd_attr)",
		name: "NBD_ATTR_INDEX", kind: "const", sym: "NBD_ATTR_INDEX", want: 1},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h (enum nbd_attr)",
		name: "NBD_ATTR_SIZE_BYTES", kind: "const", sym: "NBD_ATTR_SIZE_BYTES", want: 2},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h (enum nbd_attr)",
		name: "NBD_ATTR_BLOCK_SIZE_BYTES", kind: "const", sym: "NBD_ATTR_BLOCK_SIZE_BYTES", want: 3},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h (enum nbd_attr)",
		name: "NBD_ATTR_TIMEOUT", kind: "const", sym: "NBD_ATTR_TIMEOUT", want: 4},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h (enum nbd_attr)",
		name: "NBD_ATTR_SERVER_FLAGS", kind: "const", sym: "NBD_ATTR_SERVER_FLAGS", want: 5},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h (enum nbd_attr)",
		name: "NBD_ATTR_CLIENT_FLAGS", kind: "const", sym: "NBD_ATTR_CLIENT_FLAGS", want: 6},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h (enum nbd_attr)",
		name: "NBD_ATTR_SOCKETS", kind: "const", sym: "NBD_ATTR_SOCKETS", want: 7},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h (enum nbd_attr)",
		name: "NBD_ATTR_DEAD_CONN_TIMEOUT", kind: "const", sym: "NBD_ATTR_DEAD_CONN_TIMEOUT", want: 8},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h (enum nbd_attr)",
		name: "NBD_ATTR_BACKEND_IDENTIFIER", kind: "const", sym: "NBD_ATTR_BACKEND_IDENTIFIER", want: 10},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h (enum nbd_sock_item_attr)",
		name: "NBD_SOCK_ITEM", kind: "const", sym: "NBD_SOCK_ITEM", want: 1},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h (enum nbd_sock_attr)",
		name: "NBD_SOCK_FD", kind: "const", sym: "NBD_SOCK_FD", want: 1},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h (enum nbd_cmd)",
		name: "NBD_CMD_CONNECT", kind: "const", sym: "NBD_CMD_CONNECT", want: 1},
	{file: "genl_consts.go", comment: "uapi/linux/nbd-netlink.h (enum nbd_cmd)",
		name: "NBD_CMD_DISCONNECT", kind: "const", sym: "NBD_CMD_DISCONNECT", want: 2},

	// ---- NBD protocol ----
	{file: "nbd_consts.go", comment: "uapi/linux/nbd.h",
		name: "NBD_FLAG_HAS_FLAGS", kind: "const", sym: "NBD_FLAG_HAS_FLAGS", want: 1 << 0},
	{file: "nbd_consts.go", comment: "uapi/linux/nbd.h",
		name: "NBD_FLAG_READ_ONLY", kind: "const", sym: "NBD_FLAG_READ_ONLY", want: 1 << 1},
	{file: "nbd_consts.go", comment: "uapi/linux/nbd.h",
		name: "NBD_FLAG_SEND_FLUSH", kind: "const", sym: "NBD_FLAG_SEND_FLUSH", want: 1 << 2},
	{file: "nbd_consts.go", comment: "uapi/linux/nbd.h",
		name: "NBD_FLAG_SEND_FUA", kind: "const", sym: "NBD_FLAG_SEND_FUA", want: 1 << 3},
	{file: "nbd_consts.go", comment: "uapi/linux/nbd.h",
		name: "NBD_FLAG_ROTATIONAL", kind: "const", sym: "NBD_FLAG_ROTATIONAL", want: 1 << 4},
	{file: "nbd_consts.go", comment: "uapi/linux/nbd.h",
		name: "NBD_FLAG_SEND_TRIM", kind: "const", sym: "NBD_FLAG_SEND_TRIM", want: 1 << 5},
	{file: "nbd_consts.go", comment: "uapi/linux/nbd.h",
		name: "NBD_FLAG_SEND_WRITE_ZEROES", kind: "const", sym: "NBD_FLAG_SEND_WRITE_ZEROES", want: 1 << 6},
	{file: "nbd_consts.go", comment: "uapi/linux/nbd.h",
		name: "NBD_FLAG_CAN_MULTI_CONN", kind: "const", sym: "NBD_FLAG_CAN_MULTI_CONN", want: 1 << 8},
	{file: "nbd_consts.go", comment: "uapi/linux/nbd.h",
		name: "NBD_CFLAG_DESTROY_ON_DISCONNECT", kind: "const", sym: "NBD_CFLAG_DESTROY_ON_DISCONNECT", want: 1 << 0},
	{file: "nbd_consts.go", comment: "uapi/linux/nbd.h",
		name: "NBD_CFLAG_DISCONNECT_ON_CLOSE", kind: "const", sym: "NBD_CFLAG_DISCONNECT_ON_CLOSE", want: 1 << 1},
	{file: "nbd_consts.go", comment: "uapi/linux/nbd.h",
		name: "NBD_REQUEST_MAGIC", kind: "const", sym: "NBD_REQUEST_MAGIC", want: 0x25609513},
	{file: "nbd_consts.go", comment: "uapi/linux/nbd.h",
		name: "NBD_REPLY_MAGIC", kind: "const", sym: "NBD_REPLY_MAGIC", want: 0x67446698},
	{file: "nbd_consts.go", comment: "uapi/linux/nbd.h",
		name: "NBD_REQUEST_SIZE", kind: "size", sizeOf: "nbd_request", want: 28},
	{file: "nbd_consts.go", comment: "uapi/linux/nbd.h",
		name: "NBD_REPLY_SIZE", kind: "size", sizeOf: "nbd_reply", want: 16},
}

type fileBuilder struct {
	files map[string]*strings.Builder
	order []string
	seen  map[string]bool // Go name uniqueness across the package
}

func newFileBuilder() *fileBuilder {
	return &fileBuilder{
		files: map[string]*strings.Builder{},
		seen:  map[string]bool{},
	}
}

func (fb *fileBuilder) start(file, headerComment string) {
	if fb.files[file] != nil {
		return
	}
	b := new(strings.Builder)
	fmt.Fprintf(b, "// Code generated by go run ./gen; DO NOT EDIT.\n")
	fmt.Fprintf(b, "// Generated from Linux kernel uapi headers, see internal/kernelabi/headers/VERSION.\n")
	fmt.Fprintf(b, "// %s\n\n", headerComment)
	fmt.Fprintf(b, "package kernelabi\n\n")
	fb.files[file] = b
	fb.order = append(fb.order, file)
}

func (fb *fileBuilder) addConst(s genSpec, val interface{}) {
	key := s.file + "/" + s.name
	if fb.seen[key] {
		// Duplicate (e.g. alias emitted twice) — allow, do not re-emit.
		return
	}
	fb.seen[key] = true
	b := fb.files[s.file]
	if s.comment != "" {
		fmt.Fprintf(b, "// %s\n", s.comment)
	}
	fmt.Fprintf(b, "const %s = %v\n\n", s.name, val)
}

// addStrConst emits a string constant.
func (fb *fileBuilder) addStrConst(s genSpec, v string) {
	key := s.file + "/" + s.name
	fb.seen[key] = true
	b := fb.files[s.file]
	if s.comment != "" {
		fmt.Fprintf(b, "// %s\n", s.comment)
	}
	fmt.Fprintf(b, "const %s = %q\n\n", s.name, v)
}

// emitter resolves the curated spec list and renders the output files.
type emitter struct {
	version string
	pr      *parser
	lay     *layout
	fb      *fileBuilder
}

func newEmitter(version string, pr *parser, lay *layout) *emitter {
	return &emitter{
		version: version,
		pr:      pr,
		lay:     lay,
		fb:      newFileBuilder(),
	}
}

// resolveValue computes the resolved value (num), the Go expression to emit
// (goExpr), and whether the value is a string literal (isStr).
func (em *emitter) resolveValue(s genSpec) (num uint64, goExpr string, isStr bool, err error) {
	ev := newEvaluator(em.pr.defs, em.pr)
	switch s.kind {
	case "const":
		v, err := ev.eval(s.sym)
		if err != nil {
			return 0, "", false, fmt.Errorf("%s: %w", s.sym, err)
		}
		return v, fmt.Sprintf("0x%x", v), false, nil
	case "shift":
		bit, err := ev.eval(s.sym)
		if err != nil {
			return 0, "", false, fmt.Errorf("%s: %w", s.sym, err)
		}
		return 1 << bit, fmt.Sprintf("1 << %d", bit), false, nil
	case "size":
		lr, err := em.lay.structSize(s.sizeOf)
		if err != nil {
			return 0, "", false, fmt.Errorf("sizeof %s: %w", s.sizeOf, err)
		}
		return lr.Size, fmt.Sprintf("%d", lr.Size), false, nil
	case "str":
		body, ok := em.pr.defs.defs[s.sym]
		if !ok {
			return 0, "", true, fmt.Errorf("%s: macro not found", s.sym)
		}
		body = strings.TrimSpace(body)
		if len(body) < 2 || body[0] != '"' {
			return 0, "", true, fmt.Errorf("%s: not a string macro", s.sym)
		}
		return 0, strings.Trim(body, "\""), true, nil
	}
	return 0, "", false, fmt.Errorf("unknown kind %q", s.kind)
}

// files resolves the spec list and returns the rendered files, verifying
// each against its `want` value.
func (em *emitter) files() []emittedFile {
	// Version file.
	vb := new(strings.Builder)
	fmt.Fprintf(vb, "// Code generated by go run ./gen; DO NOT EDIT.\n\n")
	fmt.Fprintf(vb, "package kernelabi\n\n")
	fmt.Fprintf(vb, "// KernelVersion is the pinned Linux kernel release the vendored uapi\n")
	fmt.Fprintf(vb, "// headers (and hence every constant in this package) come from.\n")
	fmt.Fprintf(vb, "const KernelVersion = %q\n", em.version)
	out := []emittedFile{{name: "version_consts.go", body: vb.String()}}

	grouped := map[string][]genSpec{}
	var order []string
	for _, s := range specs {
		if grouped[s.file] == nil {
			order = append(order, s.file)
		}
		grouped[s.file] = append(grouped[s.file], s)
	}

	for _, f := range order {
		entries := grouped[f]
		hdr := "Generated from: " + strings.Join(uniqueHeaders(entries), ", ")
		em.fb.start(f, hdr)
		for _, s := range entries {
			num, goExpr, isStr, err := em.resolveValue(s)
			if err != nil {
				panic(fmt.Sprintf("gen: %s", err))
			}
			if isStr {
				em.fb.addStrConst(s, goExpr)
			} else {
				em.fb.addConst(s, goExpr)
			}
			// Verify the expected value (if pinned) matches what we
			// computed, so drift in a vendored header fails loudly.
			if s.kind != "str" && s.want != 0 && num != s.want {
				panic(fmt.Sprintf("gen: %s = %d, expected %d (kernel %s drift?)",
					s.name, num, s.want, em.version))
			}
		}
	}

	for _, f := range em.fb.order {
		body := strings.TrimRight(em.fb.files[f].String(), "\n")
		out = append(out, emittedFile{name: f, body: body + "\n"})
	}
	return out
}

func uniqueHeaders(entries []genSpec) []string {
	seen := map[string]bool{}
	var out []string
	for _, e := range entries {
		if !seen[e.comment] {
			seen[e.comment] = true
			out = append(out, e.comment)
		}
	}
	return out
}
