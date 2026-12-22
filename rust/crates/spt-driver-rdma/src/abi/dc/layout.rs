//! Linux 64-bit rdma-core layouts. Keep the unused suffixes zeroed and
//! access only the public prefix of the library-owned QP and MR objects.
//! The header check in tests/abi.c verifies these offsets independently.

use super::Ptr;
use std::mem::{offset_of, size_of};

#[derive(Default)]
#[repr(C)]
pub(super) struct Port {
    pub state: u32,
    max_mtu: u32,
    pub mtu: u32,
    limits: [u32; 5],
    pkey_count: u16,
    pub lid: u16,
    attributes: [u8; 10],
    pub layer: u8,
    flags: u8,
    extensions: [u32; 2],
}

#[derive(Default)]
#[repr(C, align(8))]
pub(super) struct Entry {
    pub gid: [u8; 16],
    pub index: u32,
    pub port: u32,
    pub kind: u32,
    pub interface: u32,
}

#[derive(Default)]
#[repr(C)]
pub(super) struct Receive {
    pub context: Ptr,
    pub requests: u32,
    pub segments: u32,
    pub limit: u32,
}

#[derive(Default)]
#[repr(C)]
pub(super) struct Queue {
    pub context: Ptr,
    pub send: Ptr,
    pub receive: Ptr,
    pub shared: Ptr,
    pub max_send: u32,
    pub max_recv: u32,
    pub send_sge: u32,
    pub recv_sge: u32,
    pub inline_bytes: u32,
    pub kind: u32,
    pub signal_all: i32,
    pub mask: u32,
    pub pd: Ptr,
    pub extended: [u64; 8],
}

#[derive(Default)]
#[repr(C)]
pub(super) struct Mlx {
    pub mask: u64,
    pub flags: u32,
    pub reserved: u32,
    pub kind: u32,
    pub key: u64,
    pub operations: u64,
}

#[derive(Default)]
#[repr(C, align(8))]
pub(super) struct Address {
    pub destination: [u8; 16],
    pub flow: u32,
    pub gid_index: u8,
    pub hops: u8,
    pub traffic: u8,
    pub reserved: u8,
    pub lid: u16,
    pub service: u8,
    pub path: u8,
    pub rate: u8,
    pub global: u8,
    pub port: u8,
}

#[derive(Default)]
#[repr(C)]
pub(super) struct Modify {
    pub state: u32,
    pub current: u32,
    pub mtu: u32,
    pub attributes: [u32; 5],
    pub access: u32,
    pub limits: [u32; 5],
    pub address: Address,
    pub alternate: Address,
    pub pkey: u16,
    pub alternate_pkey: u16,
    pub control: [u8; 4],
    pub min_rnr: u8,
    pub port: u8,
    pub tail: [u8; 14],
}

pub(super) const QP_NUMBER: usize = 52;
pub(super) const MR_RKEY: usize = 40;

const _: () = {
    assert!(size_of::<Port>() == 56);
    assert!(offset_of!(Port, mtu) == 8);
    assert!(offset_of!(Port, lid) == 34);
    assert!(offset_of!(Port, layer) == 46);
    assert!(size_of::<Entry>() == 32);
    assert!(offset_of!(Entry, interface) == 28);
    assert!(size_of::<Receive>() == 24);
    assert!(size_of::<Queue>() == 136);
    assert!(offset_of!(Queue, kind) == 52);
    assert!(offset_of!(Queue, pd) == 64);
    assert!(size_of::<Mlx>() == 40);
    assert!(offset_of!(Mlx, kind) == 16);
    assert!(offset_of!(Mlx, key) == 24);
    assert!(size_of::<Modify>() == 144);
    assert!(offset_of!(Modify, access) == 32);
    assert!(offset_of!(Modify, address) == 56);
    assert!(offset_of!(Address, gid_index) == 20);
    assert!(offset_of!(Address, global) == 29);
    assert!(offset_of!(Modify, min_rnr) == 128);
    assert!(offset_of!(Modify, port) == 129);
};
