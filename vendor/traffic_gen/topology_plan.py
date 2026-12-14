#!/usr/bin/python3
"""Topology capacity helpers used by supplemental synthetic workloads."""
from dataclasses import dataclass


@dataclass(frozen=True)
class TopologyPlan:
    world: int = 128
    leaf_size: int = 16
    spine_count: int = 8
    host_rate_bps: int = 100_000_000_000
    propagation_one_way_s: float = 0.000002

    def __post_init__(self):
        if self.world <= 0 or self.leaf_size <= 0 or self.spine_count <= 0:
            raise ValueError('topology counts must be positive')
        if self.world % self.leaf_size:
            raise ValueError('world must be divisible by leaf_size')
        if self.world // self.leaf_size != self.spine_count:
            # The checked-in 128-host topology has one uplink from each leaf to
            # each of eight spines.
            raise ValueError('spine_count must equal leaf count')

    @property
    def leaf_count(self):
        return self.world // self.leaf_size

    @property
    def leaf_uplink_capacity_bps(self):
        return self.spine_count * self.host_rate_bps

    def leaf_of(self, host):
        self.validate_host(host)
        return host // self.leaf_size

    def hosts_in_leaf(self, leaf):
        return list(range(leaf * self.leaf_size, (leaf + 1) * self.leaf_size))

    def validate_host(self, host):
        if not 0 <= host < self.world:
            raise ValueError(f'host {host} outside [0,{self.world})')

    def remote_hosts(self, host):
        local_leaf = self.leaf_of(host)
        return [h for h in range(self.world) if self.leaf_of(h) != local_leaf]

    def remote_k_shards(self, host, k_offsets):
        """Return K-role hosts outside the leaf containing ``host``."""
        local_leaf = self.leaf_of(host)
        out = []
        for leaf in range(self.leaf_count):
            if leaf == local_leaf:
                continue
            out.extend(leaf * self.leaf_size + off for off in k_offsets)
        return out

    def period_for_bytes_per_leaf(self, bytes_per_leaf, target_load):
        if not 0 < target_load <= 1:
            raise ValueError('target_load must be in (0,1]')
        if bytes_per_leaf <= 0:
            raise ValueError('bytes_per_leaf must be positive')
        return (bytes_per_leaf * 8.0) / (target_load * self.leaf_uplink_capacity_bps)
