"""Host role layout for the 128-host / 8-leaf topology.

Mirrors ``vendor/traffic_gen/supplemental_gen.kv_roles`` (per leaf: prefill P at
offsets 0-3, decoder D at 4-5, KV shard K at 6-15) so trace-driven flows land
on exactly the same role assignment as the synthetic parity track.

Placement is round/slot-aware and reproduces the synthetic round scaffold one
to one: every round contains :data:`REQUESTS_PER_ROUND` requests (8 leaves x
2 decoders), hot shard sets rotate per round (not per request) and prefill
sources rotate across the four P hosts per round. Because each trace-driven
flow occupies the same (round, slot, shard) position as a synthetic flow but
is never larger than its 256 KiB counterpart, per-host load is structurally
bounded by the synthetic envelope that ns-3 is known to drain.
"""
from supplemental_gen import kv_roles, hot_prefix_candidates

# 8 leaves x 2 decoder hosts per synthetic round.
REQUESTS_PER_ROUND = 16


class RoleLayout:
    def __init__(self, topo):
        self.topo = topo
        self.roles, self.p_offsets, self.d_offsets, self.k_offsets = kv_roles(topo)

    # -- round / slot scaffolding --------------------------------------------
    def round_slot(self, ordinal):
        """Return (round_index, slot) for the ordinal-th trace request."""
        return ordinal // REQUESTS_PER_ROUND, ordinal % REQUESTS_PER_ROUND

    def decoder_leaf_for_slot(self, slot):
        """Slots 0..7 and 8..15 each cover leaves 0..7 once."""
        return slot % self.topo.leaf_count

    def decoder_index_for_slot(self, slot):
        """Two decoders per leaf: slots 0..7 use D0, slots 8..15 use D1."""
        return slot // self.topo.leaf_count

    def decoder_for(self, leaf, decoder_index):
        off = self.d_offsets[decoder_index % len(self.d_offsets)]
        return leaf * self.topo.leaf_size + off

    # -- per-role host lookup -------------------------------------------------
    def prefill_host(self, leaf, round_index, shard_index):
        """Rotate the P offset with the round so short requests balance.

        Variable miss-block counts would otherwise pin every request's first
        store to P offset 0 (the synthetic suite avoids this only because its
        requests always fan out to all shards). Rotating the base offset per
        round spreads single-shard stores evenly across the four P hosts.
        """
        off = self.p_offsets[
            (round_index + shard_index) % len(self.p_offsets)]
        return leaf * self.topo.leaf_size + off

    def prefill_host_ordinal(self, leaf, ordinal, shard_index):
        """Rotate the P offset by the global request ordinal.

        The round-based :meth:`prefill_host` pins every single-shard store of
        a round to the same offset (``s_idx=0`` always), over-concentrating
        miss-store traffic on one P host per leaf. Keying the rotation on the
        global ordinal spreads single-shard stores across all four P hosts
        even inside one round. Placement-only change: trace content is
        untouched.
        """
        off = self.p_offsets[
            (ordinal + shard_index) % len(self.p_offsets)]
        return leaf * self.topo.leaf_size + off

    def kv_hosts_in_leaf(self, leaf):
        return [leaf * self.topo.leaf_size + off for off in self.k_offsets]

    # -- shard selection ------------------------------------------------------
    def remote_shards(self, decoder, fanin, rng):
        """Random fanin sample of remote K-role shards."""
        candidates = self.topo.remote_k_shards(decoder, self.k_offsets)
        return rng.sample(candidates, min(fanin, len(candidates)))

    def hot_shards(self, round_index, decoder_leaf, fanin):
        """Affinity-sharded hot prefix candidates, same helper as synthetic.

        The hot set rotates with the round (exactly as
        ``supplemental_gen.hot_prefix_candidates``), so the per-round fan-in
        burst is absorbed by quiet rounds in which each host leaves the hot
        set; passing the request ordinal here would rotate per request and
        concentrate window-average load on a small fixed hot pool.
        """
        return hot_prefix_candidates(
            self.topo, round_index, decoder_leaf, fanin)

    # -- roles manifests ------------------------------------------------------
    def kv_role_manifest(self):
        return dict(self.roles)

    def uniform_role_manifest(self, role='M'):
        return {str(host): role for host in range(self.topo.world)}
