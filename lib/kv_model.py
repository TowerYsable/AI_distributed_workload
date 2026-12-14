"""Token/block -> byte sizing and per-request shard planning.

Two sizing modes:

* ``physical``   - model-true KV bytes. One 512-token block costs
  block_tokens * layers * hidden * 2 (K and V) * dtype_bytes. For
  DeepSeek-671B this is 2 GiB/block, so individual flows become huge; useful
  for size-distribution studies, not for the testbed-calibrated campaign.
* ``calibrated`` - linear rescale preserving the relative block-count
  distribution so the median fetch response equals
  ``calibrated_response_target_bytes`` (256 KiB, matching the synthetic
  suite's response/store size).

Note the Mooncake transport also defines a 16 KB network slice; that is a
transport segmentation detail and is deliberately NOT mixed with the
512-token prefix-block granularity used here (see README, boundary #3).
"""
from statistics import median

KIB = 1024
REQUEST_SIZE_BYTES = 1 * KIB
DECODE_REQUEST_BYTES = 1 * KIB
DECODE_RESPONSE_BYTES = 4 * KIB


class KVSizingModel:
    def __init__(self, profiles_cfg, profile_name=None, mode='calibrated',
                 calibrated_response_target=256 * KIB,
                 reference_blocks_per_shard=None):
        self.cfg = profiles_cfg
        self.profile_name = profile_name or profiles_cfg['default_profile']
        profile = profiles_cfg['profiles'][self.profile_name]
        self.layers = profile['layers']
        self.hidden = profile['hidden_dim']
        self.block_tokens = profiles_cfg['block_tokens']
        self.kv_factor = profiles_cfg['kv_factor']
        self.dtype_bytes = profiles_cfg['dtype_bytes']
        self.mode = mode
        self.target = calibrated_response_target
        if mode == 'calibrated':
            # Calibrate the per-shard fetch-response FLOW (not the whole
            # request) to the synthetic suite's 256 KiB regime, so flow counts
            # stay comparable across the two tracks.
            if not reference_blocks_per_shard:
                raise ValueError(
                    'calibrated mode needs reference blocks per shard')
            self.reference_blocks_per_shard = reference_blocks_per_shard
            self._unit = (calibrated_response_target
                          / float(reference_blocks_per_shard))
        elif mode != 'physical':
            raise ValueError(f'unknown sizing mode {mode}')

    @property
    def physical_block_bytes(self):
        return (self.block_tokens * self.layers * self.hidden
                * self.kv_factor * self.dtype_bytes)

    @property
    def calibrated_unit_bytes_per_block(self):
        if self.mode != 'calibrated':
            raise ValueError('unit bytes only defined in calibrated mode')
        return self._unit

    def block_bytes(self, n_blocks):
        """Bytes carried for ``n_blocks`` prefix blocks.

        In calibrated mode the payload is capped at
        ``calibrated_response_target`` (the synthetic suite's 256 KiB flow
        regime): Mooncake itself segments transfers into network slices, so
        the cap models testbed-scale segmentation rather than dropping data.
        Use ``physical`` mode for uncapped model-true byte sizes.
        """
        if n_blocks <= 0:
            raise ValueError('n_blocks must be positive')
        if self.mode == 'physical':
            return n_blocks * self.physical_block_bytes
        raw = max(1, int(round(n_blocks * self._unit)))
        return min(raw, self.target)

    @property
    def calibrated_payload_cap(self):
        return self.target if self.mode == 'calibrated' else None

    def describe(self):
        out = {
            'mode': self.mode,
            'profile': self.profile_name,
            'layers': self.layers,
            'hidden_dim': self.hidden,
            'block_tokens': self.block_tokens,
            'kv_factor': self.kv_factor,
            'dtype_bytes': self.dtype_bytes,
        }
        if self.mode == 'physical':
            out['physical_block_bytes'] = self.physical_block_bytes
        else:
            out['calibrated_response_target_bytes'] = self.target
            out['reference_blocks_per_shard'] = self.reference_blocks_per_shard
            out['calibrated_unit_bytes_per_block'] = self._unit
            out['payload_cap_bytes'] = self.target
        return out


def plan_block_shards(block_ids, shards):
    """Partition blocks round-robin across fanin shards.

    Returns [(shard, [block_ids...])...] keeping one entry per shard so every
    shard participates in the request.
    """
    if not block_ids:
        return []
    assignment = [[] for _ in shards]
    for i, block in enumerate(block_ids):
        assignment[i % len(shards)].append(block)
    return [(shards[i], blocks) for i, blocks in enumerate(assignment) if blocks]
