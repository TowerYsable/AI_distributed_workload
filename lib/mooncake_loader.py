"""Mooncake FAST25 trace loader and prefix-block classifier.

The four Mooncake JSONL traces carry only anonymized request-level data:
``timestamp`` (ms), ``input_length``, ``output_length`` and ``hash_ids``, a
list of 512-token prefix-block hashes. Equal hashes mean equal prefix blocks,
so hit / miss / hot status can be decided unambiguously without any text.

Classification of a block occurrence within a request:

* ``miss``  - first time the block hash is seen in arrival order;
* ``hot``   - seen before AND the block's global frequency reaches the
              configured hot-set quantile (default: 90th percentile);
* ``hit``   - every other previously seen block.

The loader also verifies SHA-256 checksums recorded in provenance.json so a
corrupted or swapped trace fails fast.
"""
import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path

from . import MOONCAKE_ROOT


def trace_path(filename):
    return MOONCAKE_ROOT / filename


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()


def load_provenance():
    with (MOONCAKE_ROOT / 'provenance.json').open() as f:
        return json.load(f)


def verify_trace_file(filename):
    """Checksum a Mooncake trace against provenance.json; return metadata."""
    provenance = load_provenance()
    meta = provenance['files'][filename]
    actual = sha256_file(trace_path(filename))
    if actual != meta['sha256']:
        raise ValueError(
            f'{filename}: sha256 mismatch '
            f'(expected {meta["sha256"]}, got {actual})')
    return meta


def load_raw(filename, verify=True):
    """Read a JSONL trace into a list of request dicts in arrival order."""
    path = trace_path(filename)
    if verify:
        verify_trace_file(filename)
    requests = []
    with path.open() as f:
        for line in f:
            line = line.strip()
            if line:
                requests.append(json.loads(line))
    return requests


def _quantile_threshold(values, quantile):
    """Smallest value v such that at least ``quantile`` of values are <= v."""
    if not 0 < quantile < 1:
        raise ValueError('quantile must be in (0,1)')
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(len(ordered) * quantile))
    return ordered[idx]


@dataclass
class ClassifiedRequest:
    index: int
    timestamp_ms: float
    input_length: int
    output_length: int
    hash_ids: list
    miss_blocks: list = field(default_factory=list)
    hit_blocks: list = field(default_factory=list)
    hot_blocks: list = field(default_factory=list)

    @property
    def has_miss(self):
        return bool(self.miss_blocks)

    @property
    def has_hit(self):
        return bool(self.hit_blocks)

    @property
    def has_hot(self):
        return bool(self.hot_blocks)

    @property
    def block_count(self):
        return len(self.hash_ids)

    def dominant_label(self):
        """Label used by the mixed workload's per-request marking."""
        counts = {
            'miss': len(self.miss_blocks),
            'hot': len(self.hot_blocks),
            'hit': len(self.hit_blocks),
        }
        return max(counts, key=counts.get)


def classify(requests, hot_quantile=0.90):
    """Classify every block occurrence; returns (records, stats)."""
    frequencies = {}
    for req in requests:
        for block in req['hash_ids']:
            frequencies[block] = frequencies.get(block, 0) + 1

    # "Hot" is meaningful only among blocks that are reused at all. The q90
    # threshold is therefore taken over reused-block (freq >= 2) frequencies;
    # applying it to the whole skew-heavy distribution would return 2 and
    # collapse every reused block into the hot class.
    reused_frequencies = [freq for freq in frequencies.values() if freq >= 2]
    hot_threshold = (_quantile_threshold(reused_frequencies, hot_quantile)
                     if reused_frequencies else 1)
    hot_set = {block for block, freq in frequencies.items()
               if freq >= hot_threshold}

    seen = set()
    records = []
    total = miss_n = hit_n = hot_n = 0
    per_request_reuse = []
    label_counts = {'miss': 0, 'hit': 0, 'hot': 0, 'mixed': 0}

    for index, req in enumerate(requests):
        rec = ClassifiedRequest(
            index=index,
            timestamp_ms=float(req['timestamp']),
            input_length=int(req['input_length']),
            output_length=int(req['output_length']),
            hash_ids=list(req['hash_ids']))
        for block in rec.hash_ids:
            total += 1
            if block not in seen:
                rec.miss_blocks.append(block)
                miss_n += 1
            elif block in hot_set:
                rec.hot_blocks.append(block)
                hot_n += 1
            else:
                rec.hit_blocks.append(block)
                hit_n += 1
        seen.update(rec.hash_ids)
        reused = hit_n_local = len(rec.hit_blocks) + len(rec.hot_blocks)
        if rec.block_count:
            per_request_reuse.append(reused / rec.block_count)
        labels = {rec.dominant_label()}
        if rec.has_miss and (rec.has_hit or rec.has_hot):
            labels = {'mixed'}
            label_counts['mixed'] += 1
        else:
            label_counts[next(iter(labels))] += 1
        records.append(rec)

    stats = {
        'requests': len(records),
        'total_block_occurrences': total,
        'unique_blocks': len(seen),
        'global_reuse': (total - miss_n) / total if total else 0.0,
        'per_request_reuse_mean': (
            sum(per_request_reuse) / len(per_request_reuse)
            if per_request_reuse else 0.0),
        'block_fractions': {
            'miss': miss_n / total if total else 0.0,
            'hit': hit_n / total if total else 0.0,
            'hot': hot_n / total if total else 0.0,
        },
        'request_label_counts': label_counts,
        'hot_quantile': hot_quantile,
        'hot_frequency_threshold': hot_threshold,
        'hot_block_count': len(hot_set),
    }
    return records, stats


def load_trace(filename, hot_quantile=0.90, verify=True):
    """Convenience entry point: raw load + checksum + classification."""
    requests = load_raw(filename, verify=verify)
    records, stats = classify(requests, hot_quantile=hot_quantile)
    return records, stats
