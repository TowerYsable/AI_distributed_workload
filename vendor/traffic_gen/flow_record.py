#!/usr/bin/python3
"""Ordered flow-trace builder and sidecar metadata records."""


class FlowRecordBuilder:
    """Builds a five-field ns-3 trace plus a JSON sidecar.

    Temporary dependencies may refer to the insertion order returned by
    :meth:`add`. Records are sorted by time before final flow indices and
    source ports are assigned.
    """

    def __init__(self):
        self._records = []

    def add(self, src, dst, size, start_time_s, depends_on=None, **metadata):
        if size <= 0:
            raise ValueError('flow size must be positive')
        temp_id = len(self._records)
        self._records.append({
            'temp_id': temp_id,
            'src': int(src),
            'dst': int(dst),
            'size': int(size),
            'start_time_s': round(float(start_time_s), 9),
            'depends_on': list(depends_on or []),
            'metadata': metadata,
        })
        return temp_id

    def build(self):
        records = sorted(
            self._records,
            key=lambda r: (r['start_time_s'], r['src'], r['dst'], r['size'], r['temp_id']))
        temp_to_final = {}
        sport_ordinal = {}
        flow_records = []
        for idx, record in enumerate(records):
            temp_to_final[record['temp_id']] = idx
            src = record['src']
            assigned_sport = 10000 + sport_ordinal.get(src, 0)
            sport_ordinal[src] = sport_ordinal.get(src, 0) + 1
            flow = {
                'flow_index': idx,
                'src': src,
                'dst': record['dst'],
                'size': record['size'],
                'start_time_s': record['start_time_s'],
                'start_time_ns': int(round(record['start_time_s'] * 1e9)),
                'assigned_sport': assigned_sport,
                'depends_on_flow_indices': [
                    temp_to_final[d] for d in record['depends_on']
                ],
            }
            flow.update(record['metadata'])
            flow_records.append(flow)
        return flow_records

    def write_trace(self, path):
        from pathlib import Path
        flows = self.build()
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('w') as f:
            f.write('%d\n' % len(flows))
            for flow in flows:
                f.write('%d %d 3 %d %.9f\n' % (
                    flow['src'], flow['dst'], flow['size'], flow['start_time_s']))
        return flows

    def write(self, trace_path, manifest_path, manifest):
        from pathlib import Path
        from manifest_writer import write_manifest
        flows = self.write_trace(trace_path)
        manifest = dict(manifest)
        manifest['flow_count'] = len(flows)
        manifest['flows'] = flows
        write_manifest(manifest, manifest_path)
        return flows
