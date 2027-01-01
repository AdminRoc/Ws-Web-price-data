import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import build_item_averages


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False), encoding='utf-8')


def row(avg, *, max_rank=0, avg_zero=None, avg_max=None):
    value = {'avg': avg, 'count': 0 if avg is None else 2,
             'used': 0 if avg is None else 2, 'total': 0 if avg is None else avg * 2}
    if max_rank:
        value.update({'max_rank': max_rank, 'avg_zero': avg_zero, 'avg_max': avg_max})
    return value


def rank_metric(avg):
    return {'avg': avg, 'count': 0 if avg is None else 2,
            'used': 0 if avg is None else 2}


class BuildItemAveragesTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.data = Path(self.temp.name) / 'data'
        build_item_averages.DATA = self.data
        build_item_averages.OUTPUT = self.data / 'meta' / 'item-averages.json'
        write_json(self.data / 'meta' / 'latest.json', {
            'data_revision': 'current-revision',
            'generated': '2026-11-06T12:00:00Z',
            'last_snapshot': '2026-11-06T12:00:00Z',
        })
        write_json(self.data / 'meta' / 'items.json', {
            'items': {
                'regular_item': {'maxRank': 0},
                'ranked_item': {'maxRank': 10},
                'retired_item': {'maxRank': 0, 'wm_deleted': True},
            },
        })

    def test_builds_complete_map_and_carries_recent_metrics(self):
        write_json(self.data / 'snapshots' / 'previous.json', {
            'data_revision': 'previous-revision',
            'batches': [{
                'time': '2026-11-06T08:00:00Z',
                'planned_items': 2,
                'captured_items': 2,
                'error_items': 0,
                'items': {
                    'regular_item': row(30),
                    'ranked_item': row(
                        40, max_rank=10, avg_zero=rank_metric(41), avg_max=rank_metric(42),
                    ),
                },
            }],
        })
        write_json(self.data / 'snapshots' / 'current.json', {
            'data_revision': 'current-revision',
            'batches': [{
                'time': '2026-11-06T12:00:00Z',
                'planned_items': 2,
                'captured_items': 2,
                'error_items': 0,
                'items': {
                    'regular_item': row(50),
                    'ranked_item': row(
                        None, max_rank=10, avg_zero=rank_metric(None), avg_max=rank_metric(None),
                    ),
                },
            }],
        })

        result = build_item_averages.build()

        self.assertEqual(result['item_count'], 2)
        self.assertNotIn('retired_item', result['items'])
        self.assertEqual(result['items']['regular_item']['avg'], 50)
        ranked = result['items']['ranked_item']
        self.assertEqual(ranked['avg'], 40)
        self.assertTrue(ranked['stale'])
        self.assertEqual(ranked['avg_zero']['avg'], 41)
        self.assertEqual(ranked['avg_max']['avg'], 42)
        self.assertEqual(result['source']['stale_metric_count'], 3)
        self.assertEqual(result['source']['stale_item_count'], 1)
        self.assertEqual(json.loads(build_item_averages.OUTPUT.read_text(encoding='utf-8')), result)

    def test_isolation_counts_do_not_enter_average_map(self):
        ranked = row(8, max_rank=10, avg_zero=rank_metric(8), avg_max=rank_metric(None))
        write_json(self.data / 'snapshots' / 'current.json', {
            'data_revision': 'current-revision',
            'batches': [dict(time='2026-11-06T12:00:00Z', planned_items=2, captured_items=2,
                             error_items=0, items={'regular_item':row(3),
                                                   'ranked_item':dict(ranked,rank_excluded=1)})]})
        result = build_item_averages.build()
        self.assertEqual(result['items']['ranked_item'], ranked)
        self.assertEqual(result['source']['error_items'], 0)

    def test_incomplete_snapshot_preserves_existing_artifact(self):
        original = b'{"previous":"release"}\n'
        build_item_averages.OUTPUT.parent.mkdir(parents=True, exist_ok=True)
        build_item_averages.OUTPUT.write_bytes(original)
        write_json(self.data / 'snapshots' / 'partial.json', {
            'batches': [{
                'time': '2026-11-06T12:00:00Z',
                'planned_items': 2,
                'captured_items': 1,
                'error_items': 1,
                'items': {'regular_item': row(50)},
            }],
        })

        result = build_item_averages.build()

        self.assertIsNone(result)
        self.assertEqual(build_item_averages.OUTPUT.read_bytes(), original)

    def additive_fixture(self, previous_time='2026-11-06T08:00:00Z'):
        current_time = '2026-11-06T12:00:00Z'
        previous_live = {
            'regular_item': {'maxRank': 0},
            'ranked_item': {'maxRank': 10},
        }
        identity_schema = {'schema_version': 1, 'source': 'warframe.market/v2/items'}
        previous_ids = {'regular_item': 'stable-regular', 'ranked_item': 'stable-ranked'}
        write_json(self.data / 'meta' / 'latest.json', {
            'data_revision': 'current-revision',
            'generated': current_time,
            'last_snapshot': current_time,
        })
        write_json(self.data / 'meta' / 'items.json', {
            'data_revision': 'current-revision',
            'items': {**previous_live, 'new_item': {'maxRank': 0}},
        })
        write_json(self.data / 'meta' / 'wm-identities.json', {
            **identity_schema, 'items': {**previous_ids, 'new_item': 'stable-new'},
        })
        current_rows = {
            'regular_item': {**row(None), 'buy_avg': rank_metric(18)},
            'ranked_item': row(None, max_rank=10, avg_zero=rank_metric(51),
                               avg_max=rank_metric(None)),
            'new_item': row(None),
        }
        write_json(self.data / 'snapshots' / 'current.json', {
            'data_revision': 'current-revision',
            'batches': [{
                'time': current_time, 'planned_items': 3, 'captured_items': 3,
                'error_items': 0, 'items': current_rows,
            }],
        })

        prior_day = previous_time[:10]
        return {
            'meta/latest.json': {
                'data_revision': 'previous-revision', 'today': prior_day,
                'last_snapshot': previous_time,
            },
            'meta/items.json': {'data_revision': 'previous-revision', 'items': previous_live},
            'meta/wm-identities.json': {**identity_schema, 'items': previous_ids},
            f'snapshots/{prior_day}.json': {
                'date': prior_day, 'data_revision': 'previous-revision',
                'batches': [{
                    'time': previous_time, 'planned_items': 2, 'captured_items': 2,
                    'error_items': 0,
                    'items': {
                        'regular_item': {**row(30), 'buy_avg': rank_metric(12)},
                        'ranked_item': row(40, max_rank=10, avg_zero=rank_metric(41),
                                           avg_max=rank_metric(42)),
                    },
                }],
            },
        }

    def build_using_prior(self, documents):
        def read_previous(revision, path):
            self.assertEqual(revision, 'a' * 40)
            if path not in documents:
                raise FileNotFoundError(path)
            return documents[path]

        with mock.patch.object(build_item_averages, 'read_pinned_json', side_effect=read_previous):
            return build_item_averages.build(write=False, previous_revision='a' * 40)

    def test_additive_catalog_uses_only_pinned_old_sell_metrics(self):
        previous = self.additive_fixture(previous_time='2026-11-06T04:00:00Z')
        # A same-timestamp older-shaped batch in the worktree is not proof.
        unproven = previous['snapshots/2026-11-06.json']['batches'][0]
        write_json(self.data / 'snapshots' / 'older.json', {
            'batches': [{**unproven, 'items': {**unproven['items'], 'regular_item': row(99)}}],
        })

        result = self.build_using_prior(previous)

        self.assertEqual(result['item_count'], 3)
        self.assertEqual(result['source']['snapshot_revision'], 'current-revision')
        self.assertEqual(result['source']['stale_metric_count'], 3)
        self.assertEqual(result['source']['stale_item_count'], 2)
        self.assertEqual(result['items']['regular_item']['avg'], 30)
        self.assertEqual(result['items']['regular_item']['stale_capture_at'], '2026-11-06T04:00:00Z')
        self.assertEqual(result['items']['regular_item']['buy_avg'], rank_metric(18))
        self.assertEqual(result['items']['ranked_item']['avg'], 40)
        self.assertEqual(result['items']['ranked_item']['avg_max']['avg'], 42)
        self.assertEqual(result['items']['ranked_item']['avg_zero'], rank_metric(51))
        self.assertEqual(result['items']['new_item'], row(None))

    def test_recent_current_catalog_batch_is_preferred_to_pinned_older_batch(self):
        previous = self.additive_fixture()
        current_path = self.data / 'snapshots' / 'current.json'
        current = json.loads(current_path.read_bytes())
        batch = current['batches'][0]
        current['batches'].insert(0, {
            **batch, 'time': '2026-11-06T11:00:00Z',
            'items': {**batch['items'], 'regular_item': row(72)},
        })
        write_json(current_path, current)

        result = self.build_using_prior(previous)

        self.assertEqual(result['items']['regular_item']['avg'], 72)
        self.assertEqual(result['items']['regular_item']['stale_capture_at'], '2026-11-06T11:00:00Z')
        self.assertEqual(result['items']['ranked_item']['avg'], 40)

    def test_expired_prior_batch_cannot_donate(self):
        previous = self.additive_fixture(previous_time='2026-11-06T03:59:59Z')
        result = self.build_using_prior(previous)
        self.assertEqual(result['source']['stale_metric_count'], 0)
        self.assertIsNone(result['items']['regular_item']['avg'])

    def test_unverified_catalog_or_capture_keeps_existing_behavior(self):
        for problem in ('changed_id', 'changed_max_rank', 'missing_sidecar', 'wrong_day',
                        'wrong_revision', 'missing_batch', 'duplicate_time', 'partial_batch',
                        'incomplete_rows', 'stale_donor'):
            with self.subTest(problem=problem):
                previous = self.additive_fixture()
                snapshot = previous['snapshots/2026-11-06.json']
                prior_batch = snapshot['batches'][0]
                if problem == 'changed_id':
                    previous['meta/wm-identities.json']['items']['regular_item'] = 'reused-slug'
                elif problem == 'changed_max_rank':
                    previous['meta/items.json']['items']['ranked_item']['maxRank'] = 5
                    prior_batch['items']['ranked_item']['max_rank'] = 5
                elif problem == 'missing_sidecar':
                    del previous['meta/wm-identities.json']
                elif problem == 'wrong_day':
                    snapshot['date'] = '2026-11-05'
                elif problem == 'wrong_revision':
                    snapshot['data_revision'] = 'unrelated-revision'
                elif problem == 'missing_batch':
                    prior_batch['time'] = '2026-11-06T07:59:59Z'
                elif problem == 'duplicate_time':
                    snapshot['batches'].append(prior_batch)
                elif problem == 'partial_batch':
                    prior_batch['error_items'] = 1
                elif problem == 'incomplete_rows':
                    del prior_batch['items']['ranked_item']
                elif problem == 'stale_donor':
                    prior_batch['items']['regular_item']['stale'] = True

                result = self.build_using_prior(previous)

                self.assertEqual(result['source']['stale_metric_count'], 0)
                self.assertIsNone(result['items']['regular_item']['avg'])

    def test_prior_batch_cannot_replace_incomplete_current_capture(self):
        previous = self.additive_fixture()
        current_path = self.data / 'snapshots' / 'current.json'
        current = json.loads(current_path.read_bytes())
        current['batches'][0]['error_items'] = 1
        write_json(current_path, current)
        build_item_averages.OUTPUT.write_bytes(b'previous output')

        self.assertIsNone(self.build_using_prior(previous))
        self.assertEqual(build_item_averages.OUTPUT.read_bytes(), b'previous output')

    def test_symbolic_revision_is_not_read(self):
        self.additive_fixture()
        with mock.patch.object(build_item_averages, 'read_pinned_json') as read:
            result = build_item_averages.build(write=False, previous_revision='HEAD')
        read.assert_not_called()
        self.assertEqual(result['source']['stale_metric_count'], 0)


if __name__ == '__main__':
    unittest.main()
