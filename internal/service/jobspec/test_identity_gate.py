import unittest
from identity_gate import ready

class IdentityGateTests(unittest.TestCase):
    def test_first_generation_needs_matching_name_uid_and_submission_token(self):
        item = {'generation': 1, 'jobset_name': 'job-ab-g0001', 'jobset_uid': 'uid', 'jobset_identity_token': 'token'}
        self.assertTrue(ready(item, 'ab', 1, 'token'))
        for key in ('jobset_name', 'jobset_uid', 'jobset_identity_token'):
            bad = dict(item); bad.pop(key)
            self.assertFalse(ready(bad, 'ab', 1, 'token'))
        self.assertFalse(ready(item, 'ab', 1, 'different-create'))
        self.assertFalse(ready(item, 'ab', 2, 'token'))

    def test_recovery_keeps_its_existing_new_jobset_identity_contract(self):
        item = {'generation': 3, 'new_jobset_name': 'job-ab-g0003', 'new_jobset_uid': 'recovery-uid'}
        self.assertTrue(ready(item, 'ab', 3, 'inherited-token'))
        self.assertFalse(ready(item, 'ab', 4, 'inherited-token'))

class WaitTests(unittest.TestCase):
    def test_waits_for_the_write_with_consistent_reads(self):
        from identity_gate import wait
        class Table:
            calls = 0
            def get_item(self, **kwargs):
                self.calls += 1
                assert kwargs['ConsistentRead'] is True
                if self.calls == 1:
                    return {}
                return {'Item': {'generation': 1, 'jobset_name': 'job-ab-g0001', 'jobset_uid': 'uid', 'jobset_identity_token': 'token'}}
        table = Table()
        wait(table, 'ab', 1, 'token', sleep=lambda _: None)
        self.assertEqual(table.calls, 2)

    def test_missing_identity_times_out_and_access_denied_does_not_open_the_gate(self):
        from identity_gate import wait
        class Table:
            def get_item(self, **kwargs):
                return {}
        now = [0]
        def sleep(seconds):
            now[0] += seconds
        with self.assertRaises(SystemExit):
            wait(Table(), 'ab', 1, 'token', timeout=2, clock=lambda: now[0], sleep=sleep)
        class Denied:
            def get_item(self, **kwargs):
                raise PermissionError('AccessDenied')
        with self.assertRaises(PermissionError):
            wait(Denied(), 'ab', 1, 'token')

    def test_moved_generation_stops_immediately(self):
        from identity_gate import wait
        class Moved:
            def get_item(self, **kwargs):
                return {'Item': {'generation': 2}}
        with self.assertRaisesRegex(SystemExit, 'generation moved'):
            wait(Moved(), 'ab', 1, 'token')
