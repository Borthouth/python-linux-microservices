import importlib.util
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[2]
OTEL = ROOT / 'otel'
try:
    import yaml  # noqa: F401
except ImportError:
    supervise = None
else:
    with patch.object(sys, 'path', [str(OTEL), *sys.path]):
        spec = importlib.util.spec_from_file_location('reporthub_otel_supervise', OTEL / 'supervise.py')
        supervise = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(supervise)


@unittest.skipIf(supervise is None, 'PyYAML is not available')
class CollectorSupervisorTests(unittest.TestCase):
    def test_unhealthy_validated_candidate_rolls_back_before_a_later_selection(self):
        control = Path('/probe/control')
        runtime = Path('/probe/runtime')
        base = Path('/probe/base.yaml')
        desired = control / 'desired.json'
        status = control / 'status.json'
        active = runtime / 'active.yaml'
        candidate = runtime / 'candidate.yaml'
        last_good = runtime / 'selection.json'
        previous = {'revision': 'original', 'enabled_sources': ['otlp']}
        failed = {'revision': 'failed', 'enabled_sources': ['redis']}
        subsequent = {'revision': 'subsequent', 'enabled_sources': ['otlp', 'redis']}
        files = {
            base: (OTEL / 'collector.yaml').read_text(),
            last_good: json.dumps(previous),
            desired: json.dumps(failed),
        }
        children = [Mock(name=name) for name in ('original', 'failed', 'rollback', 'subsequent')]
        for child in children:
            child.poll.return_value = None
        starts = []
        statuses = []

        def start(path):
            starts.append((path, files[path]))
            return children[len(starts) - 1]

        def replace(source, destination):
            files[destination] = files.pop(source)

        def next_iteration(_):
            statuses.append(json.loads(files[status]))
            if len(statuses) == 1:
                self.assertEqual(json.loads(files[last_good]), previous)
                self.assertEqual(files[active], starts[0][1])
                self.assertEqual(starts[2], (active, starts[0][1]))
                files[desired] = json.dumps(subsequent)
            else:
                supervise.stopping = True

        supervise.stopping = False
        self.addCleanup(setattr, supervise, 'stopping', False)
        with (
            patch.object(supervise, 'CONTROL', control),
            patch.object(supervise, 'RUNTIME', runtime),
            patch.object(supervise, 'BASE', base),
            patch.object(Path, 'mkdir'),
            patch.object(Path, 'exists', lambda path: path in files),
            patch.object(Path, 'read_text', lambda path: files[path]),
            patch.object(Path, 'write_text', lambda path, text: files.__setitem__(path, text)),
            patch.object(supervise.os, 'replace', side_effect=replace),
            patch.object(supervise, 'start', side_effect=start),
            patch.object(supervise, 'healthy', side_effect=[True, False, True, True]),
            patch.object(supervise.subprocess, 'run', return_value=SimpleNamespace(returncode=0, stderr='')) as validate,
            patch.object(supervise.time, 'sleep', side_effect=next_iteration),
            patch.object(supervise.time, 'time', return_value=100),
        ):
            with self.assertLogs(supervise.logger, level='ERROR'):
                supervise.main()

        self.assertEqual(validate.call_count, 2)
        self.assertEqual([path for path, _ in starts], [active, candidate, active, candidate])
        self.assertEqual(statuses[0]['revision'], 'original')
        self.assertEqual(statuses[0]['failed_revision'], 'failed')
        self.assertIn('previous configuration restored', statuses[0]['error'])
        self.assertEqual(statuses[1], {'revision': 'subsequent', 'error': '', 'heartbeat': 100})
        self.assertEqual(json.loads(files[last_good]), subsequent)
        self.assertEqual(files[active], starts[3][1])
        for child in children:
            child.terminate.assert_called_once_with()
            child.wait.assert_called_once_with(timeout=20)
