"""Explicit --sun-misc-unsafe-memory-access modes must behave as documented.

The extension JAR must ship the netty-free arrow-memory-unsafe backend:
Arrow's default netty-backed allocator crashes every query under an
explicit =warn or =debug mode on JDK 24+ (upstream arrow-java #728 —
netty >= 4.1.111's EmptyByteBuf memory-address probe throws during
Arrow's class initialization), so these tests pin that =warn is usable
on modern JDKs.

Each mode runs in a subprocess: the JVM (and thus the mode) is pinned for
the lifetime of a process, and the rest of the suite already started it
with the default.
"""
import os
import re
import subprocess
import sys
import unittest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

_PROBE = """\
import jaydebeapiarrow

conn = jaydebeapiarrow.connect(
    'org.jaydebeapi.mockdriver.MockDriver',
    'jdbc:jaydebeapi://dummyurl',
    jvm_args=['--sun-misc-unsafe-memory-access={mode}'],
)
conn.jconn.mockStringResult('unsafe-mode-probe')
curs = conn.cursor()
curs.execute('dummy stmt')
row = curs.fetchone()
assert row[0] == 'unsafe-mode-probe', row
print('PROBE-OK')
"""


def _run_probe(mode):
    """Run the one-query probe in a fresh process with the given mode."""
    return subprocess.run(
        [sys.executable, '-c', _PROBE.format(mode=mode)],
        capture_output=True, text=True, timeout=180, cwd=REPO_ROOT,
    )


def _jdk_major():
    """Major version of the JVM the suite uses."""
    try:
        import jpype
        if jpype.isJVMStarted():
            return jpype.getJVMVersion()[0]
    except Exception:
        pass
    java_home = os.environ.get('JAVA_HOME')
    java_bin = os.path.join(java_home, 'bin', 'java') if java_home else 'java'
    version_out = subprocess.run(
        [java_bin, '-version'], capture_output=True, text=True,
    ).stderr
    match = re.search(r'version "(\d+)', version_out)
    return int(match.group(1)) if match else 0


class UnsafeMemoryAccessModeTest(unittest.TestCase):

    def test_explicit_allow_mode_query_works(self):
        """=allow (the injected default, here explicit) must keep working
        on every JDK — including 24+, where this is the required mode."""
        result = _run_probe('allow')
        self.assertIn('PROBE-OK', result.stdout, result.stderr)

    def test_explicit_warn_mode_on_modern_jdk_works(self):
        """=warn on JDK 24+ must keep querying: the netty-free
        arrow-memory-unsafe backend has no EmptyByteBuf probe, so seeing
        the JEP 498 deprecation warnings again must not cost correctness."""
        if _jdk_major() < 24:
            self.skipTest('JDK 24+ required for the Unsafe memory-access modes')
        result = _run_probe('warn')
        self.assertIn('PROBE-OK', result.stdout, result.stderr)

    def test_explicit_warn_mode_on_older_jdk_works(self):
        """=warn on JDK < 24 is harmless (the option predates the
        restrictions), so the documented override must keep querying."""
        if _jdk_major() >= 24:
            self.skipTest('JDK < 24 required')
        result = _run_probe('warn')
        self.assertIn('PROBE-OK', result.stdout, result.stderr)


if __name__ == '__main__':
    unittest.main()
