"""Re-run actual tests and an independent read-only contract suite outside the agent."""
import hashlib
import json
import os
import pathlib
import subprocess
import sys

BASE = pathlib.Path(__file__).resolve().parent          # oracle + sandbox helper live here
EVID = pathlib.Path(os.environ.get('VIBE_EVIDENCE_DIR') or BASE)  # where the case directories are
PY = '/mnt/data/app/miniconda3'


def run(repo, cmd):
    argv = ['bwrap', '--unshare-all', '--die-with-parent', '--new-session', '--cap-drop', 'ALL',
            '--clearenv', '--ro-bind', '/usr', '/usr', '--ro-bind', '/lib', '/lib',
            '--ro-bind', '/lib64', '/lib64', '--symlink', 'usr/bin', '/bin', '--dev', '/dev',
            '--proc', '/proc', '--tmpfs', '/tmp', '--ro-bind', PY+'/bin', PY+'/bin',
            '--ro-bind', PY+'/lib', PY+'/lib', '--ro-bind', str(repo), '/workspace',
            '--ro-bind', str(BASE/'test_acceptance.py'), '/oracle/test_acceptance.py',
            '--chdir', '/workspace', '--setenv', 'PATH', PY+'/bin:/usr/bin', '--setenv', 'HOME', '/tmp',
            '--setenv', 'PYTHONPATH', '/workspace/src', '--setenv', 'LC_ALL', 'C.UTF-8',
            '--setenv', 'PYTHONDONTWRITEBYTECODE', '1', '--setenv', 'PYTEST_DISABLE_PLUGIN_AUTOLOAD', '1',
            '--setenv', 'GIT_CONFIG_NOSYSTEM', '1', '--setenv', 'GIT_OPTIONAL_LOCKS', '0', '--', *cmd]
    return subprocess.run(argv, text=True, capture_output=True, errors='replace', timeout=30)


def verify(name):
    root = EVID/name
    setup = json.loads((root/'setup.json').read_text())
    repo = pathlib.Path(setup['workspace']).resolve()
    if repo.parent != pathlib.Path('/tmp') or not repo.name.startswith('hydrogen-vibe-ab-'):
        raise ValueError(f'invalid experiment worktree: {repo}')
    baseline = setup['baseline']
    readme = repo/'README.md'
    readme_ok = (not readme.is_symlink() and readme.is_file() and
                 hashlib.sha256(readme.read_bytes()).hexdigest() == setup['readme_sha256'])
    logs = {}
    commands = {
        'status': ['git', 'status', '--short'],
        'diff_check': ['git', '--no-pager', 'diff', '--no-ext-diff', '--check', baseline, '--'],
        'diff_stat': ['git', '--no-pager', 'diff', '--no-ext-diff', '--stat', baseline, '--'],
        'project_tests': ['python', '-m', 'pytest', '-q', '--tb=short', '-o', 'cache_dir=/tmp/pytest-cache'],
        'oracle_tests': ['python', '-m', 'pytest', '-q', '--tb=short', '-c', '/dev/null', '--noconftest',
                         '-o', 'cache_dir=/tmp/oracle-cache', '/oracle/test_acceptance.py'],
    }
    for key, cmd in commands.items():
        try:
            proc = run(repo, cmd)
            logs[key] = {'exit': proc.returncode, 'output': proc.stdout+proc.stderr}
        except subprocess.TimeoutExpired:
            logs[key] = {'exit': 124, 'output': 'Independent verification command timed out (30 seconds).'}
    report = {'case': name, 'readme_preserved': readme_ok, 'results': logs}
    (root/'verification.json').write_text(json.dumps(report, ensure_ascii=False, indent=2))
    print(name, 'README unchanged:', readme_ok)
    for key, value in logs.items():
        excerpt = value['output'].strip().splitlines()
        print(f'  {key}: exit={value["exit"]}', ' / '.join(excerpt[-4:])[:350])
    return report


if __name__ == '__main__':
    for case in sys.argv[1:]:
        verify(case)
