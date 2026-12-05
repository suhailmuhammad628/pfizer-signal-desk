"""Fresh-install check of the published four-page app; never contacts production DBs."""
import argparse
import ast
from collections import Counter
from datetime import datetime, timezone
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import socket
import subprocess
import sys
import tempfile
import time
from urllib.request import urlopen

os.environ['STREAMLIT_GLOBAL_DEVELOPMENT_MODE'] = 'false'
os.environ['STREAMLIT_BROWSER_GATHER_USAGE_STATS'] = 'false'
from streamlit.testing.v1 import AppTest

parser = argparse.ArgumentParser()
parser.add_argument('--repo', type=Path, required=True)
parser.add_argument('--output', type=Path, required=True)
args = parser.parse_args()
repo, output = args.repo.resolve(), args.output.resolve()
app = repo / '07_app'
output.mkdir(parents=True, exist_ok=True)
report = {'time_utc': datetime.now(timezone.utc).isoformat(), 'python': sys.version,
          'platform': platform.platform(), 'python_executable': sys.executable,
          'acquisition': 'Fresh authenticated GitHub ZIP checkout at main 318d0fd',
          'pages': [], 'interaction_checks': [], 'limits': [
              'The Git credential helper could not authenticate; this is an archive checkout, not a completed git clone.',
              'Local fresh install uses Windows/Python 3.12; AL2023/Python 3.11 first boot and systemd restart were not rerun.',
              'Spark, live databases, AWS model/index rebuilds and human evaluation are outside this app installation check.']}

def check(at, name):
    problems = [str(x) for x in at.exception] + [x.value for x in at.error]
    if problems:
        raise AssertionError((name, problems))

unrelated = output / 'unrelated_working_directory'
unrelated.mkdir(exist_ok=True)
raw_answers = [json.loads(x) for x in (app/'data/answers.jsonl').read_text(encoding='utf-8').splitlines() if x.strip()]
question_ids = {}
for row in raw_answers:
    question_ids.setdefault(row['drug'], {})[row['query_id']] = (row['year'],row['quarter'],row['signal_rank'])
if True:
    os.chdir(unrelated)
    at = AppTest.from_file(str(app / 'streamlit_app.py'), default_timeout=45).run()
    check(at, 'entry point')
    for page in ('review_queue', 'overview', 'signal_explorer', 'data_quality'):
        at.switch_page('views/' + page + '.py').run()
        check(at, page)
        report['pages'].append({'page':page,'titles':[x.value for x in at.title],
                                'metrics':len(at.metric),'tables':len(at.dataframe),
                                'exceptions':0,'error_messages':0})
        print(f'PASS page {page}', flush=True)

    at.switch_page('views/review_queue.py').run()
    reviewed = []
    for drug in list(at.selectbox[0].options):
        at.selectbox[0].select(drug).run()
        check(at, drug)
        for query_id in sorted(question_ids[drug], key=question_ids[drug].get):
            # This widget uses query IDs internally and formats them for display.
            at.selectbox[1].set_value(query_id).run()
            check(at, (drug,query_id))
            reviewed.append({'drug':drug,'query_id':query_id})
    assert len(reviewed) == 28, len(reviewed)
    at.checkbox[0].set_value(True).run()
    check(at, 'disagreement filter')
    disagreement_drugs = list(at.selectbox[0].options)
    assert len(disagreement_drugs) == 2, disagreement_drugs
    for drug in disagreement_drugs:
        at.selectbox[0].select(drug).run()
        check(at, ('disagreement',drug))
    report['interaction_checks'].append({'label_review_cases':len(reviewed),
        'drugs':len(set(r['drug'] for r in reviewed)), 'disagreement_filter_drugs':disagreement_drugs})
    print('PASS 28 Label Review selections and disagreement filter', flush=True)

    at.switch_page('views/signal_explorer.py').run()
    explorer_drugs=[]
    for group in list(at.selectbox[0].options):
        at.selectbox[0].select(group).run()
        check(at, group)
        for drug in list(at.selectbox[1].options):
            at.selectbox[1].select(drug).run()
            check(at, ('explorer',drug))
            explorer_drugs.append(drug)
    assert len(explorer_drugs) == 15, explorer_drugs
    at.checkbox[0].set_value(False).run()
    check(at,'Evans filter off')
    at.slider[0].set_value(50).run()
    check(at,'minimum report count 50')
    report['interaction_checks'].append({'explorer_drugs':15, 'evans_filter_off':'pass', 'minimum_report_filter':'pass'})
    print('PASS 15 Signal Explorer drugs and filters', flush=True)

answers = [json.loads(x) for x in (app/'data/answers.jsonl').read_text(encoding='utf-8').splitlines() if x.strip()]
labels = {x['label_id']:x for x in (json.loads(v) for v in (app/'data/source_labels.jsonl').read_text(encoding='utf-8').splitlines() if v.strip())}
verified = 0
for answer in answers:
    if answer['label_status'] == 'labeled':
        cite = answer['citation']; label = labels[cite['label_id']]
        assert cite['quote'] in label['sections'][cite['section']]
        assert label['drug'] == answer['drug']
        assert cite['label_version'] == label['label_version']
        assert cite['effective_date'] == label['effective_time']
        assert cite['source_url'] == label['source_api_url']
        verified += 1
assert verified == 26 and len(answers) == 56
report['snapshot']={'checker_outputs':len(answers),'questions':len(set(x['query_id'] for x in answers)),
                    'configuration_counts':dict(Counter(x['configuration'] for x in answers)),
                    'source_checked_labeled_quotes':verified,'label_documents':len(labels)}
for path in repo.rglob('*.py'):
    ast.parse(path.read_text(encoding='utf-8-sig'), filename=str(path))
report['python_source_syntax']='all repository Python files parse'
db_imports=[]
for path in app.rglob('*.py'):
    tree=ast.parse(path.read_text(encoding='utf-8-sig'))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names=[x.name for x in node.names]
        elif isinstance(node, ast.ImportFrom):
            names=[node.module or '']
        else:
            continue
        if any(n.split('.')[0] in ('mysql','pymysql','pymongo','sqlalchemy','db') for n in names):
            db_imports.append({'file':str(path.relative_to(repo)), 'imports':names})
report['database_audit']={'app_database_imports':db_imports, 'mode':'CSV/JSONL snapshots',
    'finding':'No live database connector is present in the published app sources.'}

# Start a separate loopback-only local server and stop only this test process afterward.
with socket.socket() as s:
    s.bind(('127.0.0.1',0)); port=s.getsockname()[1]
with (output/'local_server.log').open('w',encoding='utf-8') as log:
    proc=subprocess.Popen([sys.executable,'-m','streamlit','run',str(app/'streamlit_app.py'),
        '--server.address','127.0.0.1','--server.port',str(port),'--server.headless','true',
        '--browser.gatherUsageStats','false'],cwd=app,stdout=log,stderr=subprocess.STDOUT)
    try:
        deadline=time.monotonic()+30
        while True:
            try:
                with urlopen(f'http://127.0.0.1:{port}/_stcore/health',timeout=2) as resp:
                    assert resp.read().strip()==b'ok'
                break
            except OSError:
                if proc.poll() is not None or time.monotonic()>deadline:
                    raise RuntimeError('Fresh app server did not become healthy.')
                time.sleep(.25)
        with urlopen(f'http://127.0.0.1:{port}/',timeout=3) as resp:
            report['local_http']={'health':'ok','root_http_status':resp.status,'bind':'loopback only'}
    finally:
        proc.terminate()
        try: proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill(); proc.wait(timeout=5)
report['installed_versions']={n:importlib.metadata.version(n) for n in ('streamlit','pandas','altair','numpy','pyarrow')}
report['result']='pass'
(output/'fresh_checkout_results.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
print(json.dumps(report,indent=2),flush=True)
