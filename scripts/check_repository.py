"""Check publishable files, original source integrity, links, and dbt parse lineage."""

# Use stdlib checks plus PyYAML, already installed with the pinned dbt toolchain.
import hashlib
import json
from pathlib import Path
import re
from urllib.parse import unquote, urlsplit
import yaml

# Exclude generated/local directories; never treat parse artifacts as deliverables.
ROOT = Path(__file__).resolve().parents[1]
IGNORED = {'.git', 'target', 'logs', 'dbt_packages', '.venv', 'venv', '__pycache__'}

# Fail visibly on any invalid file or broken reference; this performs no live database calls.
def main():
    files = [p for p in ROOT.rglob('*') if p.is_file()
             and not (IGNORED & set(p.relative_to(ROOT).parts)) and p.name != '.user.yml']
    counts = {'files_checked': len(files), 'relative_links': 0, 'yaml_files': 0, 'json_files': 0}
    secret = re.compile(r'dapi[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|gh[pousr]_[A-Za-z0-9]{20,}|BEGIN (?:RSA |EC )?PRIVATE[ ]KEY')
    for path in files:
        relative = path.relative_to(ROOT).as_posix()
        text = path.read_text(encoding='utf-8')
        assert not secret.search(text), f'Credential-like pattern: {relative}'
        assert path.name != 'profiles.yml' or relative == 'ci/profiles.yml', relative
        assert path.suffix not in {'.parquet', '.zip', '.pem', '.key'}, relative
        assert path.suffix != '.csv' or relative == 'seeds/incremental_claims_demo.csv', relative
        if path.suffix == '.py':
            compile(text, relative, 'exec')
        if path.suffix in {'.yml', '.yaml'}:
            yaml.safe_load(text)
            counts['yaml_files'] += 1
        if path.suffix == '.json':
            json.loads(text)
            counts['json_files'] += 1
        if path.suffix == '.md':
            for link in re.findall(r'\]\(([^)]+)\)', text):
                target = urlsplit(link.strip('<>'))
                if target.scheme or target.netloc or not target.path:
                    continue
                resolved = (path.parent / unquote(target.path)).resolve()
                assert resolved.is_relative_to(ROOT) and resolved.exists(), f'Broken link: {relative}: {link}'
                counts['relative_links'] += 1

    # Compare each preserved SQL/test/source/seed file with its original local-file digest.
    source = json.loads((ROOT / 'evidence/source_manifest.json').read_text(encoding='utf-8'))
    for item in source['files']:
        text = (ROOT / item['published_path']).read_text(encoding='utf-8')
        assert hashlib.sha256(text.encode('utf-8')).hexdigest() == item['sha256_utf8_lf'], item['published_path']
    counts['unchanged_original_files'] = len(source['files'])

    # Check the actual parse manifest, not a manually asserted lineage diagram.
    manifest = json.loads((ROOT / 'target/manifest.json').read_text(encoding='utf-8'))
    models = {node['name']: node for node in manifest['nodes'].values() if node['resource_type'] == 'model'}
    expected = {
        'stg_claims': {'source.claimsinsight_mvp3.cms_mvp2.silver_claims_current_mvp2'},
        'fct_claim_segments': {'model.claimsinsight_mvp3.stg_claims'},
        'fct_claim_segments_incremental': {'model.claimsinsight_mvp3.fct_claim_segments'},
        'dim_provider': {'model.claimsinsight_mvp3.stg_claims'},
        'mart_monthly_spending': {'model.claimsinsight_mvp3.stg_claims'},
        'mart_provider_spending': {'model.claimsinsight_mvp3.stg_claims', 'model.claimsinsight_mvp3.dim_provider'},
        'incremental_claims_demo_result': {'seed.claimsinsight_mvp3.incremental_claims_demo'}}
    assert set(models) == set(expected), 'Unexpected, missing, starter, or bug-demo model'
    for name, dependencies in expected.items():
        assert set(models[name]['depends_on']['nodes']) == dependencies, name
    tests = [node for node in manifest['nodes'].values() if node['resource_type'] == 'test']
    assert len(tests) == 8, 'Existing data tests must remain intact'
    assert 'demo' in models['incremental_claims_demo_result']['tags']
    assert 'demo' in manifest['nodes']['seed.claimsinsight_mvp3.incremental_claims_demo']['tags']
    assert models['fct_claim_segments_incremental']['config']['unique_key'] == ['claim_id', 'segment']
    counts.update({'models': len(models), 'tests': len(tests), 'status': 'PASS',
                   'scope': 'Offline repository/parse checks, not live data validation'})
    print(json.dumps(counts, indent=2))

# Run only when explicitly invoked after dbt parse.
if __name__ == '__main__':
    main()
