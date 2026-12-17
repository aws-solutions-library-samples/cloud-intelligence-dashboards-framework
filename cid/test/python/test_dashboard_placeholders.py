""" Dashboard definitions must not ship QuickSight placeholders for deleted datasets, columns or parameters.

When a dataset, column or parameter is removed in the editor, QuickSight keeps the filters, fields and controls that
used it and renames the reference to MissingDataSetId_..., MissingColumnId_... or MissingParameter.... They do nothing,
but every deploy reports them as dashboard errors (COLUMN_NOT_FOUND, FILTER_SOURCE_PARAMETER_NOT_FOUND).
Fix: delete the filter / field / control in the analysis before exporting, or remove it from the definition file.
"""
import re
from pathlib import Path

import pytest

DASHBOARDS = Path(__file__).resolve().parents[3] / 'dashboards'
PLACEHOLDER = re.compile(r'Missing(?:DataSetId|ColumnId|Parameter)[A-Za-z0-9_-]*')
FILES = sorted(p for p in DASHBOARDS.rglob('*') if p.suffix in ('.yaml', '.yml', '.json'))


def test_dashboard_files_found():
    assert FILES, f'no dashboard files under {DASHBOARDS}'


@pytest.mark.parametrize('path', FILES, ids=lambda p: str(p.relative_to(DASHBOARDS)))
def test_no_missing_placeholders(path):
    lines = [(n, m.group(0)[:60]) for n, line in enumerate(path.read_text(encoding='utf-8', errors='replace').splitlines(), 1)
             for m in PLACEHOLDER.finditer(line)]
    assert not lines, (f'{len(lines)} QuickSight placeholder reference(s) for deleted datasets/columns/parameters, e.g. '
                       + ', '.join(f'line {n}: {ref}' for n, ref in lines[:5]))
